"""Сравнение наборов индексов на локальных копиях базы проекта."""

import argparse
from itertools import combinations
import json
import math
import os
from pathlib import Path
import re
from statistics import median
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import uuid4

from advisor import json_stream
from auto_candidates import propose
from hypothetical import shortlist
from scenarios import MEASURED_ROUNDS, WARMUP_ROUNDS, benchmark_rounds, evaluate_scenario


SELECTION_TOLERANCE_PCT = 1


def identifier(value):
    if not isinstance(value, str) or not value or "\0" in value or len(value.encode()) > 63:
        raise ValueError(f"Недопустимое имя объекта PostgreSQL: {value!r}")
    return '"' + value.replace('"', '""') + '"'


def index_definition(spec):
    schema, table, columns = spec["schema"], spec["table"], spec["columns"]
    method = spec.get("method", "btree")
    if method not in {"btree", "brin"}:
        raise ValueError(f"Неподдерживаемый тип индекса: {method}")
    if not isinstance(columns, list) or not columns:
        raise ValueError("Кандидату нужен непустой список столбцов.")
    relation = f"{identifier(schema)}.{identifier(table)}"
    keys = ", ".join(identifier(column) for column in columns)
    return f"ON {relation} USING {method} ({keys})"


def load_config(path, auto_candidates=False):
    data = json.loads(path.read_text(encoding="utf-8"))
    snapshot = (path.parent / data["snapshot"]).resolve()
    if not snapshot.is_file():
        raise ValueError(f"Файл базы не найден: {snapshot}")
    indexes = {name: index_definition(spec) for name, spec in data.get("indexes", {}).items()}
    if len(indexes) != len(set(indexes.values())):
        raise ValueError("В конфигурации повторяется определение индекса.")
    sets = [()]
    for group in data.get("index_sets", []):
        if not isinstance(group, list) or not group or len(set(group)) != len(group):
            raise ValueError("Укажи непустые наборы из разных индексов.")
        if any(name not in indexes for name in group):
            raise ValueError(f"Неизвестный индекс в наборе: {group}")
        sets.append(tuple(group))
    if ("index_sets" not in data and not auto_candidates) or len({frozenset(group) for group in sets}) != len(sets):
        raise ValueError("Нужен хотя бы один набор индексов, без повторов.")

    statements = {}
    for name, query in data["statements"].items():
        kind = name.split("_", 1)[0]
        if kind not in {"select", "insert", "update", "delete"}:
            raise ValueError(f"Имя операции должно начинаться с select_, insert_, update_ или delete_: {name}")
        sql = query.strip().removesuffix(";").rstrip()
        if not sql or ";" in sql:
            raise ValueError(f"Для {name} нужен один SQL-запрос без внутренних точек с запятой.")
        if sql.split(maxsplit=1)[0].lower() not in {kind, "with"}:
            raise ValueError(f"Тип запроса расходится с именем операции: {name}")
        statements[name] = sql

    profiles = {}
    for name, sequence in data["profiles"].items():
        if not isinstance(sequence, list) or not sequence:
            raise ValueError(f"В сценарии {name} нужна последовательность операций.")
        profiles[name] = [(label, statements[label]) for label in sequence]
    if not profiles:
        raise ValueError("Нужен хотя бы один сценарий.")
    return snapshot, indexes, sets, profiles


def execute(argv, *, env=None):
    result = subprocess.run(argv, capture_output=True, encoding="utf-8", env=env)
    if result.returncode:
        raise ValueError(result.stderr.strip() or result.stdout.strip() or "Ошибка PostgreSQL.")
    return result.stdout


def setup_hypopg(args, psql):
    commands = []
    if args.hypopg_share:
        path = str(args.hypopg_share.resolve()).replace("'", "''")
        commands += ["-c", f"SET extension_control_path TO '{path}'"]
    return json.loads(psql(
        "bench_seed", *commands, "-c", "CREATE EXTENSION IF NOT EXISTS hypopg",
        "-c", "SELECT json_build_object('version', e.extversion, 'schema', n.nspname) "
        "FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace "
        "WHERE e.extname = 'hypopg'"
    ))


def dexter_suggestions(args, psql, profiles):
    env = os.environ.copy()
    if args.hypopg_share:
        path = str(args.hypopg_share.resolve())
        path_option = re.sub(r"(\s|\\)", r"\\\1", path)
        env["PGOPTIONS"] = (env.get("PGOPTIONS", "") + " -c extension_control_path=" + path_option).strip()
    hypopg_version = setup_hypopg(args, psql)["version"]
    version = execute([args.dexter, "--version"], env=env).strip()
    connection = ["-h", args.host, "-p", str(args.port), "-U", "index_lab", "-d", "bench_seed"]
    suggestions = {}
    with TemporaryDirectory(prefix="project-dexter-") as directory:
        workload = Path(directory) / "queries.sql"
        for profile, operations in profiles.items():
            queries = list(dict.fromkeys(sql for label, sql in operations if label.startswith("select_")))
            if not queries:
                raise ValueError(f"Dexter нужен хотя бы один SELECT в сценарии {profile}.")
            workload.write_text("".join(sql + ";\n" for sql in queries), encoding="utf-8")
            started = perf_counter()
            log = execute([args.dexter, *connection, str(workload)], env=env).strip()
            elapsed = perf_counter() - started
            specs = []
            for line in log.splitlines():
                if not line.startswith("Index found:"):
                    continue
                match = re.fullmatch(r"Index found: ([\w$]+)\.([\w$]+) \(([\w$, ]+)\)", line)
                if not match:
                    raise ValueError(f"Не удалось разобрать рекомендацию Dexter: {line}")
                schema, table, columns = match.groups()
                specs.append({"schema": schema, "table": table,
                              "columns": [column.strip() for column in columns.split(",")]})
            if not specs and "No new indexes found" not in log:
                raise ValueError(f"Dexter не выдал результат для сценария {profile}: {log}")
            suggestions[profile] = {"indexes": specs, "log": log, "queries": queries,
                                    "selection_seconds": elapsed}
            print(f"Dexter · {profile}: {len(specs)} рекомендаций", file=sys.stderr, flush=True)
    return {"version": version, "hypopg_version": hypopg_version, "profiles": suggestions}


def validate_selection(args, measure, profile, operations, index_sets, winner, dexter_config, read_policy):
    prune = getattr(args, "check_redundant_indexes", False)
    repeat = getattr(args, "prune_repeatedly", False)
    fixed = list(dict.fromkeys([0, winner] + ([dexter_config] if dexter_config is not None else [])))
    originals = {frozenset(group): i for i, group in enumerate(index_sets)}
    full = parent = index_sets[winner]
    stages = []

    while True:
        groups = [index_sets[i] for i in fixed]
        local = {frozenset(group): i for i, group in enumerate(groups)}

        def include(group):
            signature = frozenset(group)
            if signature not in local:
                local[signature] = len(groups)
                groups.append(group)
            return local[signature]

        parent_id = include(parent)
        removals = []
        if prune:
            for position, name in enumerate(parent):
                reduced = parent[:position] + parent[position + 1:]
                removals.append({"index": name, "config": include(reduced)})

        print(f"Контроль · {profile}: {len(groups)} конфигураций", file=sys.stderr, flush=True)
        samples, sizes = measure(operations, groups)
        control = evaluate_scenario(samples, groups, args.rounds, args.max_write_slowdown, operations,
                                    **read_policy)
        stats = control["measurements"]
        full_id = local[frozenset(full)]
        validation = {"config_ids": [originals.get(frozenset(group)) for group in groups],
                      "measurements": stats, "samples": samples, "index_sets": groups}
        if not prune:
            chosen = winner if stats[full_id]["eligible"] else 0
            return validation, None, index_sets[chosen]

        cutoff = stats[full_id]["total"] * (1 + SELECTION_TOLERANCE_PCT / 100)
        acceptable = [trial["config"] for trial in removals
                      if stats[trial["config"]]["eligible"] and stats[trial["config"]]["total"] <= cutoff]
        fallback = parent_id if stats[parent_id]["eligible"] and stats[parent_id]["total"] <= cutoff else (
            full_id if stats[full_id]["eligible"] else 0
        )
        chosen = min(acceptable, key=lambda i: (stats[i]["total"], sizes[i]), default=fallback)
        pruning = {"full_config": full_id, "parent_config": parent_id, "recommended_config": chosen,
                   "tolerance_pct": SELECTION_TOLERANCE_PCT, "removals": removals}
        if not (repeat and chosen in acceptable and groups[chosen]):
            if stages:
                pruning["previous_stages"] = stages
            return validation, pruning, groups[chosen]
        stages.append({"validation": validation, "index_pruning": pruning})
        parent = groups[chosen]


def benchmark(args, snapshot, definitions, sets, profiles):
    connection = ["-h", args.host, "-p", str(args.port), "-U", "index_lab", "-w"]

    def psql(database, *commands):
        return execute([args.psql, "-XqAt", "-v", "ON_ERROR_STOP=1", *connection, "-d", database, *commands])

    psql("postgres", "-c", "CREATE DATABASE bench_seed TEMPLATE template0")
    if snapshot.suffix.lower() == ".sql":
        psql("bench_seed", "-f", str(snapshot))
    else:
        pg_restore = str(Path(args.psql).with_name("pg_restore"))
        execute([pg_restore, *connection, "-d", "bench_seed", "--exit-on-error",
                 "--no-owner", "--no-acl", "--no-tablespaces", str(snapshot)])

    psql("bench_seed", "-c", "ANALYZE")
    version = psql("bench_seed", "-c", "SHOW server_version").strip()
    discovery_seconds = {}
    auto = propose(psql, profiles, max_candidates=getattr(args, "max_candidates", 4),
                   estimate_order=getattr(args, "expand_candidates", False),
                   timings=discovery_seconds) if args.auto_candidates else None
    hypopg = None
    setup_seconds = 0.0
    finalists = getattr(args, "hypopg_finalists", None)
    if finalists is not None:
        started = perf_counter()
        hypopg = setup_hypopg(args, psql)
        setup_seconds = (perf_counter() - started) / len(profiles)

    def register(spec, label):
        definition = index_definition(spec)
        for name, ddl in definitions.items():
            if ddl == definition:
                return name
        while label in definitions:
            label += " +"
        definitions[label] = definition
        return label

    if auto:
        for suggestions in auto.values():
            for spec in suggestions:
                keys = ", ".join(spec["columns"])
                label = f"{spec['method'].upper()} {spec['schema']}.{spec['table']} ({keys})"
                spec["name"] = register(spec, label)
    dexter = dexter_suggestions(args, psql, profiles) if args.dexter else None
    if dexter:
        for suggestion in dexter["profiles"].values():
            suggestion["group"] = tuple(dict.fromkeys(
                register(spec, f"Dexter #{len(definitions) + 1}") for spec in suggestion["indexes"]
            ))
    names = {name: f"idxbench_{uuid4().hex}" for name in definitions}

    def measure(operations, groups, wall_seconds=None):
        samples = []
        profile_sizes = {i: [] for i in range(len(groups))}
        for round_number, order in benchmark_rounds(args.rounds, len(groups)):
            for i in order:
                started = perf_counter()
                psql("postgres", "-c", "CREATE DATABASE bench_trial TEMPLATE bench_seed")
                try:
                    index_names = [names[name] for name in groups[i]]
                    ddl = []
                    for name in groups[i]:
                        ddl += ["-c", f"CREATE INDEX {names[name]} {definitions[name]}"]
                    commands = ["-c", "SET statement_timeout = '90s'", *ddl]
                    for _, sql in operations:
                        commands += ["-c", f"EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) {sql}"]
                    if index_names:
                        keys = ", ".join(f"'{name}'" for name in index_names)
                        size_query = (
                            "SELECT coalesce(sum(pg_relation_size(c.oid)), 0) "
                            f"FROM pg_class c WHERE c.relkind = 'i' AND c.relname IN ({keys})"
                        )
                        commands += ["-c", size_query]
                    result = list(json_stream(psql("bench_trial", *commands)))
                    expected = len(operations) + bool(index_names)
                    if len(result) != expected:
                        raise ValueError("Число планов выполнения расходится с числом операций.")
                    if round_number <= 0:
                        continue
                    for (label, _), plan in zip(operations, result):
                        samples.append({"config": i, "round": round_number, "operation": label,
                                        "ms": plan[0]["Execution Time"]})
                    profile_sizes[i].append(result[-1] if index_names else 0)
                finally:
                    psql("postgres", "-c", "DROP DATABASE bench_trial")
                    if wall_seconds is not None:
                        wall_seconds[i] += perf_counter() - started
        return samples, [int(median(profile_sizes[i])) for i in range(len(groups))]

    def select(operations, own_sets, read_policy, dexter_group):
        groups = list(own_sets)
        dexter_id = None
        if dexter_group is not None:
            ids = {frozenset(group): i for i, group in enumerate(groups)}
            dexter_id = ids.get(frozenset(dexter_group), len(groups))
            if dexter_id == len(groups):
                groups.append(dexter_group)

        wall_seconds = [0.0] * len(groups)
        samples, sizes = measure(operations, groups, wall_seconds)
        result = evaluate_scenario(samples, groups, args.rounds, args.max_write_slowdown, operations,
                                   selection_count=len(own_sets), **read_policy)
        if args.auto_candidates:
            stats = result["measurements"]
            cutoff = stats[result["selected"]]["total"] * (1 + SELECTION_TOLERANCE_PCT / 100)
            near_best = [i for i, item in enumerate(stats[:len(own_sets)])
                         if item["eligible"] and item["total"] <= cutoff]
            result["selected"] = min(near_best,
                                     key=lambda i: (len(groups[i]), sizes[i], stats[i]["total"]),
                                     default=0)
        if dexter_group is not None or args.auto_candidates:
            result["index_sets"] = groups
        result["selection_count"] = len(own_sets)
        return result, groups, sizes, sum(wall_seconds[:len(own_sets)]), dexter_id

    reports = {}
    sizes = {}
    for profile, operations in profiles.items():
        operation_labels = {label for label, _ in operations}
        read_policy = {key: {label: value for label, value in getattr(args, key, {}).items()
                             if label in operation_labels}
                       for key in ("read_limits", "read_budgets")}
        profile_sets = list(sets)
        estimates = {}
        screening_seconds = 0.0
        protected_singletons = []
        if auto:
            known = {frozenset(group) for group in profile_sets}
            names_in_profile = [spec["name"] for spec in auto[profile]]
            automatic = [()]
            for width in range(1, len(names_in_profile) + 1):
                for group in combinations(names_in_profile, width):
                    automatic.append(group)
            if hypopg and len(automatic) > 1:
                started = perf_counter()
                automatic, estimates = shortlist(psql, operations, automatic, definitions,
                                                  identifier(hypopg["schema"]), finalists)
                # Стоимость SELECT не отражает обслуживание индексов при записи.
                # Проверяем одиночные наборы вместе с лидерами, даже если
                # планировщик поставил выше конфигурацию из нескольких индексов.
                kept = set(automatic)
                protected_singletons = [group for group in estimates if len(group) == 1
                                        and group not in kept and frozenset(group) not in known]
                automatic.extend(protected_singletons)
                screening_seconds = perf_counter() - started
                print(f"HypoPG · {profile}: {len(estimates)} оценок, "
                      f"{len(automatic)} автоматических наборов к замерам", file=sys.stderr, flush=True)
            profile_sets.extend(group for group in automatic if frozenset(group) not in known)
            print(f"Советник · {profile}: "
                  + (", ".join(s["name"] for s in auto[profile]) or "новых кандидатов нет"),
                  file=sys.stderr, flush=True)
        dexter_group = dexter["profiles"][profile]["group"] if dexter else None
        result, groups, sizes[profile], physical_seconds, dexter_config = select(
            operations, profile_sets, read_policy, dexter_group
        )
        if dexter:
            dexter["profiles"][profile]["config"] = dexter_config
        reports[profile] = result
        result["search"] = {
            "candidate_seconds": discovery_seconds.get(profile, 0.0),
            "hypopg_setup_seconds": setup_seconds,
            "screening_seconds": screening_seconds,
            "physical_seconds": physical_seconds,
            "selection_seconds": discovery_seconds.get(profile, 0.0) + setup_seconds
            + screening_seconds + physical_seconds,
            "configurations_measured": len(profile_sets),
        }
        if hypopg:
            result["search"]["additional_singletons"] = len(protected_singletons)
            physical = {frozenset(group) for group in profile_sets}
            result["hypopg_estimates"] = [
                {"indexes": group, "weighted_cost": cost, "measured": frozenset(group) in physical}
                for group, cost in estimates.items()
            ]
        result["recommendation"] = groups[result["selected"]]
        if args.validate_selection or getattr(args, "check_redundant_indexes", False):
            started = perf_counter()
            validation, pruning, chosen = validate_selection(
                args, measure, profile, operations, groups, result["selected"], dexter_config, read_policy,
            )
            result["search"]["validation_seconds"] = perf_counter() - started
            result["validation"] = validation
            result["recommendation"] = chosen
            if pruning is not None:
                result["index_pruning"] = pruning
    return {"postgresql": version, "rounds": args.rounds, "warmup_rounds": WARMUP_ROUNDS,
            "write_limit_pct": args.max_write_slowdown, "indexes": definitions,
            "read_limits_pct": getattr(args, "read_limits", {}),
            "read_budgets_ms": getattr(args, "read_budgets", {}),
            "index_sets": sets, "scenarios": reports, "index_bytes": sizes,
            **({"auto_candidates": auto, "selection_tolerance_pct": SELECTION_TOLERANCE_PCT}
               if auto is not None else {}),
            **({"dexter": dexter} if dexter else {}),
            **({"hypopg": {"version": hypopg["version"], "finalists": finalists}} if hypopg else {})}


def report(data):
    limit = data["write_limit_pct"]
    lines = [
        "# Проверка индексов на копии базы проекта", "",
        f"PostgreSQL {data['postgresql']}. Для каждого варианта и сценария: "
        f"{data['warmup_rounds']} прогрева и {data['rounds']} измеряемых повторов.", "",
        "Каждый прогон начинается с новой копии исходных данных и существующих индексов. "
        "Запросы выполняются последовательно. Таблица показывает медиану суммы времени выполнения "
        "внутри PostgreSQL. Время создания копии, индексов и фиксации транзакций в неё не включено.", "",
        ("Критерий выбора — время всей последовательности запросов." if limit is None else
         f"Допустимое замедление каждого вида записи относительно исходной базы — {limit:g}%."), "",
    ]
    if "selection_tolerance_pct" in data:
        lines += ["Среди собственных наборов в пределах 1% от лучшей медианы модуль выбирает "
                  "меньшее число индексов, затем меньший размер.", ""]
    if "hypopg" in data:
        lines += [f"HypoPG {data['hypopg']['version']}: до {data['hypopg']['finalists']} "
                  "лидеров по оценке, одиночные наборы и исходная база. "
                  "Оценки планировщика используются для отбора, решение основано на реальных замерах.", ""]
    if data.get("read_limits_pct"):
        limits = ", ".join(f"`{label}` +{limit:g}%" for label, limit in data["read_limits_pct"].items())
        lines += [f"Пределы замедления важных запросов относительно исходной базы — {limits}.", ""]
    if data.get("read_budgets_ms"):
        limits = ", ".join(f"`{label}` до {limit:g} мс" for label, limit in data["read_budgets_ms"].items())
        lines += [f"Пределы времени важных запросов за один прогон — {limits}.", ""]
    for profile, result in data["scenarios"].items():
        lines += [f"## {profile}", ""]
        index_sets = result.get("index_sets", data["index_sets"])
        if "search" in result:
            search = result["search"]
            lines += [f"Подбор занял {search['selection_seconds']:.2f} с. "
                      f"Физически проверено наборов: {search['configurations_measured']}.", ""]
            if "hypopg_estimates" in result:
                lines += [f"Виртуально оценено наборов: {len(result['hypopg_estimates'])}. "
                          f"Отбор по оценкам занял {search['screening_seconds']:.2f} с.", ""]
                if search.get("additional_singletons"):
                    lines += ["Одиночных вариантов добавлено к лидерам отбора: "
                              f"{search['additional_singletons']}.", ""]
            if "validation_seconds" in search:
                lines += [f"Отдельная контрольная серия заняла {search['validation_seconds']:.2f} с.", ""]
        if "auto_candidates" in data:
            candidates = data["auto_candidates"][profile]
            lines += ["Кандидаты из планов SELECT:", ""]
            lines += [f"- {s['name']} — запросы {', '.join(s['queries'])}." for s in candidates]
            if not candidates:
                lines += ["Подходящих новых кандидатов не найдено."]
            lines += [""]
        if "dexter" in data:
            dexter = data["dexter"]
            suggestion = dexter["profiles"][profile]
            indexes = ", ".join(f"`{s['schema']}.{s['table']} ({', '.join(s['columns'])})`"
                                for s in suggestion["indexes"])
            lines += [f"Dexter {dexter['version']} (HypoPG {dexter['hypopg_version']}). "
                      f"Уникальных запросов SELECT: {len(suggestion['queries'])}. "
                      f"Рекомендация: {indexes or 'оставить исходные индексы'}.", "",
                      "| Рекомендация | Конфигурация | Чтение, мс | Вставка, мс | Обновление, мс | Весь сценарий, мс |",
                      "|---|---|---:|---:|---:|---:|"]
            variants = [("Исходная база", 0), ("Выбор до контроля", result["selected"]),
                        ("Dexter", suggestion["config"])]
            for label, i in variants:
                stats = result["measurements"][i]
                group = " + ".join(index_sets[i]) or "Исходные индексы"
                lines.append(f"| {label} | {group} | {stats['read']:.2f} | {stats['insert']:.2f} | "
                             f"{stats['update']:.2f} | {stats['total']:.2f} |")
            if len({i for _, i in variants}) < len(variants):
                lines += ["", "Совпадающие конфигурации используют одну и ту же серию замеров."]
            lines += [""]
        lines += ["| Дополнительные индексы | Медиана, мс | Диапазон, мс | Чтение¹, мс | Размер, КиБ |",
                  "|---|---:|---:|---:|---:|"]
        for i, group in enumerate(index_sets):
            check = result["measurements"][i]
            low, high = check["total_range"]
            label = " + ".join(group) or "Исходная база"
            size_kib = data["index_bytes"][profile][i] / 1024
            lines.append(f"| {label} | {check['total']:.2f} | "
                         f"{low:.2f}–{high:.2f} | {check['read']:.2f} | {size_kib:.0f} |")
        if "validation" in result:
            control = result["validation"]
            lines += ["", "Контрольная серия для заранее выбранных конфигураций", "",
                      "| Индексы | Чтение, мс | Вставка, мс | Обновление, мс | Весь сценарий, мс |",
                      "|---|---:|---:|---:|---:|"]
            groups = control.get("index_sets")
            if groups is None:
                groups = [index_sets[i] for i in control["config_ids"]]
            for group, stats in zip(groups, control["measurements"]):
                label = " + ".join(group) or "Исходная база"
                lines.append(f"| {label} | {stats['read']:.2f} | {stats['insert']:.2f} | "
                             f"{stats['update']:.2f} | {stats['total']:.2f} |")
        chosen = result.get("recommendation", index_sets[result["selected"]])
        if "index_pruning" in result:
            pruning = result["index_pruning"]
            stats = control["measurements"]
            full_time = stats[pruning["full_config"]]["total"]
            final = pruning["recommended_config"]
            stages = pruning.get("previous_stages", [])
            lines += ["", "### Проверка исключения индексов", "",
                      f"Полный выбранный набор: {full_time:.2f} мс. "
                      f"Допустимое замедление полного сценария: {pruning['tolerance_pct']:g}%.", ""]
            if stages:
                lines += [f"Выполнено этапов исключения: {len(stages) + 1}. "
                          "На каждом этапе сокращённый вариант сравнивается с первоначальным полным набором.", ""]
            if pruning["removals"]:
                lines += ["| Исключённый индекс | Весь сценарий, мс | Разница, мс | Решение |",
                          "|---|---:|---:|---|"]
                for trial in pruning["removals"]:
                    i = trial["config"]
                    total = stats[i]["total"]
                    verdict = "Исключён" if i == final else "Вариант отклонён"
                    lines.append(f"| {trial['index']} | {total:.2f} | {total - full_time:+.2f} | {verdict} |")
            else:
                lines += ["Исходная конфигурация выбрана без дополнительных индексов."]
            if final == 0 and not stats[pruning["full_config"]]["eligible"]:
                lines += ["", "В контроле полный набор превысил один из заданных пределов."]
            chosen = groups[final]
        stats = result["measurements"]
        tested = index_sets
        if "validation" in result:
            stats = result["validation"]["measurements"]
            tested = groups
        chosen_stats = stats[tested.index(chosen)]
        if not chosen_stats["eligible"]:
            lines += ["", "Ни один доступный для рекомендации набор не подтвердил заданные пределы."]
        if chosen_stats.get("read_queries"):
            lines += ["", "| Запрос | Исходная база, мс | Рекомендация, мс | Разница, мс |",
                      "|---|---:|---:|---:|"]
            for label, value in chosen_stats["read_queries"].items():
                baseline = stats[0]["read_queries"][label]
                lines.append(f"| `{label}` | {baseline:.3f} | {value:.3f} | {value - baseline:+.3f} |")
            lines += ["", "Для повторяющегося запроса учитывается сумма его вызовов за один прогон."]
        lines += ["", f"**Рекомендация:** {' + '.join(chosen) if chosen else 'оставить исходные индексы'}.", ""]
        if chosen:
            lines += ["```sql"]
            lines += [f"CREATE INDEX {data['indexes'][name]};" for name in chosen]
            lines += ["```", ""]
    lines.append("¹ Медиана суммарного времени чтения за измеряемый повтор. "
                 "Медиана всего сценария рассчитана по суммарному времени каждого повтора. "
                 "Отдельные замеры операций сохранены в JSON.")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True, type=Path, help="JSON с копией базы и экспериментом.")
    parser.add_argument("--validate-selection", action="store_true",
                        help="Повторно измерить исходную базу и выбранные наборы в отдельной серии.")
    parser.add_argument("--check-redundant-indexes", action="store_true",
                        help="В контроле сравнить выбранный набор с вариантами без одного индекса.")
    parser.add_argument("--prune-repeatedly", action="store_true",
                        help="Повторять исключение, сравнивая каждый результат с первоначальным набором.")
    parser.add_argument("--rounds", type=int, default=MEASURED_ROUNDS)
    parser.add_argument("--max-write-slowdown", type=float)
    parser.add_argument("--max-read-slowdown", action="append", default=[], metavar="SELECT=ПРОЦЕНТ",
                        help="Предел замедления одного SELECT относительно исходной базы. Можно повторять.")
    parser.add_argument("--max-read-ms", action="append", default=[], metavar="SELECT=МС",
                        help="Предел времени одного SELECT за прогон. Можно повторять.")
    parser.add_argument("--json", type=Path, help="Сохранить метрики и исходные замеры.")
    parser.add_argument("--dexter", help="Сравнить с рекомендациями Dexter для SELECT каждого сценария.")
    parser.add_argument("--hypopg-share", type=Path, help="Каталог с extension/hypopg.control.")
    parser.add_argument("--auto-candidates", action="store_true",
                        help="Подбирать кандидатов по планам SELECT и статистике PostgreSQL.")
    parser.add_argument("--hypopg-finalists", nargs="?", const=3, type=int, metavar="N",
                        help="Оценить комбинации через HypoPG, замерить N лидеров и одиночные наборы.")
    parser.add_argument("--max-candidates", default=4, type=int, choices=range(1, 9), metavar="N",
                        help="Верхняя граница числа автоматически предложенных индексов, от 1 до 8.")
    parser.add_argument("--expand-candidates", action="store_true",
                        help="Рассматривать также пары столбцов с условиями равенства по обоим.")
    parser.add_argument("--psql", required=True, help=argparse.SUPPRESS)
    parser.add_argument("--host", required=True, help=argparse.SUPPRESS)
    parser.add_argument("--port", required=True, help=argparse.SUPPRESS)
    args = parser.parse_args()
    if not Path(args.host).is_absolute():
        parser.error("Запускай этот режим через run_demo.sh с локальным сокетом.")
    if not 4 <= args.rounds <= 30:
        parser.error("Укажи от 4 до 30 повторов.")
    if args.hypopg_finalists is not None and (not args.auto_candidates or args.hypopg_finalists < 1):
        parser.error("Для отбора HypoPG укажи --auto-candidates и положительное число финалистов.")
    if args.expand_candidates and not args.auto_candidates:
        parser.error("--expand-candidates требует --auto-candidates.")
    if args.prune_repeatedly:
        args.check_redundant_indexes = True
    limit = args.max_write_slowdown
    if limit is not None and (not math.isfinite(limit) or limit < 0):
        parser.error("Предел замедления должен быть конечным неотрицательным числом.")
    try:
        snapshot, definitions, sets, profiles = load_config(args.project.resolve(), args.auto_candidates)
        used_reads = {label for operations in profiles.values() for label, _ in operations
                      if label.startswith("select_")}
        args.read_limits = parse_read_policy(args.max_read_slowdown, used_reads)
        args.read_budgets = parse_read_policy(args.max_read_ms, used_reads)
        data = benchmark(args, snapshot, definitions, sets, profiles)
        if args.json:
            args.json.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
        print(report(data))
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as error:
        parser.exit(1, f"Ошибка эксперимента: {error}\n")


def parse_read_policy(rules, used_reads):
    limits = {}
    for rule in rules:
        label, _, raw = rule.partition("=")
        if label not in used_reads or label in limits or not raw:
            raise ValueError(f"Укажи использованный SELECT и один предел в формате SELECT=ЧИСЛО: {rule}")
        value = float(raw)
        if not math.isfinite(value) or value < 0:
            raise ValueError(f"Предел должен быть конечным и неотрицательным: {rule}")
        limits[label] = value
    return limits


if __name__ == "__main__":
    main()
