"""Прототип подбора B-tree индексов для тестовой таблицы PostgreSQL."""

import argparse
from dataclasses import dataclass
from itertools import combinations
import json
import math
import os
from pathlib import Path
import re
from statistics import median
import subprocess
from tempfile import TemporaryDirectory
from typing import Optional, Tuple
from uuid import uuid4

from scenarios import (MEASURED_ROUNDS, PROFILES, WARMUP_ROUNDS, benchmark_rounds,
                       evaluate_scenario, mixed_operations, scenario_report)


PROJECT = Path(__file__).resolve().parent
COLUMNS = r"(?:id|user_id|category_id|created_at|payload)"
INDEX_COLUMNS = r"(?:id|user_id|category_id)"
EVENT_COLUMNS = "id integer, user_id integer, category_id integer, created_at timestamp, payload text"
SELECT = re.compile(
    rf"SELECT (?P<columns>\*|{COLUMNS}(?: *, *{COLUMNS})*) FROM events"
    rf"(?: WHERE (?P<conditions>{INDEX_COLUMNS} *(?:<=|>=|=|<|>) *[0-9]{{1,9}}"
    rf"(?: AND {INDEX_COLUMNS} *(?:<=|>=|=|<|>) *[0-9]{{1,9}})*))?"
    rf"(?: ORDER BY (?P<sort>{COLUMNS})(?: (?:ASC|DESC))?)?"
    r"(?: LIMIT [0-9]{1,9})?",
    re.IGNORECASE,
)
CONDITION = re.compile(rf"({INDEX_COLUMNS}) *(<=|>=|=|<|>) *[0-9]+", re.IGNORECASE)


@dataclass(frozen=True)
class Query:
    sql: str
    conditions: Tuple[Tuple[str, str], ...]
    sort: Optional[str]


def load_queries(path):
    source = "\n".join(
        line for line in path.read_text(encoding="utf-8").splitlines()
        if not line.lstrip().startswith("--")
    )
    queries = []
    for statement in source.split(";"):
        sql = " ".join(statement.split())
        if not sql:
            continue
        parsed = SELECT.fullmatch(sql)
        if not parsed:
            raise ValueError(f"Неподдерживаемый запрос: {sql[:120]}")
        conditions = parsed["conditions"] or ""
        queries.append(Query(sql, tuple(CONDITION.findall(conditions.lower())), parsed["sort"]))
    if not queries:
        raise ValueError("В файле нет запросов.")
    return queries


def propose_indexes(queries):
    """Кандидаты берутся из фильтров и сортировки. По id уже есть индекс."""
    supported = {"user_id", "category_id", "created_at"}
    candidates = set()
    for query in queries:
        equality = {column for column, op in query.conditions if op == "="} & supported
        ranges = {column for column, op in query.conditions if op != "="} & supported
        sort = query.sort.lower() if query.sort else None
        sorting = {sort} & supported
        candidates.update((column,) for column in equality | ranges | sorting)
        candidates.update(combinations(sorted(equality), 2))
        candidates.update(
            (leading, trailing) for leading in equality for trailing in ranges | sorting
            if leading != trailing
        )
    return sorted(candidates, key=lambda index: (len(index), index))


def rows_sql(start, end):
    # PostgreSQL получает один и тот же набор значений для каждой конфигурации.
    return f"""SELECT g,
       1 + (hashint8(g::bigint)::bigint & 2147483647) % 5000,
       1 + (hashint8(g::bigint + 19001)::bigint & 2147483647) % 20,
       TIMESTAMP '2024-01-01' + g * INTERVAL '1 second',
       md5(g::text)
FROM generate_series({start}, {end}) AS series(g)"""


def create_index(columns, name=None):
    target = f"{name} ON events" if name else "ON events"
    return f"CREATE INDEX {target} USING btree ({', '.join(columns)})"


def seed_sql(schema, rows):
    return [
        "SELECT json_build_object('version', current_setting('server_version'));",
        "BEGIN;",
        f"CREATE SCHEMA {schema};",
        f"SET LOCAL search_path TO pg_catalog, {schema}, pg_temp;",
        "SET LOCAL jit TO off;",
        "SET LOCAL max_parallel_workers_per_gather TO 0;",
        "SET LOCAL statement_timeout TO '90s';",
        f"CREATE TEMP TABLE seed ({EVENT_COLUMNS});",
        f"INSERT INTO pg_temp.seed {rows_sql(1, rows)};",
    ]


def index_names(indexes):
    return [f"candidate_idx_{i}" for i in range(1, len(indexes) + 1)]


def prepare_table(schema, indexes):
    commands = [
        f"CREATE TABLE {schema}.events (LIKE pg_temp.seed, PRIMARY KEY (id));",
        "INSERT INTO events SELECT * FROM pg_temp.seed ORDER BY id;",
    ]
    for name, columns in zip(index_names(indexes), indexes):
        commands.append(create_index(columns, name) + ";")
    return commands + ["ANALYZE events;"]


def benchmark_sql(queries, candidates, rows, batch, rounds, dexter_indexes=None):
    schema = "index_lab_" + uuid4().hex
    commands = seed_sql(schema, rows)
    index_sets = [()] + [(columns,) for columns in candidates]
    if dexter_indexes is not None:
        index_sets.append(dexter_indexes)
    operations = [(f"select_{i}", query.sql) for i, query in enumerate(queries, 1)]
    writes = [
        ("insert", f"INSERT INTO events {rows_sql(rows + 1, rows + batch)}"),
        ("update", f"UPDATE events SET category_id = category_id % 20 + 1 WHERE id <= {batch}"),
    ]

    for round_number, order in benchmark_rounds(rounds, len(index_sets)):
        for number in order:
            indexes = index_sets[number]
            commands.extend(prepare_table(schema, indexes))
            names = index_names(indexes)
            for label, sql in operations + writes:
                commands.extend(explain_sample(round_number, number, label, round_number <= 0, sql))
            if names and round_number > 0:
                size_sql = " + ".join(f"pg_relation_size('{name}'::regclass)" for name in names)
                commands.append(
                    f"SELECT json_build_object('config', {number}, 'index_bytes', "
                    f"{size_sql});"
                )
            commands.append("DROP TABLE events;")
    commands.append("ROLLBACK;")
    return "\n".join(commands)


def explain_sample(round_number, number, label, warmup, sql):
    return [
        f"SELECT json_build_object('round', {round_number}, 'config', {number}, "
        f"'operation', '{label}', 'warmup', {str(warmup).lower()});",
        "EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) " + sql + ";",
    ]


def run_sql(args, script):
    process = subprocess.run(
        [
            args.psql, "-XqwAt", "--set=ON_ERROR_STOP=1",
            "--host", args.host, "--port", str(args.port),
            "--username", "index_lab", "--dbname", "postgres",
        ],
        input=script, capture_output=True, encoding="utf-8",
    )
    if process.returncode:
        raise ValueError(process.stderr.strip() or "psql завершился с ошибкой.")
    return process.stdout


def run_dexter(args, queries):
    extension_path = ""
    pg_options = "-c jit=off -c max_parallel_workers_per_gather=0"
    if args.hypopg_share:
        path = str(args.hypopg_share.resolve())
        extension_path = "SET extension_control_path TO '" + path.replace("'", "''") + "';"
        pg_options += " -c extension_control_path=" + re.sub(r"(\s|\\)", r"\\\1", path)
    hypopg_version = run_sql(args, f"""
SET standard_conforming_strings TO on;
{extension_path}
CREATE EXTENSION hypopg WITH SCHEMA public;
CREATE TABLE public.events ({EVENT_COLUMNS}, PRIMARY KEY (id));
INSERT INTO public.events {rows_sql(1, args.rows)};
ANALYZE public.events;
SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'hypopg';
""").strip()

    def invoke(*arguments):
        process = subprocess.run(
            [args.dexter, *arguments], capture_output=True, encoding="utf-8",
            env={**os.environ, "PGOPTIONS": pg_options},
        )
        if process.returncode:
            raise ValueError(process.stderr.strip() or process.stdout.strip() or "Ошибка Dexter.")
        return re.sub(r"\x1b\[[0-9;]*m", "", process.stdout).strip()

    try:
        version = invoke("--version")
        with TemporaryDirectory(prefix="dexter-workload-") as directory:
            workload = Path(directory) / "workload.sql"
            workload.write_text("".join(query.sql + ";\n" for query in queries), encoding="utf-8")
            log = invoke("-h", args.host, "-p", str(args.port), "-U", "index_lab",
                         "-d", "postgres", str(workload))
    finally:
        run_sql(args, "DROP TABLE public.events;")

    indexes = []
    allowed = {"id", "user_id", "category_id", "created_at", "payload"}
    for line in log.splitlines():
        if "Index found:" not in line:
            continue
        match = re.search(r"Index found: public\.events \(([a-z_, ]+)\)$", line)
        if not match:
            raise ValueError(f"Не удалось разобрать рекомендацию Dexter: {line}")
        columns = tuple(column.strip() for column in match[1].split(","))
        if not set(columns) <= allowed:
            raise ValueError(f"Неизвестные столбцы в рекомендации Dexter: {line}")
        if columns not in indexes:
            indexes.append(columns)
    if not indexes and "No new indexes found" not in log:
        raise ValueError(f"Dexter не выдал результат подбора: {log}")
    return {"version": version, "hypopg_version": hypopg_version, "log": log, "indexes": indexes}


def json_stream(source):
    decoder = json.JSONDecoder()
    position = 0
    while position < len(source):
        while position < len(source) and source[position].isspace():
            position += 1
        if position < len(source):
            item, position = decoder.raw_decode(source, position)
            yield item


def uses_candidate(plan):
    if plan.get("Index Name", "").startswith("candidate_idx_"):
        return True
    return any(uses_candidate(child) for child in plan.get("Plans", []))


def parse_results(source):
    objects = iter(json_stream(source))
    version = next(objects)["version"]
    samples, sizes = [], []
    for item in objects:
        if "index_bytes" in item:
            sizes.append(item)
            continue
        result = next(objects)[0]
        if not item.pop("warmup"):
            samples.append({
                **item,
                "ms": result["Execution Time"],
                "uses_candidate": uses_candidate(result["Plan"]),
            })
    return version, samples, sizes


def summarize_timings(samples, sizes, number, rounds):
    trials = {i: {} for i in range(1, rounds + 1)}
    for sample in samples:
        if sample["config"] == number:
            trials[sample["round"]][sample["operation"]] = sample["ms"]
    index_sizes = [size["index_bytes"] for size in sizes if size["config"] == number]
    return {
        "read_ms": median(sum(ms for key, ms in trial.items() if key.startswith("select_"))
                          for trial in trials.values()),
        "insert_ms": median(trial["insert"] for trial in trials.values()),
        "update_ms": median(trial["update"] for trial in trials.values()),
        "index_bytes": int(median(index_sizes)) if index_sizes else 0,
    }


def summarize(samples, sizes, candidates, args):
    used = {s["config"] for s in samples if s["operation"].startswith("select_") and s["uses_candidate"]}
    results = [
        {"columns": columns, **summarize_timings(samples, sizes, number, args.rounds)}
        for number, columns in enumerate([()] + candidates)
    ]

    base = results[0]
    for number, result in enumerate(results[1:], 1):
        read_gain = 100 * (1 - result["read_ms"] / base["read_ms"])
        insert_loss = 100 * (result["insert_ms"] / base["insert_ms"] - 1)
        update_loss = 100 * (result["update_ms"] / base["update_ms"] - 1)
        reasons = []
        if number not in used:
            reasons.append("индекс не использовался в планах чтения")
        if read_gain < args.min_read_gain:
            reasons.append(f"ускорение чтения ниже {args.min_read_gain:g}%")
        if insert_loss > args.max_write_slowdown:
            reasons.append(f"INSERT замедлился больше чем на {args.max_write_slowdown:g}%")
        if update_loss > args.max_write_slowdown:
            reasons.append(f"UPDATE замедлился больше чем на {args.max_write_slowdown:g}%")
        result.update(read_gain_pct=read_gain, insert_slowdown_pct=insert_loss,
                      update_slowdown_pct=update_loss, rejected_for=reasons)

    passed = [result for result in results[1:] if not result["rejected_for"]]
    best = min(passed, key=lambda result: (result["read_ms"], result["index_bytes"]), default=None)
    return results, best


def markdown_report(version, queries, results, best, args, dexter=None):
    lines = [
        "# Сравнение модуля с Dexter" if dexter else "# Первый эксперимент по подбору индексов", "",
        f"PostgreSQL {version}. Строк в таблице: {args.rows:,}. "
        f"Прогревов: {WARMUP_ROUNDS}. Измеряемых повторов: {args.rounds}. Строк в каждой операции записи: {args.batch:,}.", "",
        f"Минимальное ускорение чтения: {args.min_read_gain:g}%. "
        f"Допустимое замедление каждой операции записи: {args.max_write_slowdown:g}%.", "",
        "В таблице приведены медианы в миллисекундах. Чтение — сумма времени всех SELECT за один повтор.", "",
    ]
    if dexter:
        dexter_names = ", ".join("`(" + ", ".join(columns) + ")`" for columns in dexter["indexes"])
        ours = "`(" + ", ".join(best["columns"]) + ")`" if best else "только первичный ключ"
        lines.extend([
            f"Dexter {dexter['version']} использовал HypoPG {dexter['hypopg_version']} "
            f"и предложил {dexter_names or 'оставить исходную конфигурацию'}. "
            "В замерах весь набор Dexter установлен одновременно.", "",
            "| Вариант | Чтение, мс | INSERT, мс | UPDATE, мс | Размер доп. индексов, КиБ |",
            "|---|---:|---:|---:|---:|",
        ])
        for name, result in [("Исходная база", results[0]), (f"Наш модуль ({ours})", best or results[0]),
                             ("Dexter", dexter["timings"])]:
            lines.append(
                f"| {name} | {result['read_ms']:.3f} | {result['insert_ms']:.3f} | "
                f"{result['update_ms']:.3f} | {result['index_bytes'] / 1024:.0f} |"
            )
        if not best:
            lines.extend(["", "Модуль оставил исходную конфигурацию, поэтому для этих двух строк "
                           "использованы одни и те же замеры."])
        base = results[0]
        changes = {
            operation: 100 * (dexter["timings"][operation] / base[operation] - 1)
            for operation in ("read_ms", "insert_ms", "update_ms")
        }
        lines.extend([
            "",
            "Изменение времени у Dexter относительно исходной базы",
            "",
            f"- Чтение: {changes['read_ms']:+.1f}%.",
            f"- INSERT: {changes['insert_ms']:+.1f}%.",
            f"- UPDATE: {changes['update_ms']:+.1f}%.",
            "",
            "Замеры относятся к синтетической нагрузке этого эксперимента. "
            "Наш модуль оценивает кандидатов по одному, а рекомендации Dexter применяются одним набором.",
        ])
        lines.extend(["", "### Кандидаты нашего модуля", ""])
    lines.extend([
        "| Конфигурация | Чтение, мс | INSERT, мс | UPDATE, мс | Размер доп. индекса, КиБ |",
        "|---|---:|---:|---:|---:|",
    ])
    for result in results:
        label = "(" + ", ".join(result["columns"]) + ")" if result["columns"] else "Только первичный ключ"
        lines.append(
            f"| {label} | {result['read_ms']:.3f} | {result['insert_ms']:.3f} | "
            f"{result['update_ms']:.3f} | {result['index_bytes'] / 1024:.0f} |"
        )
    lines.append("")
    if best:
        lines.append(f"**Рекомендация:** `{create_index(best['columns'])};`")
    else:
        lines.append("**Рекомендация:** оставить исходную конфигурацию.")
    lines.extend(["", "Положительный процент для записи означает замедление.", ""])
    for result in results[1:]:
        reason = "; ".join(result["rejected_for"]) or "соответствует порогам"
        label = ", ".join(result["columns"])
        lines.append(
            f"- `({label})` — ускорение чтения {result['read_gain_pct']:+.1f}%, "
            f"изменение времени INSERT {result['insert_slowdown_pct']:+.1f}%, "
            f"UPDATE {result['update_slowdown_pct']:+.1f}%. {reason.capitalize()}."
        )
    lines.extend(["", "Запросы для чтения", "", "```sql"])
    lines.extend(query.sql + ";" for query in queries)
    lines.append("```")
    return "\n".join(lines)


def run_scenarios(args, queries, dexter):
    indexes = dexter["indexes"]
    sets = [()] + [(index,) for index in indexes] + list(combinations(indexes, 2))
    data = {"rows": args.rows, "batch": args.batch, "rounds": args.rounds, "warmup_rounds": WARMUP_ROUNDS,
            "dexter": dexter, "index_sets": sets, "queries": [q.sql for q in queries],
            "write_limit_pct": args.max_write_slowdown, "scenarios": {}}
    reads = [(f"select_{i}", q.sql) for i, q in enumerate(queries, 1)]
    for title, (cycles, writes) in PROFILES.items():
        operations = mixed_operations(reads, cycles, writes, args.rows, args.batch, rows_sql)
        schema = "index_lab_" + uuid4().hex
        commands = seed_sql(schema, args.rows)
        for round_number, order in benchmark_rounds(args.rounds, len(sets)):
            for config in order:
                commands.extend(prepare_table(schema, sets[config]))
                for label, sql in operations:
                    commands.extend(explain_sample(round_number, config, label, round_number <= 0, sql))
                commands.append("DROP TABLE events;")
        commands.append("ROLLBACK;")
        version, samples, _ = parse_results(run_sql(args, "\n".join(commands)))
        data["postgresql"] = version
        data["scenarios"][title] = evaluate_scenario(samples, sets, args.rounds,
                                                      args.max_write_slowdown, operations)
    if args.json:
        args.json.write_text(json.dumps(data, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(scenario_report(data))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=200_000)
    parser.add_argument("--batch", type=int, default=5_000)
    parser.add_argument("--rounds", type=int, default=MEASURED_ROUNDS)
    parser.add_argument("--max-write-slowdown", type=float)
    parser.add_argument("--min-read-gain", type=float)
    parser.add_argument("--workload", type=Path, default=PROJECT / "workload.sql")
    parser.add_argument("--json", type=Path, help="Путь для сохранения исходных замеров.")
    parser.add_argument("--dexter", help="Команда Dexter для сравнения на тестовой базе.")
    parser.add_argument("--hypopg-share", type=Path,
                        help="Для PostgreSQL 18+: отдельный каталог с extension/hypopg.control.")
    parser.add_argument("--psql", default="psql", help=argparse.SUPPRESS)
    parser.add_argument("--host", required=True, help=argparse.SUPPRESS)
    parser.add_argument("--port", required=True, type=int, help=argparse.SUPPRESS)
    parser.add_argument("--scenarios", action="store_true",
                        help="Проверить подмножества индексов Dexter на двух смешанных нагрузках.")
    args = parser.parse_args()
    if args.scenarios:
        if not args.dexter or args.rounds < 4:
            parser.error("Для --scenarios нужны --dexter и минимум 4 повтора.")
        if args.min_read_gain is not None:
            parser.error("--min-read-gain применяется в режиме одиночных кандидатов.")
    else:
        if args.max_write_slowdown is None:
            args.max_write_slowdown = 10
        if args.min_read_gain is None:
            args.min_read_gain = 5
    if not 1 <= args.batch <= args.rows or not 2 <= args.rounds <= 30:
        parser.error("Нужно 1 <= batch <= rows и от 2 до 30 повторов.")
    if ((args.max_write_slowdown is not None and
         (not math.isfinite(args.max_write_slowdown) or args.max_write_slowdown < 0))
            or (args.min_read_gain is not None and not 0 <= args.min_read_gain <= 100)):
        parser.error("Укажи конечное замедление >= 0 и ускорение от 0 до 100.")

    try:
        queries = load_queries(args.workload)
        dexter = run_dexter(args, queries) if args.dexter else None
        if args.scenarios:
            return run_scenarios(args, queries, dexter)
        candidates = propose_indexes(queries)
        version, samples, sizes = parse_results(run_sql(
            args, benchmark_sql(queries, candidates, args.rows, args.batch, args.rounds,
                                dexter["indexes"] if dexter else None),
        ))
        results, best = summarize(samples, sizes, candidates, args)
        if dexter:
            dexter["measurement_config"] = len(candidates) + 1
            dexter["timings"] = summarize_timings(samples, sizes, dexter["measurement_config"], args.rounds)
        if args.json:
            args.json.write_text(json.dumps({
                "postgresql": version, "rows": args.rows, "batch": args.batch,
                "rounds": args.rounds, "warmup_rounds": WARMUP_ROUNDS, "min_read_gain_pct": args.min_read_gain,
                "max_write_slowdown_pct": args.max_write_slowdown,
                "queries": [query.sql for query in queries], "samples": samples,
                "configurations": results, "recommendation": best,
                **({"dexter": dexter} if dexter else {}),
            }, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(markdown_report(version, queries, results, best, args, dexter))
    except (OSError, ValueError, ZeroDivisionError) as error:
        parser.exit(1, f"Ошибка эксперимента: {error}\n")


if __name__ == "__main__":
    main()
