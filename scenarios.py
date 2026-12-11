"""Выбор конфигурации по полному циклу чтения и записи."""

from collections import Counter
from statistics import median


WARMUP_ROUNDS = 3
MEASURED_ROUNDS = 25


# Число проходов по файлу SELECT и число пар пакетных операций записи.
PROFILES = {"Преобладает чтение": (12, 1), "Частая запись": (1, 4)}


def mixed_operations(reads, cycles, writes, rows, batch, generate_rows):
    # Позиции задают порядок чередования, а не задержки между запросами.
    all_reads = reads * cycles
    schedule = [((i + 0.5) / len(all_reads), label, sql)
                for i, (label, sql) in enumerate(all_reads)]
    for i in range(writes):
        first = rows + i * batch + 1
        insert = "INSERT INTO events " + generate_rows(first, first + batch - 1)
        offset = (i * batch) % (rows - batch + 1)
        update = (f"UPDATE events SET category_id = category_id % 20 + 1 "
                  f"WHERE id > {offset} AND id <= {offset + batch}")
        schedule.extend([((i + 0.25) / writes, "insert", insert),
                         ((i + 0.75) / writes, "update", update)])
    return [(label, sql) for _, label, sql in sorted(schedule)]


def evaluate_scenario(samples, sets, rounds, write_limit, operations, selection_count=None,
                      *, read_limits=None, read_budgets=None):
    order = [label for label, _ in operations]
    reads = dict.fromkeys(label for label in order if label.startswith("select_"))
    kinds = ["read", "insert", "update"]
    if any(label.startswith("delete_") for label in order):
        kinds.append("delete")
    grouped = {}
    for sample in samples:
        grouped.setdefault((sample["config"], sample["round"]), []).append(sample)
    configs = []
    for i in range(len(sets)):
        trials = []
        query_trials = {label: [] for label in reads}
        for r in range(1, rounds + 1):
            part = grouped.get((i, r), [])
            if [sample["operation"] for sample in part] != order:
                raise ValueError("Набор выполненных операций расходится со сценарием.")
            times = dict.fromkeys(kinds, 0.0)
            query_times = dict.fromkeys(reads, 0.0)
            for sample in part:
                label = sample["operation"]
                kind = label.split("_", 1)[0]
                times["read" if kind == "select" else kind] += sample["ms"]
                if label in query_times:
                    query_times[label] += sample["ms"]
            for label, elapsed in query_times.items():
                query_trials[label].append(elapsed)
            trials.append({**times, "total": sum(times.values())})
        result = {key: median(trial[key] for trial in trials) for key in trials[0]}
        result["total_range"] = [min(t["total"] for t in trials), max(t["total"] for t in trials)]
        if reads:
            result["read_queries"] = {label: median(times) for label, times in query_trials.items()}
        configs.append(result)
    read_thresholds = dict(read_budgets or {})
    for label, limit in (read_limits or {}).items():
        relative = configs[0]["read_queries"][label] * (1 + limit / 100)
        read_thresholds[label] = min(relative, read_thresholds.get(label, relative))
    for result in configs:
        result["eligible"] = write_limit is None or all(
            result[kind] <= configs[0][kind] * (1 + write_limit / 100)
            for kind in kinds if kind != "read"
        )
        if read_thresholds:
            result["slow_reads"] = [
                label for label, limit in read_thresholds.items() if result["read_queries"][label] > limit
            ]
            result["eligible"] = result["eligible"] and not result["slow_reads"]
    eligible = [i for i, result in enumerate(configs[:selection_count]) if result["eligible"]]
    winner = min(eligible, key=lambda i: (configs[i]["total"], len(sets[i])), default=0)
    return {"operations": order, "selected": winner, "measurements": configs, "samples": samples}


def benchmark_rounds(rounds, configurations):
    """Вращаем порядок конфигураций и исключаем прогревы из нумерации замеров."""
    order = list(range(configurations))
    for i in range(WARMUP_ROUNDS + rounds):
        shift = i % configurations
        yield i + 1 - WARMUP_ROUNDS, order[shift:] + order[:shift]


def configuration_name(indexes):
    return " + ".join("(" + ", ".join(columns) + ")" for columns in indexes) or "Только первичный ключ"


def scenario_report(data):
    limit = data["write_limit_pct"]
    lines = [
        "# Выбор индексов при разной частоте чтения и записи", "",
        f"PostgreSQL {data['postgresql']}, Dexter {data['dexter']['version']}, "
        f"HypoPG {data['dexter']['hypopg_version']}. Исходная таблица содержит {data['rows']} строк. "
        f"Один INSERT и один UPDATE обрабатывают по {data['batch']} строк каждый.", "",
        f"На каждую конфигурацию в каждом сценарии приходится {data['warmup_rounds']} прогрева и "
        f"{data['rounds']} измеряемых повторов. Модуль выбирает наименьшую медиану. "
        "Каждый повтор начинается с новой копии данных. "
        "Все операции выполняются последовательно в одном соединении. Время измеряется внутри "
        "PostgreSQL и исключает подготовку таблиц, индексов, прогрев, передачу данных и COMMIT.", "",
        ("Дополнительный порог для записи отключён." if limit is None else
         f"Допустимое замедление каждого вида записи относительно базы составляет {limit:g}%."), "",
    ]
    for title, scenario in data["scenarios"].items():
        counts = Counter(scenario["operations"])
        reads = len(scenario["operations"]) - counts["insert"] - counts["update"]
        lines.extend([
            f"## {title}", "",
            f"За один повтор выполняются {reads} SELECT, {counts['insert']} INSERT, {counts['update']} UPDATE.", "",
            "| Дополнительные индексы | Медиана, мс | Диапазон, мс | Чтение¹ | INSERT¹ | UPDATE¹ |",
            "|---|---:|---:|---:|---:|---:|",
        ])
        for i, indexes in enumerate(data["index_sets"]):
            check = scenario["measurements"][i]
            low, high = check["total_range"]
            lines.append(f"| {configuration_name(indexes)} | {check['total']:.2f} | "
                         f"{low:.2f}–{high:.2f} | {check['read']:.2f} | {check['insert']:.2f} | {check['update']:.2f} |")
        winner = scenario["selected"]
        lines.extend(["", f"**Выбор модуля:** {configuration_name(data['index_sets'][winner])}.", ""])
    lines.append("¹ Медиана суммарного времени данного вида операций за измеряемый повтор, мс. "
                 "Сумма отдельных медиан может отличаться от медианы полного времени.")
    return "\n".join(lines)
