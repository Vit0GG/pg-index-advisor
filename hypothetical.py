"""Предварительный отбор наборов по оценкам планировщика PostgreSQL."""

from collections import Counter

from advisor import json_stream


def shortlist(psql, operations, groups, definitions, function_schema, finalists):
    frequencies = Counter(sql for label, sql in operations if label.startswith("select_"))
    if not frequencies:
        # По планам чтения ранжировать такой сценарий невозможно.
        return list(groups), {}

    # Подключение psql создаётся один раз на набор. Виртуальные индексы
    # доступны всем EXPLAIN этого набора и исчезают при закрытии соединения.
    costs = {}
    for group in groups:
        commands = ["-c", "SET statement_timeout = '90s'", "-c", "SET hypopg.enabled = on"]
        for name in group:
            ddl = ("CREATE INDEX " + definitions[name]).replace("'", "''")
            commands += ["-c", f"SELECT row_to_json(h) FROM {function_schema}.hypopg_create_index('{ddl}') h"]
        for sql in frequencies:
            commands += ["-c", "EXPLAIN (FORMAT JSON) " + sql]
        result = list(json_stream(psql("bench_seed", *commands)))
        if len(result) != len(group) + len(frequencies) or not all(
            isinstance(index, dict) and index.get("indexrelid") for index in result[:len(group)]
        ):
            raise ValueError(f"HypoPG вернул неполные данные для набора {group!r}.")
        costs[group] = tuple(plan[0]["Plan"]["Total Cost"] for plan in result[len(group):])

    weights = tuple(frequencies.values())
    totals = {group: sum(cost * calls for cost, calls in zip(vector, weights))
              for group, vector in costs.items()}
    priority = sorted(groups[1:], key=lambda group: (totals[group], len(group), group))
    # При совпадении оценок убираем избыточные сочетания. Одиночные индексы
    # остаются доступными для проверки, даже если планировщик недооценил их.
    ranked = [group for group in priority if not any(
        other and costs[group] == costs[other] and set(other) < set(group) for other in groups
    )]
    chosen = ranked[:1]
    if len(ranked) > 1 and finalists > 1:
        first = chosen[0]
        # Второй слот может достаться набору, который помогает отдельному
        # запросу сильнее лидера, даже если этот запрос редко выполняется.
        def extra_gain(group):
            return max((lead - candidate) / max(base, 1)
                       for lead, candidate, base in zip(costs[first], costs[group], costs[()]))

        individual = max(ranked[1:], key=extra_gain)
        if extra_gain(individual) > 0:
            chosen.append(individual)
    chosen.extend(group for group in ranked if group not in chosen)
    kept = {(), *chosen[:finalists]}
    return [group for group in groups if group in kept], totals
