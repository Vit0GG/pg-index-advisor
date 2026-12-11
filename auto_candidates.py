"""Кандидаты для простых условий и сортировок из планов PostgreSQL."""

from collections import defaultdict
import json
import re
from time import perf_counter


CATALOG_SQL = """
SELECT json_build_object(
    'schema', ns.nspname, 'table', tbl.relname, 'column', col.attname,
    'pages', tbl.relpages, 'correlation', stats.correlation,
    'brin_type', col.atttypid IN ('smallint'::regtype, 'integer'::regtype,
        'bigint'::regtype, 'date'::regtype, 'timestamp'::regtype, 'timestamptz'::regtype,
        'numeric'::regtype, 'real'::regtype, 'double precision'::regtype)
)
FROM pg_class tbl
JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
JOIN pg_attribute col ON col.attrelid = tbl.oid AND col.attnum > 0 AND NOT col.attisdropped
LEFT JOIN pg_stats stats ON stats.schemaname = ns.nspname AND stats.tablename = tbl.relname
    AND stats.attname = col.attname AND NOT stats.inherited
WHERE tbl.relkind = 'r' AND ns.nspname !~ '^pg_' AND ns.nspname <> 'information_schema'
    AND (col.atttypid = 'varchar'::regtype OR EXISTS (
        SELECT 1 FROM pg_opclass op
        JOIN pg_am am ON am.oid = op.opcmethod
        WHERE op.opcdefault AND op.opcintype = col.atttypid AND am.amname = 'btree'
    ))
"""

INDEXES_SQL = """
SELECT json_build_object(
    'schema', ns.nspname, 'table', tbl.relname, 'method', am.amname,
    'columns', ARRAY(
        SELECT col.attname FROM unnest(i.indkey) WITH ORDINALITY AS key(attnum, pos)
        JOIN pg_attribute col ON col.attrelid = tbl.oid AND col.attnum = key.attnum
        WHERE key.pos <= i.indnkeyatts ORDER BY key.pos
    )
)
FROM pg_index i
JOIN pg_class tbl ON tbl.oid = i.indrelid
JOIN pg_namespace ns ON ns.oid = tbl.relnamespace
JOIN pg_class idx ON idx.oid = i.indexrelid
JOIN pg_am am ON am.oid = idx.relam
WHERE i.indisvalid AND i.indisready AND i.indpred IS NULL AND i.indexprs IS NULL
    AND ns.nspname !~ '^pg_' AND am.amname IN ('btree', 'brin')
"""

NAME = r'(?:"(?:[^"]|"")+"|[\w$]+)'
REFERENCE = rf"({NAME})\.({NAME})"
COMPARISON = re.compile(rf"(?<![\w$.:]){REFERENCE}\s*(<=|>=|<>|!=|=|<|>)(?!=|>)")
SORT_KEY = re.compile(rf"{REFERENCE}(?: (?:ASC|DESC))?(?: NULLS (?:FIRST|LAST))?")
STRING_LITERAL = re.compile(r"'(?:[^']|'')*'")


def unquote(name):
    return name[1:-1].replace('""', '"') if name.startswith('"') else name


def plan_nodes(root):
    yield root
    for node in root.get("Plans", []):
        yield from plan_nodes(node)


def discover(root, catalog):
    nodes = list(plan_nodes(root))
    aliases = defaultdict(set)
    for node in nodes:
        if all(key in node for key in ("Alias", "Schema", "Relation Name")):
            aliases[node["Alias"]].add((node["Schema"], node["Relation Name"]))

    def resolve(alias, column):
        relations = aliases[unquote(alias)]
        if len(relations) == 1:
            key = (*next(iter(relations)), unquote(column))
            if key in catalog:
                return key
        return None

    filters = defaultdict(set)
    sorts = set()
    for node in nodes:
        for field in ("Filter", "Index Cond", "Recheck Cond", "Join Filter", "Hash Cond", "Merge Cond"):
            expression = STRING_LITERAL.sub("''", node.get(field, ""))
            for alias, column, operator in COMPARISON.findall(expression):
                key = resolve(alias, column)
                if key and operator not in {"<>", "!="}:
                    filters[key].add(operator)
        for expression in node.get("Sort Key", []):
            match = SORT_KEY.fullmatch(expression)
            if match:
                key = resolve(*match.groups())
                if key:
                    sorts.add(key)
    return filters, sorts


def propose(psql, profiles, max_candidates=4, *, timings=None, estimate_order=False):
    def records(sql):
        return [json.loads(line) for line in psql("bench_seed", "-c", sql).splitlines() if line]

    started = perf_counter()
    catalog = {(c["schema"], c["table"], c["column"]): c for c in records(CATALOG_SQL)}
    existing = records(INDEXES_SQL)
    shared_seconds = (perf_counter() - started) / len(profiles)
    plans = {}
    output = {}
    for profile, operations in profiles.items():
        started = perf_counter()
        scores = defaultdict(int)
        evidence = defaultdict(set)
        for label, sql in operations:
            if not label.startswith("select_"):
                continue
            if sql not in plans:
                result = psql("bench_seed", "-c", "EXPLAIN (VERBOSE, FORMAT JSON) " + sql)
                plans[sql] = discover(json.loads(result)[0]["Plan"], catalog)
            filters, sorts = plans[sql]
            for field in sorted(filters.keys() | sorts):
                schema, table, column = field
                options = [(schema, table, "btree", (column,))]
                if filters.get(field, set()) & {"<", ">", "<=", ">="}:
                    info = catalog[field]
                    if info["brin_type"] and info["pages"] >= 1024 and abs(info["correlation"] or 0) >= 0.8:
                        options.append((schema, table, "brin", (column,)))
                if "=" in filters.get(field, set()):
                    trailing = (set(filters) if estimate_order else
                                {f for f, ops in filters.items() if ops - {"="}}) | sorts
                    options.extend((schema, table, "btree", (column, other[2]))
                                   for other in sorted(trailing) if other[:2] == field[:2] and other != field)
                for key in options:
                    scores[key] += 1
                    evidence[key].add(label)

        candidates = []
        for schema, table, method, columns in sorted(scores, key=lambda key: (-scores[key], key)):
            if any(
                idx["schema"] == schema and idx["table"] == table and idx["method"] == method
                and tuple(idx["columns"][:len(columns)]) == columns
                for idx in existing
            ):
                continue
            key = (schema, table, method, columns)
            candidates.append({
                "schema": schema, "table": table, "method": method, "columns": list(columns),
                "queries": sorted(evidence[key]), "occurrences": scores[key],
            })
            if len(candidates) == max_candidates:
                break
        output[profile] = candidates
        if timings is not None:
            timings[profile] = shared_seconds + perf_counter() - started
    return output
