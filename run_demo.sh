#!/bin/sh
set -eu

project=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
if [ -z "${PGBIN:-}" ]; then
    if command -v initdb >/dev/null && command -v pg_ctl >/dev/null && command -v psql >/dev/null; then
        PGBIN=$(dirname "$(command -v initdb)")
    elif [ -x /Applications/Postgres.app/Contents/Versions/latest/bin/initdb ]; then
        PGBIN=/Applications/Postgres.app/Contents/Versions/latest/bin
    else
        echo 'Укажи PGBIN — путь к каталогу с initdb, pg_ctl и psql.' >&2
        exit 1
    fi
fi

lab=$(mktemp -d /tmp/index-lab.XXXXXX)
cleanup() {
    if [ -f "$lab/data/postmaster.pid" ]; then
        if ! "$PGBIN/pg_ctl" -D "$lab/data" -m fast -w stop >/dev/null; then
            echo "Не удалось остановить тестовый сервер. Его каталог: $lab" >&2
            return 1
        fi
    fi
    rm -rf -- "$lab"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

"$PGBIN/initdb" -D "$lab/data" -U index_lab -A trust --no-locale -E UTF8 > "$lab/init.log" 2>&1 || {
    cat "$lab/init.log" >&2
    exit 1
}
"$PGBIN/pg_ctl" -D "$lab/data" -l "$lab/server.log" \
    -o "-c listen_addresses='' -k $lab -p 55439" -w start >/dev/null || {
    cat "$lab/server.log" >&2
    exit 1
}

entry=advisor.py
if [ "${1:-}" = "--project" ]; then
    entry=project_benchmark.py
fi
PYTHONDONTWRITEBYTECODE=1 python3 "$project/$entry" "$@" \
    --psql "$PGBIN/psql" --host "$lab" --port 55439
