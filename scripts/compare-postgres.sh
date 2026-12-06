#!/usr/bin/env bash
# Compare only against the disposable PostgreSQL container from this repository.
set -euo pipefail
export LC_ALL=C
if [[ $# -ne 2 ]]; then
    echo "usage: $0 <Java boot JAR> <new output directory>" >&2
    exit 64
fi
java_jar="$1"
work="$2"
bin="${RUST_BATCH_BIN:-target/release/bigdata-rust}"
count="${COMPARE_ROWS:-500000}"
repeats="${COMPARE_REPEATS:-3}"
port="${BATCH_PG_PORT:-15491}"
: "${BATCH_DB_PASSWORD:?Load the disposable database credentials first}"
test -f "$java_jar" && test -x "$bin"
[[ "$count" =~ ^[1-9][0-9]*$ && "$repeats" =~ ^[1-9][0-9]*$ ]]
mkdir "$work"
tag="$(python3 -c 'import uuid; print(uuid.uuid4().hex[:10])')"

sql() {
    docker compose exec -T postgres psql -XqAt -v ON_ERROR_STOP=1 -U batch -d bigdata "$@"
}

timed() {
    case "$(uname -s)" in
        Darwin) /usr/bin/time -l "$@" ;;
        Linux) /usr/bin/time -v "$@" ;;
        *) echo "Comparison requires macOS time -l or GNU time -v" >&2; return 1 ;;
    esac
}

run() {
    local engine="$1" attempt="$2" schema
    schema="bench_${tag}_${engine}_${attempt}"
    sql -c "CREATE SCHEMA $schema"
    { printf 'SET search_path TO %s;\n' "$schema"; cat db/schema.sql; } | sql
    if [[ "$engine" == java ]]; then
        export BATCH_DB_URL="jdbc:postgresql://127.0.0.1:$port/bigdata?currentSchema=$schema&sslmode=disable"
        export BATCH_DB_USER=batch BATCH_DB_LOCK_TIMEOUT_MS=5000
        timed java -Xmx64m -jar "$java_jar" process ndjson "$work/input.ndjson" \
            "$work/$engine-$attempt.errors.ndjson" --chunk=5000 --parallelism=4 \
            --max-line-bytes=1024 --partitions=8 --retry-attempts=3
    else
        export BIGDATA_PG_DSN="host=127.0.0.1 port=$port dbname=bigdata user=batch password='$BATCH_DB_PASSWORD' sslmode=disable options='-c search_path=$schema'"
        export BIGDATA_PG_LOCK_TIMEOUT_MS=5000
        timed "$bin" load-postgres --format ndjson --input-schema java --input "$work/input.ndjson" \
            --errors "$work/$engine-$attempt.errors.ndjson" --batch-size=5000 --threads=4 \
            --queue-capacity=0 --max-record-bytes=1024 --partitions=8 --retry-attempts=3
    fi
}

java -Xmx64m -jar "$java_jar" generate ndjson "$work/input.ndjson" "$count"
for ((attempt = 1; attempt <= repeats; attempt++)); do
    if ((attempt % 2)); then order=(java rust); else order=(rust java); fi
    for engine in "${order[@]}"; do
        run "$engine" "$attempt" >"$work/$engine-$attempt.json" 2>"$work/$engine-$attempt.time"
    done
    a="bench_${tag}_java_${attempt}"
    b="bench_${tag}_rust_${attempt}"
    sql -c "SELECT (SELECT count(*) FROM $a.events), (SELECT count(*) FROM $b.events),
        (SELECT count(*) FROM (
            (SELECT * FROM $a.events EXCEPT ALL SELECT * FROM $b.events)
            UNION ALL
            (SELECT * FROM $b.events EXCEPT ALL SELECT * FROM $a.events)
        ) AS differences)" >"$work/parity-$attempt.txt"
    test "$(cat "$work/parity-$attempt.txt")" = "$count|$count|0"
done

python3 - "$work" "$count" "$repeats" "$tag" <<'PY'
import json, pathlib, re, statistics, sys

path, count, repeats, tag = pathlib.Path(sys.argv[1]), int(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
summary = {}
for engine in ('java', 'rust'):
    samples = []
    for attempt in range(1, repeats + 1):
        stem = path / f'{engine}-{attempt}'
        report = json.loads(stem.with_suffix('.json').read_text())
        counts = report if engine == 'java' else report['counts']
        assert (counts['total'], counts['succeeded'], counts['duplicates'], counts['rejected']) == (count, count, 0, 0)
        timing = stem.with_suffix('.time').read_text()
        mac = re.search(r'(\d+)\s+maximum resident set size', timing)
        linux = re.search(r'Maximum resident set size \(kbytes\):\s+(\d+)', timing)
        rss = int(mac[1]) if mac else int(linux[1]) * 1024
        real = re.search(r'([0-9.]+)\s+real', timing)
        if real:
            wall = float(real[1])
        else:
            elapsed = re.search(r'Elapsed .*\):\s+([0-9:.]+)', timing)
            wall = sum(float(unit) * 60 ** index for index, unit in enumerate(reversed(elapsed[1].split(':'))))
        samples.append({
            'wall_seconds': wall,
            'wall_rows_per_second': count / wall,
            'seconds': report['elapsedSeconds'] if engine == 'java' else report['elapsed_seconds'],
            'rows_per_second': report['tps'] if engine == 'java' else report['rows_per_second'],
            'peak_rss_bytes': rss,
        })
    summary[engine] = {
        f'median_{field}': statistics.median(sample[field] for sample in samples)
        for field in samples[0]
    } | {'samples': samples}
print(json.dumps({'rows': count, 'runs': repeats, 'schema_prefix': f'bench_{tag}_', 'engines': summary}, indent=2))
PY
