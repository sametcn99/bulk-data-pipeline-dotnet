#!/usr/bin/env bash
# A fresh database without a published port. Only the reversible batch views
# are removed. Fixture rows must survive the round trip.
set -euo pipefail
cd "$(dirname "$0")/.."
umask 077
dir=$(mktemp -d)
cleanup() {
    if [[ -n ${db:-} ]]; then docker rm -fv "$db" >/dev/null; fi
    rm -rf "$dir"
}
db=
trap cleanup EXIT
trap 'exit 1' TERM INT
export DOTNET_PROCESSOR_COUNT=1
project=src/BulkDataPipeline.Infrastructure
dotnet ef migrations script 0 CustomerConflictView --no-build -p "$project" -o "$dir/create.sql"
dotnet ef migrations script CustomerConflictView CustomerBatchView --no-build -p "$project" -o "$dir/revert.sql"
dotnet ef migrations script CustomerBatchView CustomerConflictView --no-build -p "$project" -o "$dir/reapply.sql"
POSTGRES_PASSWORD=$(openssl rand -hex 32)
export POSTGRES_PASSWORD
db=$(docker run --rm -d --network none --memory 512m --cpus 1 -e POSTGRES_PASSWORD postgres:18.7-bookworm)
unset POSTGRES_PASSWORD
for _ in {1..80}; do
    docker exec "$db" pg_isready -h 127.0.0.1 -U postgres -q && break
    sleep .25
done
sql() { docker exec -i "$db" psql -XAtq -U postgres -v ON_ERROR_STOP=1 "$@"; }
sql < "$dir/create.sql"
sql <<'SQL'
INSERT INTO imports (id, storage_key, file_name, file_size_bytes, status, started_at, finished_at,
                     active_attempt,last_record_number, total_records, processed_records, successful_records,
                     duplicate_records, invalid_records, version)
VALUES ('10000000-0000-0000-0000-000000000001','10000000-0000-0000-0000-000000000001.csv',
        'probe.csv', 250, 'partially_completed', now(), now(), 1, 3, 2, 2, 1, 0, 1, 0);
INSERT INTO public.customer_conflict_batches VALUES ('10000000-0000-0000-0000-000000000001',
        ARRAY['c1'],ARRAY['A'],ARRAY['B'],ARRAY['61000123458'],ARRAY['a@example.test'],
        ARRAY['+12345678'],ARRAY[DATE '1980-01-01'],ARRAY[DATE '2025-01-01']);
INSERT INTO public.import_error_batches VALUES ('10000000-0000-0000-0000-000000000001',
        ARRAY[3],ARRAY[3],ARRAY['invalid'],ARRAY['CSV_COLUMN_COUNT'],ARRAY['[]']);
SQL
check_objects() {
    local present
    present=$(sql <<'SQL'
SELECT to_regclass('public.customer_conflict_batches') IS NOT NULL,
       to_regclass('public.import_error_batches') IS NOT NULL,
       to_regprocedure('public.write_customer_conflict_batch()') IS NOT NULL,
       to_regprocedure('public.write_import_error_batch()') IS NOT NULL,
       to_regclass('public.customer_batches') IS NOT NULL,
       to_regprocedure('public.write_customer_batch()') IS NOT NULL,
       (SELECT count(*) FROM customers WHERE national_id='61000123458' AND id>0),
       (SELECT count(*) FROM import_errors WHERE record_number=3 AND reason_codes=ARRAY['CSV_COLUMN_COUNT']),
       (SELECT count(*) FROM imports WHERE processed_records=2);
SQL
)
    [[ "$present" == "$1|$1|$1|$1|t|t|1|1|1" ]] || { echo "Unexpected object or row counts $present"; exit 1; }
}
check_objects t
sql < "$dir/revert.sql"
check_objects f
sql < "$dir/reapply.sql"
check_objects t
echo "PASS batch migrations apply, revert and reapply while retaining customer and error rows"
