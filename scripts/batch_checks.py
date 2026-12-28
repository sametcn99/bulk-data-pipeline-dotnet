"""Black-box checks on the private PostgreSQL stack owned by smoke.sh."""

import csv
import io
import json
import os
import subprocess
import time
from concurrent.futures import ThreadPoolExecutor
from uuid import UUID

from test_client import call

container = os.environ["TEST_DB_CONTAINER"]
if (
    not container.startswith("bdp-test-")
    or subprocess.check_output(
        ["docker", "inspect", "-f", '{{index .Config.Labels "bdp.test"}}', container]
    ).strip()
    != b"disposable"
):
    raise RuntimeError("A disposable test database is required")


def sql(query):
    return subprocess.check_output(
        [
            "docker",
            "exec",
            "-i",
            container,
            "psql",
            "-XAtq",
            "-U",
            "postgres",
            "-v",
            "ON_ERROR_STOP=1",
        ],
        text=True,
        input=query,
    ).strip()


def upload(records):
    stream = io.StringIO(newline="")
    out = csv.writer(stream, lineterminator="\r\n")
    out.writerow(
        [
            "Customer ID",
            "First Name",
            "Last Name",
            "National ID",
            "Email",
            "Phone",
            "Birth Date",
            "Created Date",
        ]
    )
    out.writerows(records)
    body = (
        b'--fixture\r\nContent-Disposition: form-data; name="file"; filename="batch.csv"\r\n\r\n'
        + stream.getvalue().encode()
        + b"\r\n--fixture--\r\n"
    )
    status, response, _ = call("/api/imports", body)
    assert status == 202, response
    key = str(UUID(response["id"]))
    for _ in range(300):
        _, result, _ = call("/api/imports/" + key)
        if result["finishedAt"]:
            return key, result
        time.sleep(0.1)
    raise TimeoutError(key)


def row(customer, key, name, email="a@example.test"):
    return [
        customer,
        name,
        "Person",
        key,
        email,
        "+12025550123",
        "0001-01-01",
        "9999-12-31",
    ]


def race_after_lookup(existing):
    # A competing transaction commits while a candidate is already inside
    # PostgreSQL, after any application lookup. A view probe records actual
    # conflict handling independent of worker logging or exception names.
    sql("""
        CREATE TABLE public.batch_route_probe(id uuid);
        CREATE FUNCTION public.mark_batch_route() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO public.batch_route_probe VALUES (NEW.import_id);
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER aa_record_route INSTEAD OF INSERT ON public.customer_conflict_batches
            FOR EACH ROW EXECUTE FUNCTION public.mark_batch_route();
        CREATE FUNCTION public.pause_contender() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.customer_id='race-probe' THEN PERFORM pg_sleep(1.5); END IF;
            RETURN NEW;
        END;
        $$;
        CREATE TRIGGER pause_contender BEFORE INSERT ON public.customers
            FOR EACH ROW EXECUTE FUNCTION public.pause_contender();
    """)
    contested = "61000123460"
    try:
        with ThreadPoolExecutor(max_workers=1) as client:
            run = client.submit(
                upload,
                [
                    row("earlier", existing, "Earlier"),
                    row("race-probe", contested, "Contender"),
                    row("winner", "61000123461", "Winner"),
                    row("repeat", contested, "Later"),
                    row("invalid", contested, "Invalid", ""),
                ],
            )
            deadline = time.monotonic() + 15
            while (
                sql(
                    "SELECT count(*) FROM pg_stat_activity WHERE wait_event='PgSleep' AND datname=current_database()"
                )
                != "1"
            ):
                if run.done() or time.monotonic() > deadline:
                    raise AssertionError("Worker did not reach the race barrier")
                time.sleep(0.04)
            sql(f"""
                WITH src AS (SELECT gen_random_uuid() AS id),
                job AS (
                    INSERT INTO imports(id,storage_key,file_name,file_size_bytes,status,started_at,finished_at,
                        active_attempt,last_record_number,total_records,processed_records,successful_records,
                        duplicate_records,invalid_records,version)
                    SELECT id,id::text||'.csv','competing.csv',100,'completed',now(),now(),1,2,1,1,1,0,0,0
                    FROM src RETURNING id)
                INSERT INTO customers(import_id,customer_id,first_name,last_name,national_id,email,phone,birth_date,created_date)
                SELECT id,'competing','Other','Writer','{contested}','c@example.test','+12345678',
                    DATE '1990-01-01',DATE '2025-01-01' FROM job;
            """)
            key, result = run.result(timeout=30)
        assert (
            result["successfulRecords"],
            result["duplicateRecords"],
            result["invalidRecords"],
        ) == (1, 3, 1), result
        assert (
            sql(f"SELECT count(*) FROM public.batch_route_probe WHERE id='{key}'")
            == "1"
        )
        assert (
            sql(
                f"SELECT active_attempt,processed_records FROM imports WHERE id='{key}'"
            )
            == "1|5"
        )
        assert (
            sql(f"SELECT customer_id FROM customers WHERE national_id='{contested}'")
            == "competing"
        )
        assert sql(
            f"SELECT record_number,category FROM import_errors WHERE import_id='{key}' ORDER BY 1"
        ) == ("2|duplicate\n3|duplicate\n5|duplicate\n6|invalid")
        print(
            "PASS concurrent key committed after lookup, atomic fallback and exact rejection positions"
        )
    finally:
        sql("""
            DROP TRIGGER pause_contender ON public.customers;
            DROP TRIGGER aa_record_route ON public.customer_conflict_batches;
            DROP FUNCTION public.pause_contender();
            DROP FUNCTION public.mark_batch_route();
            DROP TABLE public.batch_route_probe;
        """)


def verify():
    raw = '  Zoë, "北"\r\nSecond  '
    first = "61000123456"
    second = "61000123457"
    items = [
        row("invalid", first, raw, "invalid"),
        row("winner", first, " Valid "),
        row("twice", " " + first + " ", raw),
        ["a\0b", "x,y"],
        row("multi", "0", "Bad\0name", ""),
        row("next", second, "Other"),
    ]
    key, out = upload(items)
    assert (
        out["successfulRecords"],
        out["invalidRecords"],
        out["duplicateRecords"],
    ) == (2, 3, 1), out
    assert (
        sql(
            f"SELECT customer_id, first_name, birth_date, created_date FROM customers WHERE import_id='{key}' ORDER BY national_id"
        )
        == "winner|Valid|0001-01-01|9999-12-31\nnext|Other|0001-01-01|9999-12-31"
    )
    errors = json.loads(
        sql(f"""SELECT json_agg(json_build_array(record_number,line_number,category,reason_codes,rejected_record)
        ORDER BY record_number) FROM import_errors WHERE import_id='{key}'""")
    )
    assert [e[:3] for e in errors] == [
        [2, 2, "invalid"],
        [4, 5, "duplicate"],
        [5, 7, "invalid"],
        [6, 8, "invalid"],
    ], errors
    assert errors[0][4]["firstName"] == errors[1][4]["firstName"] == raw
    assert errors[1][4]["nationalId"] == " " + first + " "
    assert errors[2][4] == ["a�b", "x,y"]
    assert errors[3][3] == [
        "FIRST_NAME_INVALID_CHARACTER",
        "NATIONAL_ID_INVALID_FORMAT",
        "EMAIL_REQUIRED",
    ]
    assert errors[3][4]["firstName"] == "Bad�name"
    replay, summary = upload([items[1], items[2], items[-1]])
    assert (
        summary["duplicateRecords"] == 3
        and summary["failureCode"] == "CSV_NO_SUCCESSFUL_RECORDS"
    ), summary
    assert (
        sql(f"select active_attempt,processed_records from imports where id='{replay}'")
        == "1|3"
    )
    sql(f"""
        DO $$
        BEGIN
            IF EXISTS(SELECT FROM public.import_error_batches)
                OR EXISTS(SELECT FROM public.customer_conflict_batches) THEN
                RAISE EXCEPTION 'Unexpected stored batch';
            END IF;
            BEGIN
                INSERT INTO public.import_error_batches(import_id, record_numbers, line_numbers)
                VALUES ('{key}',ARRAY[10,11],ARRAY[11]);
                RAISE EXCEPTION 'Accepted malformed dimensions';
            EXCEPTION WHEN raise_exception THEN
                IF SQLERRM <> 'Invalid import error batch dimensions' THEN RAISE; END IF;
            END;
            BEGIN
                INSERT INTO public.import_error_batches
                VALUES ('{key}', ARRAY[17,18], ARRAY[21,22], ARRAY['invalid','invalid'],
                        ARRAY['CSV_COLUMN_COUNT','CSV_COLUMN_COUNT'],ARRAY['[]','not-json']);
                RAISE EXCEPTION 'Accepted invalid JSON';
            EXCEPTION WHEN invalid_text_representation THEN NULL;
            END;
            IF EXISTS(SELECT FROM import_errors WHERE import_id='{key}' AND record_number=17) THEN
                RAISE EXCEPTION 'Partial error batch committed';
            END IF;
            BEGIN
                INSERT INTO public.customer_conflict_batches(import_id,customer_ids,national_ids)
                VALUES ('{key}',ARRAY['a','b'],ARRAY['{first}']);
                RAISE EXCEPTION 'Accepted malformed customer batch';
            EXCEPTION WHEN raise_exception THEN
                IF SQLERRM <> 'Invalid customer batch dimensions' THEN RAISE; END IF;
            END;
        END;
        $$;
    """)

    # A BEFORE trigger can suppress inserts without raising an exception.
    # Returning mode must never misreport such a row as a uniqueness conflict.
    sql(f"""
        BEGIN;
        CREATE FUNCTION public.skip_batch_probe() RETURNS trigger
            LANGUAGE plpgsql AS $$ BEGIN RETURN NULL; END; $$;
        CREATE TRIGGER skip_customer BEFORE INSERT ON public.customers
            FOR EACH ROW EXECUTE FUNCTION public.skip_batch_probe();
        CREATE TRIGGER skip_error BEFORE INSERT ON public.import_errors
            FOR EACH ROW EXECUTE FUNCTION public.skip_batch_probe();
        DO $$
        BEGIN
            BEGIN
                INSERT INTO public.customer_conflict_batches VALUES
                    ('{key}',ARRAY['t'],ARRAY['A'],ARRAY['B'],ARRAY['61000123458'],
                     ARRAY['a@example.test'],ARRAY['+12345678'],ARRAY[DATE '1980-01-01'],ARRAY[DATE '2025-01-01']);
                RAISE EXCEPTION 'A missing insert was treated as a conflict';
            EXCEPTION WHEN raise_exception THEN
                IF SQLERRM <> 'Unreconciled customer batch' THEN RAISE; END IF;
            END;
            BEGIN
                INSERT INTO public.customer_batches VALUES
                    ('{key}',ARRAY['t'],ARRAY['A'],ARRAY['B'],ARRAY['61000123458'],
                     ARRAY['a@example.test'],ARRAY['+12345678'],ARRAY[DATE '1980-01-01'],ARRAY[DATE '2025-01-01']);
                RAISE EXCEPTION 'A missing customer insert was accepted';
            EXCEPTION WHEN raise_exception THEN
                IF SQLERRM <> 'Incomplete customer batch' THEN RAISE; END IF;
            END;
            BEGIN
                INSERT INTO public.import_error_batches VALUES
                    ('{key}', ARRAY[17], ARRAY[21], ARRAY['invalid'],ARRAY['CSV_COLUMN_COUNT'],ARRAY['[]']);
                RAISE EXCEPTION 'A missing error insert was accepted';
            EXCEPTION WHEN raise_exception THEN
                IF SQLERRM <> 'Incomplete import error batch' THEN RAISE; END IF;
            END;
        END;
        $$;
        ROLLBACK;
    """)
    print("PASS suppressed customer and error inserts fail without false duplicates")

    # Exercise the invoker-rights triggers as a restricted role. Both the role
    # and the test rows are scoped to this transaction on the disposable stack.
    returned = sql(f"""
        BEGIN;
        CREATE ROLE batch_smoke_writer NOLOGIN;
        GRANT USAGE ON SCHEMA public TO batch_smoke_writer;
        GRANT INSERT ON public.customers, public.import_errors, public.customer_batches,
            public.import_error_batches, public.customer_conflict_batches TO batch_smoke_writer;
        GRANT SELECT(national_id) ON public.customers TO batch_smoke_writer;
        GRANT SELECT(conflicting_ids) ON public.customer_conflict_batches TO batch_smoke_writer;
        GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO batch_smoke_writer;
        SET LOCAL ROLE batch_smoke_writer;
        INSERT INTO public.customer_batches VALUES ('{key}',ARRAY['t'],ARRAY['A'],ARRAY['B'],
            ARRAY['61000123458'],ARRAY['a@example.test'],ARRAY['+12345678'],
            ARRAY[DATE '1980-01-01'],ARRAY[DATE '2025-01-01']);
        INSERT INTO public.customer_conflict_batches VALUES ('{key}',ARRAY['t','u'],ARRAY['A','C'],ARRAY['B','D'],
            ARRAY['61000123458','61000123459'],ARRAY['a@example.test','c@example.test'],ARRAY['+12345678','+12345679'],
            ARRAY[DATE '1980-01-01',DATE '1980-01-01'],ARRAY[DATE '2025-01-01',DATE '2025-01-01'])
            RETURNING conflicting_ids;
        INSERT INTO public.import_error_batches VALUES ('{key}', ARRAY[17], ARRAY[21], ARRAY['invalid'],
            ARRAY['CSV_COLUMN_COUNT'],ARRAY['[]']);
        RESET ROLE;
        SELECT count(*) FROM public.customers WHERE national_id IN ('61000123458','61000123459');
        SELECT count(*) FROM public.import_errors WHERE import_id='{key}' AND record_number=17;
        ROLLBACK;
        SELECT count(*) FROM public.customers WHERE national_id IN ('61000123458','61000123459');
    """)
    assert returned == "{61000123458}\n2\n1\n0", returned
    print(
        "PASS restricted writer grants, generated conflict keys and transactional rollback"
    )
    print(
        "PASS first valid winner, rejected payloads, NUL, multiline input, date bounds, replay and atomic view writes"
    )
    race_after_lookup(first)


if __name__ == "__main__":
    verify()
