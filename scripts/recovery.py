"""Exercise real worker process loss. Run only via scripts/smoke.sh recovery."""
import os
import signal
import subprocess
import time
from pathlib import Path

from test_client import call

container = os.environ['TEST_DB_CONTAINER']
label = subprocess.check_output(['docker', 'inspect', '-f', '{{index .Config.Labels "bdp.test"}}', container])
if not container.startswith('bdp-test-') or label.strip() != b'disposable':
    raise RuntimeError('Disposable database required')
lease = 60 if os.getenv('RECOVERY_REAL_LOCK') == '1' else 5
workers = []
signal.signal(signal.SIGTERM, lambda *_: exit(143))


def sql(statement):
    return subprocess.check_output(["psql",
                                    '-XAtq', '-v', 'ON_ERROR_STOP=1', '-c', statement], text=True).strip()


def start():
    child = subprocess.Popen(['dotnet', 'src/BulkDataPipeline.Worker/bin/Debug/net10.0/BulkDataPipeline.Worker.dll'],
                             env=dict(os.environ, IMPORT_LEASE_SECONDS=str(lease), DOTNET_GCConserveMemory="9"))
    workers.append(child)
    return child


def wait(check, timeout=20):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(.15)
    raise TimeoutError(sql('select status, active_attempt, processed_records, failure_code from imports'))


def upload(seed):
    def row(n):
        return f'{n},Alex,Sample,{seed+n},a@example.test,+12025550123,1990-01-01,2025-01-01'
    header = 'Customer ID,First Name,Last Name,National ID,Email,Phone,Birth Date,Created Date'
    data = '\r\n'.join([header, 'bad', *[row(i) for i in range(999)], row(0), row(999)])
    body = b'--fixture\r\nContent-Disposition: form-data; name="file"; filename="recover.csv"\r\n\r\n'
    status, result, _ = call('/api/imports', body + data.encode() + b'\r\n--fixture--\r\n')
    assert status == 202, result
    return result['id']


def exercise():
    # Hold each second batch inside its transaction long enough to interrupt deterministically.
    sql("""CREATE FUNCTION pause_tail() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN
      IF OLD.processed_records=1000 AND NEW.processed_records>1000 AND NEW.active_attempt=1 THEN
        PERFORM pg_sleep(2);
      END IF;
      RETURN NEW;
    END $$;
    CREATE TRIGGER tail BEFORE UPDATE ON imports FOR EACH ROW EXECUTE FUNCTION pause_tail()""")
    if os.getenv("RECOVERY_CASE") == "failure":
        failure_paths()
        return
    if os.getenv("RECOVERY_CASE") == "stale":
        stale_owner()
        return
    first = start()
    ids = [upload(81000000000), upload(82000000000), upload(83000000000)]
    wait(lambda: sql("select count(*) from pg_stat_activity where wait_event='PgSleep'") == '2')
    first.kill()
    assert first.wait(timeout=5) == -signal.SIGKILL
    assert sql("select count(*) from worker_slots where import_id is not null") == '2'
    assert sql("select count(*) from imports where status='pending'") == '1'
    assert sql("select count(*) from customers") == '1998'
    before = call('/api/imports/'+ids[0])[1]
    assert before['processedRecords'] == 1000 and before['invalidRecords'] == 1
    path = Path(os.environ['UPLOAD_DIR']) / (ids[1]+'.csv')
    other = path.with_suffix('.replacement')
    other.write_bytes(path.read_bytes())
    os.utime(other, ns=(path.stat().st_atime_ns, path.stat().st_mtime_ns))
    other.replace(path)
    if lease == 60:
        # Simulate an outage without polling PostgreSQL for a minute.
        time.sleep(lease-4)
    start()
    wait(lambda: sql("select count(*) from imports where finished_at is not null") == '3', lease+20)
    result = call('/api/imports/'+ids[0])[1]
    assert result['startedAt'] == before['startedAt']
    assert [result[k] for k in ('processedRecords','successfulRecords','invalidRecords','duplicateRecords')] == [1002,1000,1,1], result
    assert sql(f"select active_attempt,last_record_number from imports where id='{ids[0]}'") == '2|1003'
    assert sql(f"select record_number from import_errors where import_id='{ids[0]}' order by 1") == '2\n1002'
    changed = call('/api/imports/'+ids[1])[1]
    assert changed['failureCode']=='IMPORT_FILE_CHANGED' and changed['processedRecords']==1000, changed
    assert sql('select count(*) from customers')=='2999'
    print('PASS SIGKILL, two slots, resume, saved errors and replacement detection', flush=True)
    return


def failure_paths():
    malformed = upload(85000000000)
    missing = upload(86000000000)
    failing = upload(87000000000)
    sql(f"""update imports set resume_state='{{"Order":null}}' where id='{malformed}';
        CREATE FUNCTION reject_batch() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
          IF NEW.id='{failing}' AND NEW.processed_records>0 THEN
             RAISE EXCEPTION 'simulated checkpoint failure';
          END IF;
          RETURN NEW;
        END $$;
        CREATE TRIGGER reject_batch BEFORE UPDATE ON imports FOR EACH ROW EXECUTE FUNCTION reject_batch()""")
    (Path(os.environ['UPLOAD_DIR']) / (missing+'.csv')).unlink()
    start()
    wait(lambda: sql("select count(*) from imports where finished_at is not null") == '3')
    for key, code, attempts in [(malformed,'IMPORT_FILE_CHANGED',1),
                                (missing,'IMPORT_FILE_MISSING',1),
                                (failing,'IMPORT_QUEUE_FAILED',3)]:
        result = call('/api/imports/'+key)[1]
        assert result['failureCode']==code and result['processedRecords']==0, result
        assert sql(f"select active_attempt from imports where id='{key}'")==str(attempts)
    for table in ['customers','import_errors']:
        assert sql('select count(*) from '+table)=='0'
    assert sql('select count(*) from worker_slots where token is not null')=='0'
    print('PASS corrupt state, missing file, rollback and three-attempt exhaustion')


def stale_owner():
    stale = start()
    fourth = upload(84000000000)
    wait(lambda: sql("select count(*) from pg_stat_activity where wait_event='PgSleep'") == '1')
    stale.send_signal(signal.SIGSTOP)
    start()
    time.sleep(lease+1)
    stale.send_signal(signal.SIGCONT)
    wait(lambda: call('/api/imports/'+fourth)[1]['finishedAt'])
    assert sql(f"select active_attempt,successful_records,duplicate_records from imports where id='{fourth}'")=='2|1000|1'
    assert sql('select count(*) from worker_slots where token is not null') == '0'
    print('PASS expired owner cannot commit a stale batch')


try:
    exercise()
finally:
    for child in workers:
        if child.poll() is None:
            child.kill()
            child.wait()
