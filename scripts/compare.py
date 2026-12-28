"""Use only against a dedicated disposable stack. Each input gets fresh tables."""
import os, subprocess, hashlib, json, time, base64, urllib.request as http, urllib.error
from pathlib import Path
root=Path(__file__).resolve().parents[1]
container=os.environ['TEST_DB_CONTAINER']
if not container.startswith('bdp-test-') or subprocess.check_output(['docker','inspect','-f','{{index .Config.Labels "bdp.test"}}',container]).strip()!=b'disposable': raise RuntimeError('Expected disposable DB')
from test_client import call, headers

if os.environ.get('RESET_SLOTS'):
    for route in ['/api/docs','/api/openapi.json','/api/imports']:
        try:
            http.urlopen(os.environ['TEST_URL']+route)
            raise AssertionError('Anonymous access to '+route)
        except urllib.error.HTTPError as ex:
            assert ex.code==401
    spec=call('/api/openapi.json')[1]
    assert spec['openapi']=='3.1.0'
    assert spec['paths']['/api/imports']['post']['operationId']=='uploadImport'
    docs=http.urlopen(http.Request(os.environ['TEST_URL']+'/api/docs',headers=headers))
    html=docs.read(); assert b'scalar.js' in html and b'api/openapi.json' in html
    assert call('/api/imports?limit=0')[0]==400
    assert call('/api/imports/not-a-uuid')[0]==400
    assert call('/api/imports', b'--fixture--\r\n')[0]==400
    print('PASS protected Scalar, OpenAPI and malformed requests')
for c in json.loads((root/'samples/expectations.json').read_text())['cases']:
    path=root/c['path']
    data=path.read_bytes()
    assert hashlib.sha256(data).hexdigest()==c['sha256']
    subprocess.run(['docker','exec',container,'psql','-U','postgres','-v','ON_ERROR_STOP=1','-qc','TRUNCATE customers, import_errors, imports CASCADE'],check=True)
    if os.environ.get('RESET_SLOTS'):
        subprocess.run(['docker','exec',container,'psql','-U','postgres','-qc','INSERT INTO worker_slots(id,version) VALUES(1,0),(2,0)'],check=True)
    body=f'--fixture\r\nContent-Disposition: form-data; name="file"; filename="{path.name}"\r\nContent-Type: text/csv\r\n\r\n'.encode()+data+b'\r\n--fixture--\r\n'
    status,result,h=call('/api/imports',body)
    assert dict(http=status,**{k:result.get(k) for k in c['upload'] if k!='http'})==c['upload'],(status,result)
    if status==202:
        url='/api/imports/'+result['id']
        assert h['Location']==url
        for _ in range(400):
            _,s,_=call(url)
            if s['status'] not in ('pending','processing'):break
            time.sleep(.1)
        assert all(s[k]==v for k,v in c['summary'].items()),(path.name,s)
        errors=[];query=''
        for _ in range(100):
            _,page,_=call(url+'/errors'+query)
            errors+=page['items']
            if page['nextCursor'] is None:break
            query='?cursor='+str(page['nextCursor'])
        assert errors==c['errors'],path.name
        code,content,_=call(url+'/errors.csv')
        assert code==200 and hashlib.sha256(content).hexdigest()==c['report']['sha256'],path.name
    print('PASS',path.name,flush=True)

if os.environ.get('RESET_SLOTS'):
    import concurrent.futures
    # Race two identical files. Across both imports each valid ID can win only once.
    data=(root/'samples/customers-10000-clean.csv').read_bytes()
    def upload(_):
        body=b'--fixture\r\nContent-Disposition: form-data; name="file"; filename="race.csv"\r\n\r\n'+data+b'\r\n--fixture--\r\n'
        code,result,h=call('/api/imports',body)
        assert code==202
        for _ in range(400):
            _,summary,_=call(h['Location'])
            if summary['status'] not in ('pending','processing'):return summary
            time.sleep(.1)
        raise TimeoutError()
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        summaries=list(pool.map(upload,range(2)))
    assert sum(x['successfulRecords'] for x in summaries)==10000,summaries
    assert sum(x['duplicateRecords'] for x in summaries)==10000,summaries
    _,history,_=call('/api/imports?limit=1')
    _,page,_=call('/api/imports?limit=1&cursor='+history['nextCursor'])
    assert page['items'][0]['id']!=history['items'][0]['id']
    print('PASS concurrent duplicates and pagination')
    if os.getenv("IMPORT_OPTIMISTIC_INSERTS") == "1" or os.getenv("IMPORT_DUPLICATE_MODE") == "returning":
        # Exercise a pre-populated table. The first collision must be retried
        # locally and later batches must continue classifying duplicates.
        replay = upload(None)
        assert replay["successfulRecords"] == 0 and replay["duplicateRecords"] == 10000, replay
        assert replay["invalidRecords"] == 0 and replay["processedRecords"] == 10000, replay
        result = subprocess.check_output([
            "docker", "exec", container, "psql", "-U", "postgres", "-Atqc",
            "SELECT count(*),count(DISTINCT national_id),min(id)>0 FROM customers"
        ]).strip()
        assert result == b"10000|10000|t", result
        print("PASS duplicate replay and generated IDs")

    if os.getenv("IMPORT_SET_BASED") == "1":
        # A malformed projection must be rejected before inserting any rows.
        subprocess.run([
            "docker", "exec", container, "psql", "-U", "postgres", "-v", "ON_ERROR_STOP=1", "-qc",
            """
            DO $$
            BEGIN
                IF EXISTS (SELECT FROM public.customer_batches) THEN
                    RAISE EXCEPTION 'Unexpected persistent batch data';
                END IF;
                BEGIN
                    INSERT INTO public.customer_batches(customer_ids, first_names)
                    VALUES (ARRAY['a','b'], ARRAY['one']);
                    RAISE EXCEPTION 'Unequal column lengths accepted';
                EXCEPTION WHEN raise_exception THEN
                    IF SQLERRM <> 'Invalid customer batch dimensions' THEN RAISE; END IF;
                END;
            END;
            $$;
            """
        ], check=True)
        print("PASS write-only view and mismatched arrays")
