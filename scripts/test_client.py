import os, json, base64, urllib.request as http, urllib.error
headers={'Authorization':'Basic '+base64.b64encode((os.environ['DEMO_AUTH_USERNAME']+':'+os.environ['DEMO_AUTH_PASSWORD']).encode()).decode()}
def call(path,body=None):
    req=http.Request(os.environ['TEST_URL']+path,body,headers)
    if body:req.add_header('Content-Type','multipart/form-data; boundary=fixture')
    try: res=http.urlopen(req,timeout=30)
    except urllib.error.HTTPError as ex: res=ex
    data=res.read()
    return res.status, data if path.endswith('.csv') else json.loads(data),res.headers
