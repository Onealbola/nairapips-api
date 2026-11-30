"""Manual integration check: after CONNECTED twice, update validation-socket via authorised SQL; remove the test signal afterwards. Never sends a chat message."""
import re,json,ssl,time,concurrent.futures
from pathlib import Path
from websockets.sync.client import connect
s=(Path(__file__).resolve().parents[1]/'website-downloads/trader_clean.html').read_text()
url=re.search(r"const SUPABASE_URL = '([^']+)'",s).group(1);key=re.search(r"const SUPABASE_KEY = '([^']+)'",s).group(1)
ctx=ssl.create_default_context(cafile='/etc/ssl/certs/ca-certificates.crt')
def check(n):
 ws=connect(url.replace('https://','wss://')+'/realtime/v1/websocket?apikey='+key+'&vsn=1.0.0',ssl=ctx,open_timeout=15)
 topic='realtime:np-community-validation-'+str(n)
 ws.send(json.dumps({'topic':topic,'event':'phx_join','payload':{'config':{'broadcast':{'ack':False,'self':False},'presence':{'key':''},'postgres_changes':[{'event':'*','schema':'public','table':'np_chat_signals','filter':'channel=eq.validation-socket'}]},'access_token':key},'ref':'1'}))
 ready=False;deadline=time.monotonic()+100
 while time.monotonic()<deadline:
  d=json.loads(ws.recv(timeout=25))
  if d.get('event')=='phx_reply' and d.get('payload',{}).get('status')=='ok' and not ready:ready=True;print('CONNECTED',n,flush=True)
  if d.get('event')=='postgres_changes' and d.get('payload',{}).get('data',{}).get('record',{}).get('channel')=='validation-socket':print('EVENT_RECEIVED',n,flush=True);ws.close();return True
  if d.get('event')=='phx_error':raise RuntimeError('Channel rejected')
 raise RuntimeError('No live event')
with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
 futures=[pool.submit(check,n) for n in [1,2]]
 for f in futures:f.result()
print('PASS: two separate real Supabase WebSocket connections received the committed notification.',flush=True)
