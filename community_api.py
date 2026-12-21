"""Authenticated community API; WebSocket notifications never carry chat content."""
import io,re,uuid,threading,functools,json,base64
from datetime import datetime,timezone
from pathlib import PurePath
from flask import request,jsonify
from PIL import Image,ImageOps,UnidentifiedImageError
from staff_access import owner,permissions,LEVELS
RELEASE='community-20261130-v1'
def public_key(value):
 if str(value).startswith('sb_publishable_'):return value
 try:
  payload=str(value).split('.')[1];claims=json.loads(base64.urlsafe_b64decode(payload+'='*(-len(payload)%4)))
  return value if claims.get('role')=='anon' else ''
 except Exception:return ''

BUCKET='np-community-private'
MAX_FILE=8*1024*1024
class ChatError(Exception):
 def __init__(self,message,status=400):super().__init__(message);self.status=status

def clean_upload(file):
 if file is None:raise ChatError('Choose an image, PDF, text or CSV file')
 data=file.read(MAX_FILE+1)
 if not data or len(data)>MAX_FILE:raise ChatError('Choose a file below 8 MB')
 name=re.sub(r'[\x00-\x1f\\/:<>"|?*]','_',PurePath(file.filename or 'attachment').name)[:100]
 ext=name.lower().rsplit('.',1)[-1]
 # Gallery providers can omit extensions; verify actual image bytes, never trust MIME alone.
 if ext in {'jpg','jpeg','png','webp'} or data.startswith((b'\x89PNG\r\n\x1a\n',b'\xff\xd8\xff')) or (data[:4]==b'RIFF' and data[8:12]==b'WEBP'):
  try:
   with Image.open(io.BytesIO(data)) as image:
    if image.format not in {'JPEG','PNG','WEBP'} or image.width*image.height>20000000:raise ChatError('Choose a JPG, PNG or WebP under 20 megapixels')
    image.load();image=ImageOps.exif_transpose(image).convert('RGB');image.thumbnail((2000,2000));out=io.BytesIO();image.save(out,'WEBP',quality=85);data=out.getvalue()
   return name.rsplit('.',1)[0]+'.webp','image/webp',data
  except (UnidentifiedImageError,OSError,Image.DecompressionBombError):raise ChatError('This image could not be opened')
 if ext=='pdf' and data.startswith(b'%PDF-'):return name,'application/pdf',data
 if ext in {'txt','csv'}:
  try:data.decode('utf-8')
  except UnicodeDecodeError:raise ChatError('Text and CSV files must use UTF-8')
  if b'\x00' not in data:return name,'text/csv' if ext=='csv' else 'text/plain',data
 raise ChatError('Supported files: JPG, PNG, WebP, PDF, TXT and CSV')

class ChatStore:
 def __init__(self,ns):
  self.ns=ns;self.transport=ns['requests'];self._http_local=threading.local();self.base=ns['SUPABASE_URL'].rstrip('/');self.key=ns.get('SUPABASE_SERVICE_ROLE_KEY') or ''
  self.headers={'apikey':self.key,'Authorization':'Bearer '+self.key}
 @property
 def http(self):
  # Keep TLS connections warm across the authenticated multi-stage upload.
  # Each request thread owns its session; mutable sessions are never shared.
  if not hasattr(self._http_local,'session'):
   factory=getattr(self.transport,'Session',None)
   self._http_local.session=factory() if factory else self.transport
  return self._http_local.session
 def command(self,actor,op,data=None):
  if not self.key:raise ChatError('Community storage is unavailable',503)
  try:
   r=self.http.post(self.base+'/rest/v1/rpc/np_chat_command',headers=self.headers,json={'p_actor':actor,'p_op':op,'p_data':data or {}},timeout=(2,6))
   if r.status_code>=400:
    error=r.json()
    if error.get('code')=='P0001':raise ChatError(str(error.get('message') or 'This action is unavailable')[:240],403)
    if error.get('code') in {'22P02','22023','23514','23503','23505'}:raise ChatError('Check the message, attachment or room details')
    raise ChatError('Community storage is temporarily unavailable',503)
   return r.json()
  except ChatError:raise
  except Exception:raise ChatError('The community request could not be confirmed. Your draft is still here.',503)
 def trader(self,tid):
  try:
   r=self.http.get(self.base+'/rest/v1/traders',headers=self.headers,params={'select':'id,name,status','id':'eq.'+str(uuid.UUID(tid)),'limit':'1'},timeout=(2,4));r.raise_for_status();rows=r.json()
   if len(rows)!=1 or str(rows[0].get('status') or '').lower() in {'inactive','disabled','suspended','banned','blocked','restricted','deleted'}:raise ChatError('Your trader session is inactive',401)
   return rows[0]
  except ChatError:raise
  except Exception:raise ChatError('Your trader identity could not be verified. Please retry.',503)
 def upload(self,path,mime,data):
  try:
   r=self.http.post(self.base+'/storage/v1/object/'+BUCKET+'/'+path,headers={**self.headers,'Content-Type':mime,'x-upsert':'false'},data=data,timeout=(2,12));r.raise_for_status()
  except Exception:raise ChatError('The upload could not be confirmed. Please retry.',503)
 def signed_file(self,path):
  try:
   r=self.http.post(self.base+'/storage/v1/object/sign/'+BUCKET+'/'+path,headers=self.headers,json={'expiresIn':60},timeout=(2,5));r.raise_for_status();url=r.json().get('signedURL') or r.json().get('signedUrl')
   if not url or not url.startswith('/object/sign/'+BUCKET+'/'):raise ValueError('Unconfirmed URL')
   return self.base+'/storage/v1'+url
  except Exception:raise ChatError('The attachment link could not be opened. Please retry.',503)

def install(app,ns,store=None):
 store=store or ChatStore(ns);slots=threading.BoundedSemaphore(3);upload_slots=threading.BoundedSemaphore(1)
 def reply(data,status=200):
  r=jsonify(data);r.status_code=status;r.headers['Cache-Control']='no-store';r.headers['X-Content-Type-Options']='nosniff';return r
 def actor():
  # Distinct signed login formats; never use IDs or role claims supplied by callers.
  if ns['_request_admin_auth']():
   a,e=ns['_require_admin']()
   if e is not None:raise ChatError('Staff authentication is required',401)
   level=3 if owner(a) else LEVELS.get(permissions(a.get('permissions')).get('community'),0)
   if level<1:raise ChatError('Community access has not been assigned to this staff account',403)
   return {'subject':'staff:'+str(a['id']),'name':str(a.get('name') or a.get('username') or 'NairaPips Team')[:80],'staff':True,'write':level>=2,'manage':level>=3}
  tid=ns['_trader_id_from_auth_token'](ns['_request_trader_auth_token']())
  if not tid:raise ChatError('Please sign in to join the community',401)
  a=store.trader(tid)
  return {'subject':'trader:'+str(a['id']),'name':str(a.get('name') or 'Trader')[:80],'staff':False,'write':True,'manage':False}
 def endpoint(fn):
  @functools.wraps(fn)
  def wrapped(*args,**kwargs):
   lane=upload_slots if request.path=='/community/upload' else slots
   if not lane.acquire(blocking=False):
    response=reply({'success':False,'code':'NP_COMMUNITY_CAPACITY_BUSY','operation_started':False,'error':'Chat is busy. Please retry shortly.'},503);response.headers['Retry-After']='1';return response
   try:
    who=actor();result=fn(who,*args,**kwargs);return reply({'success':True,'release':RELEASE,'data':result})
   except ChatError as e:return reply({'success':False,'error':str(e)},e.status)
   except (ValueError,TypeError,AttributeError,OverflowError):return reply({'success':False,'error':'Check the community request details'},400)
   finally:lane.release()
  return wrapped
 def body():
  if request.content_length and request.content_length>20000:raise ChatError('This message is too large',413)
  data=request.get_json(silent=True)
  if not isinstance(data,dict):raise ChatError('Send a valid community request')
  return data
 @app.get('/community/bootstrap')
 @endpoint
 def bootstrap(who):
  d=store.command(who,'bootstrap');d['realtime']={'url':ns['SUPABASE_URL'],'key':public_key(ns.get('SUPABASE_PUBLIC_KEY') or ns.get('SUPABASE_ANON_KEY') or ns.get('SUPABASE_KEY') or ''), 'table':'np_chat_signals'};return d
 @app.get('/community/history')
 @endpoint
 def history(who):
  data={'room_id':str(uuid.UUID(request.args.get('room_id',''))),'mark_read':request.args.get('read')=='1'}
  if request.args.get('before'):data['before']=int(request.args['before'])
  if request.args.get('search'):data['search']=request.args['search'][:80]
  return store.command(who,'history',data)
 @app.get('/community/members')
 @endpoint
 def members(who):
  if not who['manage']:raise ChatError('Community management permission is required',403)
  return store.command(who,'members',{'search':request.args.get('search','')[:80],'status':request.args.get('status','all'),'offset':max(0,int(request.args.get('offset','0')))})
 @app.post('/community/action')
 @endpoint
 def action(who):
  data=body();op=data.pop('action',None)
  allowed={'accept_rules','heartbeat','open_support','send','forward','read','typing','react','report','remove','edit','pin','room_settings','moderate','reports','audit','resolve_report','block','blocks'}
  if op not in allowed:raise ChatError('Choose a supported community action')
  # Independent of the generic staff gate: view-only users cannot mutate messages.
  if who['staff'] and not who['write'] and op not in {'heartbeat','read','reports','audit','blocks'}:raise ChatError('Community edit permission is required',403)
  if op in {'moderate','pin','room_settings','reports','audit','resolve_report'} and not who['manage']:raise ChatError('Community management permission is required',403)
  return store.command(who,op,data)
 @app.post('/community/upload')
 @endpoint
 def upload(who):
  if who['staff'] and not who['write']:raise ChatError('Community edit permission is required',403)
  if not request.content_length or request.content_length>MAX_FILE+1024*1024:raise ChatError('Choose a file below 8 MB',413)
  rid=str(uuid.UUID(request.form.get('room_id','')));name,mime,data=clean_upload(request.files.get('file'))
  path=str(uuid.uuid4())+{'image/webp':'.webp','application/pdf':'.pdf','text/plain':'.txt','text/csv':'.csv'}[mime]
  f=store.command(who,'reserve_file',{'room_id':rid,'name':name,'mime':mime,'bytes':len(data),'path':path})
  store.upload(path,mime,data)
  ready=store.command(who,'file_ready',{'room_id':rid,'id':f['id']})
  return {k:ready[k] for k in ('id','name','mime','bytes')}
 @app.get('/community/file/<file_id>')
 @endpoint
 def download(who,file_id):
  f=store.command(who,'file',{'id':str(uuid.UUID(file_id))});url=store.signed_file(f['path']);return {'url':url+'&download='+__import__('urllib.parse',fromlist=['quote']).quote(f['name'],safe=''),'name':f['name'],'mime':f['mime']}
 app.config['NP_COMMUNITY_STORE']=store
