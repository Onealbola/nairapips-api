import io,json,base64,unittest,threading
from types import SimpleNamespace
from flask import Flask,jsonify
from PIL import Image
from community_api import install,clean_upload,ChatError,public_key,ChatStore
from werkzeug.datastructures import FileStorage
class Store:
 def __init__(self):self.calls=[];self.inactive=False
 def trader(self,tid):
  if self.inactive:raise ChatError('Inactive',401)
  return {'id':tid,'name':'Fixture Trader','status':'active'}
 def command(self,actor,op,data=None):
  self.calls.append((actor,op,data))
  if op=='bootstrap':return {'actor':actor,'member':{'rules_version':1},'rooms':[]}
  if op=='file':return {'path':'private.webp','name':'image.webp','mime':'image/webp'}
  if op in {'reserve_file','file_ready'}:return {'id':'7d3c155d-a022-47d6-b116-08378d3ee610','name':'image.webp','mime':'image/webp','bytes':32}
  return {'updated':True}
 def signed_file(self,path):return 'https://storage.invalid/object/sign/private?token=fixture'
 def upload(self,*args):self.uploaded=args
class CommunityApiTests(unittest.TestCase):
 def setUp(self):
  self.app=Flask(__name__);self.store=Store();self.staff=None;self.tid='0ea238b1-e75d-439b-a6c1-674002c23309'
  self.ns={'requests':None,'SUPABASE_URL':'https://database.invalid','SUPABASE_KEY':'service_secret','_request_admin_auth':lambda:self.staff,'_require_admin':lambda:(self.staff,None),'_request_trader_auth_token':lambda:'signed-fixture','_trader_id_from_auth_token':lambda x:self.tid}
  install(self.app,self.ns,self.store);self.c=self.app.test_client()
 def test_upload_transport_reuses_connections_per_thread(self):
  sessions=[]
  def session():
   value=object();sessions.append(value);return value
  store=ChatStore({'requests':SimpleNamespace(Session=session),'SUPABASE_URL':'https://database.invalid','SUPABASE_SERVICE_ROLE_KEY':'fixture'})
  first=store.http;self.assertIs(store.http,first)
  other=[]
  worker=threading.Thread(target=lambda:other.append((store.http,store.http)));worker.start();worker.join(2)
  self.assertFalse(worker.is_alive());self.assertIs(other[0][0],other[0][1]);self.assertIsNot(first,other[0][0]);self.assertEqual(len(sessions),2)
 def test_identity_from_session_only(self):
  r=self.c.post('/community/action',json={'action':'send','room_id':'x','author':'staff:owner','staff':True,'actor':{'manage':True}});self.assertEqual(r.status_code,200)
  who,op,data=self.store.calls[-1];self.assertEqual(who['subject'],'trader:'+self.tid);self.assertFalse(who['staff']);self.assertFalse(who['manage'])
 def test_unauthenticated_and_inactive(self):
  self.tid='';self.assertEqual(self.c.get('/community/bootstrap').status_code,401);self.tid='real';self.store.inactive=True;self.assertEqual(self.c.get('/community/bootstrap').status_code,401)
 def test_forward_uses_authenticated_actor_and_requires_write_access(self):
  packet={'action':'forward','message_id':42,'room_id':'room','nonce':'fixed','author':'staff:forged'}
  self.assertEqual(self.c.post('/community/action',json=packet).status_code,200)
  actor,op,data=self.store.calls[-1];self.assertEqual(op,'forward');self.assertEqual(actor['subject'],'trader:'+self.tid);self.assertFalse(actor['staff'])
  self.staff={'id':'viewer','name':'Viewer','role':'staff','permissions':{'community':'view'}}
  self.assertEqual(self.c.post('/community/action',json=packet).status_code,403)
 def test_staff_levels(self):
  self.staff={'id':'1','name':'Staff','role':'staff','permissions':{}}
  self.assertEqual(self.c.get('/community/bootstrap').status_code,403)
  self.staff['permissions']={'community':'view'};self.assertEqual(self.c.get('/community/bootstrap').status_code,200)
  self.assertEqual(self.c.post('/community/action',json={'action':'send'}).status_code,403)
  self.assertEqual(self.c.post('/community/action',json={'action':'read'}).status_code,200)
  self.staff['permissions']['community']='edit';self.assertEqual(self.c.post('/community/action',json={'action':'moderate'}).status_code,403)
  self.staff['permissions']['community']='manage';self.assertEqual(self.c.post('/community/action',json={'action':'moderate','target':'trader:x'}).status_code,200)
 def test_own_scope_history_and_signing(self):
  self.assertEqual(self.c.get('/community/history?room_id=notuuid').status_code,400)
  rid='ec05f05a-668c-4a52-9290-3386d8bc0730';self.assertEqual(self.c.get('/community/history?room_id='+rid+'&read=1').status_code,200);self.assertTrue(self.store.calls[-1][2]['mark_read'])
  r=self.c.get('/community/file/7d3c155d-a022-47d6-b116-08378d3ee610');self.assertEqual(r.status_code,200);self.assertEqual(self.store.calls[-1][1],'file');self.assertIn('&download=',r.json['data']['url'])
 def test_no_service_key_in_bootstrap(self):
  self.assertEqual(self.c.get('/community/bootstrap').json['data']['realtime']['key'],'')
  token='header.'+base64.urlsafe_b64encode(json.dumps({'role':'anon'}).encode()).decode().rstrip('=')+'.signature';self.assertEqual(public_key(token),token)
  secret='header.'+base64.urlsafe_b64encode(json.dumps({'role':'service_role'}).encode()).decode().rstrip('=')+'.signature';self.assertEqual(public_key(secret),'')
 def test_member_controls_require_manage_access(self):
  self.assertEqual(self.c.get('/community/members').status_code,403)
  self.staff={'id':'manager','role':'staff','name':'Manager','permissions':{'community':'manage'}}
  self.assertEqual(self.c.get('/community/members?search=Alex&status=suspended&offset=40').status_code,200)
  self.assertEqual(self.store.calls[-1][1:],('members', {'search':'Alex','status':'suspended','offset':40}))
  self.staff['permissions']['community']='edit';self.assertEqual(self.c.get('/community/members').status_code,403)
 def test_supported_image_reencoding(self):
  image=io.BytesIO();Image.new('RGB',(200,100),'gold').save(image,'PNG');image.seek(0)
  name,mime,data=clean_upload(FileStorage(stream=image,filename='photo.png'));self.assertEqual(mime,'image/webp');self.assertEqual(name,'photo.webp')
  with Image.open(io.BytesIO(data)) as im:self.assertEqual(im.format,'WEBP')
 def test_gallery_images_without_filename_extension(self):
  for filename in ('', 'image', 'gallery-content-123'):
   with self.subTest(filename=filename):
    image=io.BytesIO();Image.new('RGB',(40,30),'gold').save(image,'JPEG');image.seek(0)
    name,mime,data=clean_upload(FileStorage(stream=image,filename=filename,content_type='application/octet-stream'))
    self.assertEqual(mime,'image/webp');self.assertTrue(name.endswith('.webp'))
    with Image.open(io.BytesIO(data)) as im:self.assertEqual(im.format,'WEBP')
 def test_gallery_mime_does_not_accept_invalid_bytes(self):
  with self.assertRaises(ChatError):clean_upload(FileStorage(stream=io.BytesIO(b'not image'),filename='gallery',content_type='image/jpeg'))
 def test_real_multipart_image_completes_upload_pipeline(self):
  image=io.BytesIO();Image.new('RGB',(200,100),'gold').save(image,'PNG');image.seek(0)
  room='ec05f05a-668c-4a52-9290-3386d8bc0730'
  r=self.c.post('/community/upload',data={'room_id':room,'file':(image,'phone-photo.png','image/png')})
  self.assertEqual(r.status_code,200,r.get_json())
  self.assertEqual([op for _,op,_ in self.store.calls],['reserve_file','file_ready'])
  self.assertEqual(self.store.calls[0][0]['subject'],'trader:'+self.tid)
  self.assertEqual(self.store.calls[0][2]['room_id'],room)
  path,mime,data=self.store.uploaded;self.assertTrue(path.endswith('.webp'));self.assertEqual(mime,'image/webp')
  with Image.open(io.BytesIO(data)) as im:self.assertEqual(im.format,'WEBP');self.assertEqual(im.size,(200,100))
  self.assertNotIn('path',r.get_json()['data'])
 def test_readonly_staff_cannot_upload_image(self):
  self.staff={'id':'reader','name':'Staff','role':'staff','permissions':{'community':'view'}}
  r=self.c.post('/community/upload',data={'room_id':'ec05f05a-668c-4a52-9290-3386d8bc0730','file':(io.BytesIO(b'fake'),'photo.png')})
  self.assertEqual(r.status_code,403);self.assertEqual(self.store.calls,[])
 def test_bad_file_and_input(self):
  for name,data in [('bad.svg',b'<svg/>'),('bad.png',b'fake'),('bad.txt',b'bad\x00body'),('bad.exe',b'MZ'),('bad.pdf',b'not a pdf')]:
   with self.subTest(name=name):
    with self.assertRaises(ChatError):clean_upload(FileStorage(stream=io.BytesIO(data),filename=name))
  self.assertEqual(self.c.post('/community/action',json=[]).status_code,400);self.assertEqual(self.c.post('/community/action',json={'action':'reserve_file'}).status_code,400)
if __name__=='__main__':unittest.main()
