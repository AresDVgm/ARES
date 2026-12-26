from test_registry_helpers import fixture_registry
import concurrent.futures
import http.client
from contextlib import closing
import json
from pathlib import Path
import tempfile
import threading
import unittest
from ares_web import COOKIE
from ares_beta import InviteGate,TenantMonitors,BetaServer,BetaRpc
from test_catfi_regression import MASTER,BUYER,MINT
from test_exchange_boundary import TEST_EXCHANGE_A

INVITE='local-test-invite-code'
PASSWORD='synthetic-test-password'
ACCOUNT1='tester_one'
ACCOUNT2='tester_two'

class BetaTests(unittest.TestCase):
 def setUp(self):
    fixture_registry(self)
    self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
    root=Path(self.tmp.name)
    self.gate=InviteGate(root/'accounts.sqlite3',INVITE,max_users=3,password_min_length=6)
    self.tenant=TenantMonitors(root/'tenants',BetaRpc([]),offline=True)
    self.server=BetaServer(('127.0.0.1',0),self.gate,self.tenant,Path(__file__).with_name('web.html'))
    self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
    self.addCleanup(self.tenant.close);self.addCleanup(self.server.server_close);self.addCleanup(self.server.shutdown)

 def request(self,method,path,body=None,cookie=None,origin=None,host=None):
    headers={'Host':host or self.server.host}
    if cookie:headers['Cookie']=cookie
    if body is not None:
        headers.update({'Content-Type':'application/json','X-ARES-UI':'1','Origin':origin or self.server.origin})
        body=json.dumps(body)
    with closing(http.client.HTTPConnection('127.0.0.1',self.server.server_address[1],timeout=10)) as conn:
        conn.request(method,path,body,headers);res=conn.getresponse();data=json.loads(res.read())
        token=res.getheader('Set-Cookie')
        return res.status,data,token

 def register(self,username):
    status,result,cookie=self.request('POST','/api/register',{'username':username,'password':PASSWORD,'invite':INVITE})
    self.assertEqual(status,200);self.assertEqual(result['username'],username);self.assertTrue(result['beta'])
    self.assertEqual(result['watch_limit'],1);self.assertTrue(cookie and 'HttpOnly' in cookie)
    return cookie.split(';')[0]

 def test_registration_login_and_scoped_private_storage(self):
    self.assertEqual(self.request('GET','/api/state')[0],401)
    c1=self.register(ACCOUNT1);c2=self.register(ACCOUNT2)
    self.assertEqual(self.request('POST','/api/wallets',{'address':MASTER,'label':'private-one'},c1)[0],200)
    self.assertEqual(self.request('POST','/api/wallets',{'address':BUYER,'label':'private-two'},c2)[0],200)
    a=self.request('GET','/api/state',cookie=c1)[1];b=self.request('GET','/api/state',cookie=c2)[1]
    self.assertEqual([w['address'] for w in a['watches']],[MASTER])
    self.assertEqual([w['address'] for w in b['watches']],[BUYER])
    self.assertEqual(self.request('POST','/api/check',{'address':MASTER,'trace':False},c2)[1]['matches'],[])
    self.assertEqual(self.request('POST','/api/wallets/stop',{'address':MASTER},c2)[0],404)
    self.assertEqual(self.request('POST','/api/holdings',{'master':MASTER,'mint':MINT},c2)[0],400)
    self.assertEqual(self.request('POST','/api/wallets',{'address':TEST_EXCHANGE_A,'label':'exchange'},c2)[0],400)
    self.assertEqual(self.request('POST','/api/logout',{},c1)[0],200)
    self.assertEqual(self.request('GET','/api/state',cookie=c1)[0],401)
    self.assertEqual(self.request('GET','/api/state',cookie=c2)[0],200)
    login=self.request('POST','/api/login',{'username':ACCOUNT1.upper(),'password':PASSWORD})
    self.assertEqual(login[0],200)
    self.assertEqual(login[1]['username'],ACCOUNT1)
    self.assertNotEqual(login[2].split(';')[0],c1)

 def test_invite_and_origin_required_and_no_duplicate_account(self):
    self.assertEqual(self.request('POST','/api/register',{'username':ACCOUNT1,'password':PASSWORD,'invite':'invalid'})[0],400)
    self.assertEqual(self.request('POST','/api/register',{'username':ACCOUNT1,'password':PASSWORD,'invite':INVITE},origin='https://invalid.example')[0],403)
    self.register(ACCOUNT1)
    self.assertEqual(self.request('POST','/api/register',{'username':ACCOUNT1.upper(),'password':PASSWORD,'invite':INVITE})[0],400)
    self.assertEqual(self.request('POST','/api/login',{'username':ACCOUNT1,'password':'incorrect'})[0],401)

 def test_atomic_single_active_and_switch(self):
    cookie=self.register(ACCOUNT1);token=cookie.split('=',1)[1]
    identity=self.gate.identity(token);store=self.tenant.get(identity['id']).store
    store.add_watch(MASTER,'one');store.add_watch(BUYER,'two')
    def start(address):
        try:return store.toggle(address,True,active_limit=1)
        except ValueError:return False
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        outcome=list(pool.map(start,[MASTER,BUYER]))
    self.assertEqual(sum(outcome),1)
    active=next(w['address'] for w in store.watches() if w['active']);other=BUYER if active==MASTER else MASTER
    self.assertTrue(store.toggle(active,False,active_limit=1));self.assertTrue(store.toggle(other,True,active_limit=1))

 def test_per_tenant_data_paths_and_sessions_expire_on_restart(self):
    c1=self.register(ACCOUNT1);c2=self.register(ACCOUNT2)
    ids=[self.gate.identity(c.split('=',1)[1])['id'] for c in (c1,c2)]
    p=[self.tenant.get(i).store.path for i in ids]
    self.assertNotEqual(p[0],p[1])
    reopened=InviteGate(self.gate.path,INVITE)
    self.assertFalse(reopened.valid(c1.split('=',1)[1]));self.assertEqual(set(reopened.account_ids()),set(ids))

 def test_local_password_policy_over_http(self):
    self.assertEqual(self.request('GET','/api/session')[1]['password_min_length'],6)
    payload={'username':'shortpass','password':'12345','invite':INVITE}
    self.assertEqual(self.request('POST','/api/register',payload)[0],400)
    payload['password']='123456'
    status,session,cookie=self.request('POST','/api/register',payload)
    self.assertEqual(status,200)
    self.assertEqual(session['password_min_length'],6)
    self.assertEqual(self.request('POST','/api/login',{'username':'shortpass','password':'123456'})[0],200)

 def test_local_and_public_password_limits(self):
    local=InviteGate(Path(self.tmp.name)/'local-accounts.sqlite3',INVITE,max_users=3,password_min_length=6)
    server=BetaServer(('127.0.0.1',0),local,self.tenant,Path(__file__).with_name('web.html'))
    try:
        self.assertEqual(server.session_info(None)['password_min_length'],6)
        self.assertEqual(server.session_info(None)['password_max_length'],240)
        self.assertIsNone(local.register('localuser','12345',INVITE)[0])
        self.assertIsNotNone(local.register('localuser','123456',INVITE)[0])
        self.assertIsNotNone(local.verify('localuser','123456')[0])
        self.assertIsNotNone(local.register('olduser',PASSWORD,INVITE)[0])
        self.assertIsNotNone(local.verify('olduser',PASSWORD)[0])
        self.assertIsNone(local.register('toolong','a'*241,INVITE)[0])
        with self.assertRaises(ValueError):
            BetaServer(('127.0.0.1',0),local,self.tenant,Path(__file__).with_name('web.html'),'https://beta.example.test')
    finally:
        server.server_close()
    public=InviteGate(local.path,INVITE,max_users=3)
    secure=BetaServer(('127.0.0.1',0),public,self.tenant,Path(__file__).with_name('web.html'),'https://beta.example.test')
    try:
        self.assertEqual(secure.session_info(None)['password_min_length'],12)
        self.assertIsNone(public.verify('localuser','123456')[0])
        self.assertIsNotNone(public.verify('olduser',PASSWORD)[0])
        self.assertIsNone(public.register('publicuser','123456',INVITE)[0])
        self.assertIsNotNone(public.register('publicuser','123456789012',INVITE)[0])
        self.assertIsNotNone(public.verify('publicuser','123456789012')[0])
    finally:
        secure.server_close()

 def test_https_public_origin_cookies(self):
    public=InviteGate(Path(self.tmp.name)/'public-accounts.sqlite3',INVITE)
    secure=BetaServer(('127.0.0.1',0),public,self.tenant,Path(__file__).with_name('web.html'),'https://beta.example.test')
    self.assertTrue(secure.secure_cookie);self.assertEqual(secure.host,'beta.example.test')
    secure.server_close()
    with self.assertRaises(ValueError):
        BetaServer(('127.0.0.1',0),self.gate,self.tenant,Path(__file__).with_name('web.html'),'http://beta.example.test')

if __name__=='__main__':unittest.main()

