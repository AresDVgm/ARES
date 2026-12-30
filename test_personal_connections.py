
from contextlib import closing
import http.client
import json
from pathlib import Path
import tempfile
import threading
import unittest
from unittest.mock import patch, Mock

from ares_beta import InviteGate, TenantMonitors, BetaServer, BetaRpc
from personal_connections import (normalize_rpc,normalize_stream,verify_rpc,PersonalConnections,
                                  CredentialUnavailable,MAINNET_GENESIS,PUBLICNODE_STREAM)
from web_runtime import Rpc, Monitor
from web_yellowstone import YellowstoneFeed
from web_pool import _encode

ROOT_A=_encode(b'A'*32)
ROOT_B=_encode(b'B'*32)
KEY_A='fixture-key-A-1234567890'
KEY_B='fixture-key-B-1234567890'
STREAM_TOKEN='fixture-stream-token-1234567890'


class EndpointTests(unittest.TestCase):
    def test_allowlisted_rpc_providers_and_no_ssrf(self):
        for provider,value in (
            ('helius',KEY_A),('helius','https://mainnet.helius-rpc.com/?api-key='+KEY_A),
            ('quicknode','https://fixture.solana-mainnet.quiknode.pro/'+KEY_A+'/'),
            ('alchemy','https://solana-mainnet.g.alchemy.com/v2/'+KEY_A)):
            config=normalize_rpc(dict(provider=provider,endpoint=value,rate=4))
            self.assertEqual(config['rate'],4)
        for endpoint in ('http://mainnet.helius-rpc.com/?api-key='+KEY_A,
                         'https://127.0.0.1/'+KEY_A,'https://169.254.169.254/'+KEY_A,
                         'https://mainnet.helius-rpc.com@127.0.0.1/?api-key='+KEY_A,
                         'https://mainnet.helius-rpc.com.evil.example/?api-key='+KEY_A,
                         'https://mainnet.helius-rpc.com:444/?api-key='+KEY_A,
                         'https://mainnet.helius-rpc.com/?api-key='+KEY_A+'&redirect=x',
                         'https://devnet.helius-rpc.com/?api-key='+KEY_A,'https://mainnet.helius-rpc.com/?api-key='+KEY_A+'#secret'):
            with self.subTest(endpoint=endpoint),self.assertRaises(ValueError):
                normalize_rpc(dict(provider='helius',endpoint=endpoint,rate=2))
        with self.assertRaises(ValueError):normalize_rpc(dict(provider='helius',endpoint=KEY_A,rate=50))
        with self.assertRaises(ValueError):normalize_rpc(dict(provider='helius',endpoint=KEY_A,rate=True))

    def test_stream_paid_and_free_restricted_hosts(self):
        for provider,endpoint,expected in (
            ('publicnode','',PUBLICNODE_STREAM),
            ('helius','https://laserstream-mainnet-fra.helius-rpc.com','laserstream-mainnet-fra.helius-rpc.com:443'),
            ('quicknode','fixture.solana-mainnet.quiknode.pro:443','fixture.solana-mainnet.quiknode.pro:443')):
            self.assertEqual(normalize_stream(dict(provider=provider,endpoint=endpoint,token=STREAM_TOKEN))['endpoint'],expected)
        for endpoint in ('localhost:443','https://127.0.0.1:443','solana-yellowstone-grpc.publicnode.com:444',
                         'laserstream-mainnet-fra.helius-rpc.com.evil.example:443','laserstream-devnet-fra.helius-rpc.com:443',
                         'https://laserstream-mainnet-fra.helius-rpc.com/?x=secret'):
            with self.subTest(endpoint=endpoint),self.assertRaises(ValueError):
                normalize_stream(dict(provider='helius',endpoint=endpoint,token=STREAM_TOKEN))

    def test_rpc_chain_validation_and_sanitized_failure(self):
        config=normalize_rpc(dict(provider='helius',endpoint=KEY_A,rate=2))
        with patch.object(Rpc,'call',side_effect=[MAINNET_GENESIS,123]) as call:
            verify_rpc(config)
            self.assertEqual([x.args[0] for x in call.call_args_list],['getGenesisHash','getSlot'])
        with patch.object(Rpc,'call',side_effect=['wrong-chain',123]):
            with self.assertRaises(ValueError):verify_rpc(config)
        with patch.object(Rpc,'call',side_effect=RuntimeError(KEY_A)):
            with self.assertRaises(ValueError) as err:verify_rpc(config)
            self.assertNotIn(KEY_A,str(err.exception))


class PersonalConnectionHttpTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root=Path(self.temp.name)
        for target in ('personal_connections.verify_rpc','personal_connections.verify_stream',
                       'web_runtime.Monitor.start','web_yellowstone.YellowstoneFeed.start'):
            p=patch(target);p.start();self.addCleanup(p.stop)
        self.gate=InviteGate(root/'accounts.sqlite3','synthetic-invite',max_users=4,password_min_length=6)
        self.shared=BetaRpc(['https://mainnet.helius-rpc.com/?api-key=shared-fixture-token-1234'])
        self.tenants=TenantMonitors(root/'tenants',self.shared,offline=False,yellowstone_token='shared-fixture-stream-1234')
        self.addCleanup(self.tenants.close)
        self.server=BetaServer(('127.0.0.1',0),self.gate,self.tenants,Path(__file__).with_name('web.html'))
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True);self.thread.start()
        self.addCleanup(self.server.server_close);self.addCleanup(self.server.shutdown)
        self.a=self.register('account_a');self.b=self.register('account_b')
        self.id_a=self.gate.identity(self.a.split('=',1)[1])['id']
        self.id_b=self.gate.identity(self.b.split('=',1)[1])['id']
        self.tenants.get(self.id_a).store.add_watch(ROOT_A,'A')
        self.tenants.get(self.id_b).store.add_watch(ROOT_B,'B')

    def request(self,method,path,body=None,cookie=None,csrf=True):
        headers={'Host':self.server.host}
        if cookie:headers['Cookie']=cookie
        if body is not None:
            headers.update({'Content-Type':'application/json','Origin':self.server.origin})
            if csrf:headers['X-ARES-UI']='1'
            body=json.dumps(body)
        with closing(http.client.HTTPConnection('127.0.0.1',self.server.server_address[1],timeout=20)) as conn:
            conn.request(method,path,body,headers);r=conn.getresponse()
            return r.status,json.loads(r.read()),r.getheader('Set-Cookie')

    def register(self,user):
        status,body,cookie=self.request('POST','/api/register',dict(username=user,password='fixture-password',invite='synthetic-invite'))
        self.assertEqual(status,200)
        return cookie.split(';')[0]

    def post(self,action,payload,cookie=None):
        return self.request('POST','/api/connections/'+action,payload,cookie or self.a)[:2]

    def status(self,cookie):
        status,reply,_=self.request('GET','/api/connections',cookie=cookie)
        self.assertEqual(status,200)
        self.assertNotIn(KEY_A,json.dumps(reply));self.assertNotIn(STREAM_TOKEN,json.dumps(reply))
        return reply

    def test_account_owned_rpc_requests_and_sealed_storage(self):
        body=dict(provider='helius',endpoint=KEY_A,rate=6)
        self.assertEqual(self.request('GET','/api/connections')[0],401)
        self.assertEqual(self.request('POST','/api/connections/save-rpc',body,self.a,csrf=False)[0],403)
        self.assertEqual(self.post('save-rpc',{**body,'account':self.id_b})[0],400)
        self.assertEqual(self.post('save-rpc',body)[0],200)
        self.assertEqual(self.status(self.a)['rpc_mode'],'personal')
        self.assertEqual(self.status(self.b)['rpc_mode'],'shared')
        a=self.tenants.get(self.id_a);b=self.tenants.get(self.id_b)
        self.assertIsNot(a.rpc,b.rpc);self.assertIs(b.rpc,self.shared)
        with patch.object(Rpc,'_request',return_value=123) as request:
            self.assertEqual(a.rpc.call('getSlot',[]),123)
            self.assertIn(KEY_A,request.call_args.args[0])
            self.assertEqual(b.rpc.call('getSlot',[]),123)
            self.assertNotIn(KEY_A,request.call_args.args[0])
        encrypted=self.tenants.connections.sealed(self.id_a,'rpc')
        self.assertNotIn(KEY_A.encode(),encrypted[1])
        self.assertNotIn(KEY_A.encode(),self.tenants.connections.path.read_bytes())
        self.assertEqual(self.post('remove-rpc',{},self.b)[0],200)
        self.assertEqual(self.status(self.a)['rpc_mode'],'personal')
        self.assertEqual(self.post('remove-rpc',{})[0],200)
        self.assertIs(self.tenants.get(self.id_a).rpc,self.shared)

    def test_stream_routing_isolation_and_paid_endpoint(self):
        payload=dict(provider='helius',endpoint='laserstream-mainnet-fra.helius-rpc.com:443',token=STREAM_TOKEN)
        self.assertEqual(self.post('save-stream',payload)[0],200)
        a=self.tenants.get(self.id_a);b=self.tenants.get(self.id_b)
        self.assertEqual(a.yellowstone_feed.endpoint,payload['endpoint'])
        self.assertIsNot(a.yellowstone_feed,b.yellowstone_feed)
        self.assertEqual(self.status(self.b)['stream_mode'],'shared')
        a.store.toggle(ROOT_A,True);b.store.toggle(ROOT_B,True)
        self.assertNotIn(ROOT_A,self.tenants.stream_addresses());self.assertIn(ROOT_B,self.tenants.stream_addresses())
        self.assertIn(ROOT_A,a.yellowstone_feed.addresses());self.assertNotIn(ROOT_B,a.yellowstone_feed.addresses())
        tx_a={'transaction':{'message':{'accountKeys':[ROOT_A]}}}
        tx_b={'transaction':{'message':{'accountKeys':[ROOT_B]}}}
        with patch.object(a,'enqueue_yellowstone') as ingest_a,patch.object(b,'enqueue_yellowstone') as ingest_b:
            a.yellowstone_feed.dispatch('a',tx_a)
            a.yellowstone_feed.dispatch('b',tx_b)
            self.tenants.dispatch_yellowstone('a',tx_a)
            self.tenants.dispatch_yellowstone('b',tx_b)
            ingest_a.assert_called_once_with('a',tx_a)
            ingest_b.assert_called_once_with('b',tx_b)
        self.assertEqual(self.post('remove-stream',{})[0],400)
        a.store.toggle(ROOT_A,False)
        self.assertEqual(self.post('remove-stream',{})[0],200)
        self.assertIs(self.tenants.get(self.id_a).yellowstone_feed,self.tenants.yellowstone)
        self.assertEqual(self.status(self.b)['stream_mode'],'shared')

    def test_provider_change_preserves_live_cursor_and_staged_history(self):
        a=self.tenants.get(self.id_a)
        a.history.ensure(ROOT_A,now=1798000000)
        a.store.advance(ROOT_A,ROOT_A,'live-cursor')
        with a.store.write() as db:
            db.execute("UPDATE history_scan SET phase='draining',provider='helius',ready=1,cursor='12:34' WHERE master=?",(ROOT_A,))
            db.execute("INSERT INTO history_backlog VALUES(?,?,?,?,?,?,?)",(ROOT_A,ROOT_A,'staged',123,1,1797999900,None))
        self.assertEqual(self.post('save-rpc',dict(provider='helius',endpoint=KEY_A,rate=4))[0],200)
        new=self.tenants.get(self.id_a)
        self.assertEqual(new.store.cursor(ROOT_A,ROOT_A),'live-cursor')
        row=new.store.rows('SELECT cursor,phase FROM history_scan WHERE master=?',(ROOT_A,))[0]
        self.assertEqual(row,dict(cursor=None,phase='draining'))
        self.assertEqual(new.store.rows('SELECT signature FROM history_backlog'),[dict(signature='staged')])

    def test_failed_probe_keeps_previous_connection(self):
        self.assertEqual(self.post('save-rpc',dict(provider='helius',endpoint=KEY_A,rate=2))[0],200)
        old=self.tenants.get(self.id_a)
        with patch('personal_connections.verify_rpc',side_effect=ValueError('Verification failed.')):
            self.assertEqual(self.post('save-rpc',dict(provider='helius',endpoint=KEY_B,rate=2))[0],400)
        self.assertIs(self.tenants.get(self.id_a),old)
        self.assertIn(KEY_A,old.rpc.urls[0])

    def test_account_binding_persists_and_fails_closed(self):
        self.assertEqual(self.post('save-rpc',dict(provider='helius',endpoint=KEY_A,rate=2))[0],200)
        registry=self.tenants.connections
        row=registry.sealed(self.id_a,'rpc')
        fresh=PersonalConnections(registry.path)
        self.assertEqual(fresh.load(self.id_a,'rpc')['rate'],2)
        fresh.replace(self.id_b,'rpc',row)
        with self.assertRaises(CredentialUnavailable):fresh.load(self.id_b,'rpc')
        self.tenants._retire_monitor(self.id_b,self.tenants.get(self.id_b))
        self.assertEqual(self.status(self.b)['rpc_mode'],'unavailable')
        self.assertEqual(self.tenants.get(self.id_b).rpc.urls,())
        self.assertEqual(self.status(self.a)['rpc_mode'],'personal')

if __name__=='__main__':unittest.main()
