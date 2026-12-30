import http.client
from contextlib import closing
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlencode

from ares_beta import InviteGate,TenantMonitors,BetaServer,BetaRpc
from web_store import WatchStore

from test_web_chain import encode
from test_registry_helpers import fixture_registry
MASTER, RELAY, TARGET, OTHER = (encode(bytes([n])*32) for n in range(11,15))
EXCHANGE='cGfHiC6Kgg3FpFZvgwGcswsCRtp4aBP2fzuXRQPizuN'
SERVICE='gBxS1f6uyyGPuW5MzGBukidSb71jdsCb5fZaoSzULE5'
ALPHABET='123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
PASSWORD='synthetic-inv-password'
INVITE='synthetic-inv-invite'


class InvestigationHttpTests(unittest.TestCase):
    def setUp(self):
        fixture_registry(self)
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root=Path(self.temp.name)
        self.gate=InviteGate(root/'accounts.sqlite',INVITE,max_users=3,password_min_length=6)
        self.rpc=BetaRpc([])
        self.tenant=TenantMonitors(root/'tenants',self.rpc,offline=True)
        self.server=BetaServer(('127.0.0.1',0),self.gate,self.tenant,Path(__file__).with_name('web.html'))
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True)
        self.thread.start()
        self.addCleanup(self.tenant.close)
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        rpc_patch=patch.object(self.rpc,'call',side_effect=AssertionError('No investigation RPC'))
        self.no_rpc=rpc_patch.start()
        self.addCleanup(rpc_patch.stop)
        self.c1=self.register('investigator_one')
        self.c2=self.register('investigator_two')
        self.store=self.tenant.get(self.gate.identity(self.c1.split('=',1)[1])['id']).store
        self.store.add_watch(MASTER,'First cluster')
        self.store.add_watch(OTHER,'Second cluster')
        timestamp=int(time.time())
        for i,sender,recipient,amount in ((1,MASTER,RELAY,1.5),(2,RELAY,TARGET,1.499995)):
            self.store.ingest(MASTER,{'signature':f'test-funding-{i}','slot':100,'tx_index':i,'ts':timestamp},
                              [{'wallet':sender,'to':recipient,'amount_sol':amount,'ordinal':0}],[])
    
    def request(self,method,path,body=None,cookie=None,*,origin=None,csrf=True):
        headers={'Host':self.server.host}
        if cookie:headers['Cookie']=cookie
        if origin is not None:headers['Origin']=origin
        if body is not None:
            headers.update({'Content-Type':'application/json','Origin':origin or self.server.origin})
            if csrf:headers['X-ARES-UI']='1'
            body=json.dumps(body)
        with closing(http.client.HTTPConnection('127.0.0.1',self.server.server_address[1],timeout=10)) as conn:
            conn.request(method,path,body,headers)
            response=conn.getresponse()
            return response.status,json.loads(response.read()),response.getheader('Set-Cookie')

    def register(self,username):
        status,body,cookie=self.request('POST','/api/register',
                  {'username':username,'password':PASSWORD,'invite':INVITE})
        self.assertEqual(status,200)
        return cookie.split(';')[0]
    
    def get(self,path,params=None,cookie=None):
        return self.request('GET',path+('?' + urlencode(params) if params else ''),
                            cookie=cookie or self.c1)[:2]

    def post(self,action,payload,cookie=None):
        return self.request('POST','/api/collections/'+action,payload,cookie or self.c1)[:2]
    
    def test_auth_csrf_and_tenant_boundaries(self):
        for path in ('/api/investigation?address='+TARGET,'/api/cluster-history?master='+MASTER,'/api/collections'):
            self.assertEqual(self.request('GET',path)[0],401)
        self.assertEqual(self.request('POST','/api/collections/create',{'name':'bad'})[0],401)
        self.assertEqual(self.request('POST','/api/collections/create',{'name':'bad'},self.c1,csrf=False)[0],403)
        self.assertEqual(self.request('POST','/api/collections/create',{'name':'bad'},self.c1,origin='https://invalid.test')[0],403)
        self.assertEqual(self.request('GET','/api/collections',cookie=self.c1,origin='https://invalid.test')[0],403)
        self.assertEqual(self.get('/api/investigation',{'address':TARGET},self.c2)[1]['matches'],[])
        self.assertEqual(self.get('/api/cluster-history',{'master':MASTER},self.c2)[0],404)
        self.assertEqual(self.get('/api/cluster-history',{'master':RELAY})[0],404)
        self.assertEqual(self.request('POST','/api/logout',{},self.c2)[0],200)
        self.assertEqual(self.request('GET','/api/collections',cookie=self.c2)[0],401)
        self.no_rpc.assert_not_called()

    def test_launch_profile_http_isolation(self):
        from test_launch_profile import seed,ROOT,MINT
        seed(self.store)
        params={'master':ROOT,'mint':MINT}
        path='/api/launch-profile?'+urlencode(params)
        self.assertEqual(self.request('GET',path)[0],401)
        status,body=self.get('/api/launch-profile',params)
        self.assertEqual(status,200)
        self.assertEqual(body['master'],ROOT)
        self.assertEqual(len(body['buyers']),2)
        self.assertFalse(body['network_coverage_complete'])
        self.assertEqual(self.get('/api/launch-profile',params,self.c2)[0],404)
        self.assertEqual(self.get('/api/launch-profile',{'master':ROOT,'mint':'bad'})[0],400)
        self.assertEqual(self.request('GET',path+'&mint='+MINT,cookie=self.c1)[0],400)
        self.no_rpc.assert_not_called()

    def test_investigation_exact_path_boundaries_and_missing_evidence(self):
        status,body=self.get('/api/investigation',{'address':TARGET})
        self.assertEqual(status,200)
        self.assertTrue(body['local_only'])
        match=body['matches'][0]
        self.assertEqual((match['master'],match['depth'],match['confidence']),(MASTER,2,'weak'))
        self.assertEqual([(edge['sender'],edge['recipient'],edge['tx_index'],edge['amount_sol']) for edge in match['path']],
                         [(MASTER,RELAY,1,1.5),(RELAY,TARGET,2,1.499995)])
        self.assertFalse(match['evidence_missing'])
        self.assertEqual(self.get('/api/investigation',{'address':MASTER})[1]['matches'][0]['path'],[])
        self.assertTrue(self.get('/api/investigation',{'address':EXCHANGE})[1]['exchange'])
        self.assertTrue(self.get('/api/investigation',{'address':SERVICE})[1]['service'])
        self.assertEqual(self.get('/api/investigation',{'address':'invalid'})[0],400)
        with self.store.write() as db:
            db.execute("DELETE FROM funding_evidence WHERE master=? AND recipient=?",(MASTER,TARGET))
        match=self.get('/api/investigation',{'address':TARGET})[1]['matches'][0]
        self.assertTrue(match['evidence_missing'])
        self.assertEqual(match['confidence'],'unknown')
        self.assertIsNone(match['path'][-1]['amount_sol'])
        self.assertIsNone(match['path'][-1]['ts'])
        self.no_rpc.assert_not_called()

    def test_history_more_than_500_rows_same_second_order_and_snapshot(self):
        with self.store.write() as db:
            for i in range(525):
                self.store._emit(db,f'history-{i}','launch' if i%7==0 else 'sol',
                    {'signature':f'history-{i}','ts':100+i%3,'slot':200+i%4,'tx_index':i%11},
                    MASTER,{'wallet':MASTER,'to':TARGET,'amount_sol':.5,'ordinal':i%2},False)
        expected=self.store.rows("""SELECT id FROM signals WHERE master=? ORDER BY ts DESC,
                    coalesce(chain_slot,-1) DESC,coalesce(chain_tx_index,-1) DESC,coalesce(chain_ordinal,-1) DESC,id DESC""",(MASTER,))
        status,page=self.get('/api/cluster-history',{'master':MASTER,'limit':100})
        self.assertEqual(status,200)
        ids=[e['id'] for e in page['events']]
        self.assertEqual(len(ids),100)
        self.assertIn('evidence',page['events'][0])
        before=page['next_before']
        self.assertTrue(before)
        self.assertEqual(self.get('/api/cluster-history',{'master':MASTER,'kind':'sol','before':before})[0],400)
        with self.store.write() as db:
            self.store._emit(db,'midpage','sol',{'signature':'midpage','ts':1,'slot':10,'tx_index':0},
                             MASTER,{'wallet':MASTER,'to':TARGET,'amount_sol':1},False)
        while before:
            status,page=self.get('/api/cluster-history',{'master':MASTER,'limit':100,'before':before})
            self.assertEqual(status,200)
            ids.extend(e['id'] for e in page['events'])
            before=page['next_before']
        self.assertEqual(ids,[row['id'] for row in expected])
        self.assertEqual(len(ids),527)
        self.assertEqual(len(set(ids)),527)
        status,filtered=self.get('/api/cluster-history',{'master':MASTER,'kind':'launch','limit':100})
        self.assertEqual(status,200)
        self.assertEqual(len(filtered['events']),75)
        self.assertTrue(all(e['kind']=='launch' for e in filtered['events']))
        self.assertEqual(self.get('/api/cluster-history',{'master':MASTER,'limit':101})[0],400)
        self.assertEqual(self.get('/api/cluster-history',{'master':MASTER,'before':'garbage'})[0],400)
        self.assertEqual(self.request('GET','/api/cluster-history?master='+MASTER+'&limit=2&limit=3',cookie=self.c1)[0],400)
        self.no_rpc.assert_not_called()
    
    def test_history_correction_invalidates_cursor(self):
        page=self.get('/api/cluster-history',{'master':MASTER,'limit':1})[1]
        before=page['next_before']
        self.assertTrue(before)
        item=page['events'][0]
        with self.store.write() as db:
            db.execute("UPDATE signals SET chain_tx_index=999 WHERE id=?",(item['id'],))
        status,response=self.get('/api/cluster-history',{'master':MASTER,'before':before})
        self.assertEqual(status,409)
        self.assertIn('refresh',response['error'])
    
    def test_collections_persist_and_never_activate_watches(self):
        status,created=self.post('create',{'name':'Investigation "one"','notes':'first\nsecond'})
        self.assertEqual(status,200)
        cid=created['collections'][0]['id']
        self.assertEqual(self.get('/api/collections',cookie=self.c2)[1],{'collections':[]})
        self.assertEqual(self.post('add',{'id':cid,'address':TARGET,'label':'candidate','note':'evidence'},self.c2)[0],404)
        self.assertEqual(self.post('add',{'id':cid,'address':'invalid'})[0],400)
        self.assertEqual(self.post('add',{'id':cid,'address':TARGET,'label':'candidate','note':'evidence'})[0],200)
        status,edited=self.post('add',{'id':cid,'address':TARGET,'label':'revised','note':'updated'})
        self.assertEqual(status,200)
        self.assertEqual(edited['collections'][0]['entries'],[{'address':TARGET,'label':'revised','note':'updated'}])
        renamed=self.post('rename',{'id':cid,'name':'Renamed'})[1]['collections'][0]
        self.assertEqual((renamed['name'],renamed['notes']),('Renamed','first\nsecond'))
        self.assertEqual(self.post('rename',{'id':cid,'name':'x'*49})[0],400)
        self.assertEqual(self.post('create',{'name':''})[0],400)
        self.assertEqual(self.post('create',{'name':'invalid\u0000'})[0],400)
        watches=self.get('/api/state')[1]['watches']
        self.assertEqual({w['address'] for w in watches},{MASTER,OTHER})
        self.assertTrue(all(not w['active'] for w in watches))
        reopened=WatchStore(self.store.path)
        self.assertEqual(reopened.collections()['collections'][0]['entries'][0]['address'],TARGET)
        self.assertEqual(self.post('remove',{'id':cid,'address':TARGET})[1]['collections'][0]['entries'],[])
        self.assertEqual(self.post('delete',{'id':cid})[1],{'collections':[]})
        self.no_rpc.assert_not_called()
    
    def test_collection_caps_atomic_and_invalid_ids(self):
        cid=self.post('create',{'name':'Bounded'})[1]['collections'][0]['id']
        with self.store.write() as db:
            for char in ALPHABET[:50]:
                db.execute("INSERT INTO investigation_entries VALUES(?,?,?,?,?)",
                           (cid,'1'*31+char,'','',1))
        self.assertEqual(self.post('add',{'id':cid,'address':TARGET})[0],400)
        self.assertEqual(self.post('add',{'id':cid,'address':'1'*32,'label':'existing'})[0],200)
        self.assertEqual(self.post('delete',{'id':"x' OR 1=1"})[0],400)
        with self.store.write() as db:
            for i in range(19):
                db.execute("INSERT INTO investigation_collections VALUES(?,?,?,?)",(f'{i:032x}','bounded','',1))
        self.assertEqual(self.post('create',{'name':'Too many'})[0],400)
        self.assertEqual(len(self.get('/api/collections')[1]['collections']),20)


if __name__=='__main__':
    unittest.main()
