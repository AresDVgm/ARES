from test_registry_helpers import fixture_registry
import http.client
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import time
import unittest

from ares_web import PasswordGate, WebServer
from web_store import WatchStore
from web_runtime import Monitor,Rpc

A='So11111111111111111111111111111111111111112'
B='11111111111111111111111111111111'
C='Vote111111111111111111111111111111111111111'
M='TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA'
POOL='ComputeBudget111111111111111111111111111111'
OTHER_POOL='SysvarC1ock11111111111111111111111111111111'


def tx(slot,signature=None,ts=None,tx_index=None):
    return {'slot':slot,'ts':int(time.time()) if ts is None else ts,'signature':signature or 'sig'+str(slot),'tx_index':tx_index}


def trade(kind,venue='pump.fun',pool=None,wallet=None,ordinal=0):
    if wallet is None: wallet=A if kind=='launch' else B
    return dict(kind=kind,venue=venue,pool=pool,wallet=wallet,ordinal=ordinal,mint=M,
                amount_sol=None,quantity=9007199254740993123 if kind in ('buy','sell') else None,decimals=6)


class WebStoreTests(unittest.TestCase):
    def setUp(self):
        fixture_registry(self)
        self.temp=tempfile.TemporaryDirectory()
        self.path=Path(self.temp.name)/'new.sqlite3'
        self.addCleanup(self.temp.cleanup)
        self.store=WatchStore(self.path)
        self.store.add_watch(A,'Relay')
        self.store.add_watch(C,'Independent')

    def test_create_buy_sell_only_same_network_and_known_pool(self):
        transfer={'wallet':A,'to':B,'amount_sol':3.5,'ordinal':0}
        self.assertEqual(self.store.ingest(A,tx(1),[transfer],[]),1)
        self.assertEqual(self.store.matches(B)[0]['signature'],'sig1')
        self.assertEqual(self.store.ingest(C,tx(1),[transfer],[]),0)
        self.assertEqual(self.store.ingest(A,tx(10),[],[trade('launch')]),1)
        self.assertEqual(self.store.ingest(A,tx(11),[],[trade('buy',wallet=C)]),0)
        self.assertEqual(self.store.ingest(A,tx(12),[],[trade('buy')]),1)
        self.assertEqual(self.store.ingest(A,tx(13),[],[trade('buy')]),0)
        self.assertEqual(self.store.ingest(A,tx(14),[],[trade('sell','PumpSwap',OTHER_POOL)]),0)
        self.assertEqual(self.store.ingest(A,tx(15),[],[trade('migration',pool=POOL)]),0)
        self.assertEqual(self.store.ingest(A,tx(16),[],[trade('sell','PumpSwap',OTHER_POOL)]),0)
        self.assertEqual(self.store.ingest(A,tx(17),[],[trade('sell','PumpSwap',POOL)]),1)
        self.assertEqual(self.store.ingest(A,tx(17),[],[trade('sell','PumpSwap',POOL)]),0)
        reopened=WatchStore(self.path)
        self.assertEqual(reopened.ingest(A,tx(18),[],[trade('sell','PumpSwap',POOL)]),0)
        state=reopened.state(0)
        self.assertEqual([e['kind'] for e in state['events']],['sell','buy','launch','sol'])
        self.assertEqual(state['events'][0]['quantity'],'9007199254740993123')
        self.assertEqual(state['events'][0]['mint'],M)
        self.assertIsNone(state['events'][-1]['mint'])
        self.assertEqual(state['tokens'][0]['pool'],POOL)

    def test_buys_are_not_lost_before_launch_is_processed(self):
        self.store.ingest(A,tx(1),[{'wallet':A,'to':B,'amount_sol':1,'ordinal':0}],[])
        self.store.ingest(A,tx(14),[],[trade('buy')])
        self.assertEqual(self.store.ingest(A,tx(12),[],[trade('launch')]),2)
        self.assertEqual(self.store.state(0)['events'][0]['kind'],'buy')

    def test_telegram_does_not_gate_browser_and_no_ambiguous_retry(self):
        self.store.ingest(A,tx(1),[{'wallet':A,'to':B,'amount_sol':1,'ordinal':0}],[],telegram=True)
        self.store.ingest(A,tx(2),[],[trade('launch')],telegram=True)
        event=self.store.state(0)['events'][0]
        self.assertEqual(event['telegram'],'pending')
        self.assertEqual(event['live'],1)
        claim=self.store.claim_telegram()
        self.assertEqual(claim['id'],event['id'])
        self.assertIsNone(self.store.claim_telegram())
        reopened=WatchStore(self.path)
        self.assertEqual(reopened.state(0)['delivery'][str(event['id'])],'unknown')
        self.assertIsNone(reopened.claim_telegram())
        self.store.ingest(A,tx(3,ts=int(time.time())-3600),[{'wallet':A,'to':B,'amount_sol':1,'ordinal':0}],[])
        self.assertEqual(self.store.state(0)['events'][0]['live'],0)

    def test_known_other_master_is_not_merged(self):
        n=self.store.ingest(A,tx(4),[{'wallet':A,'to':C,'amount_sol':1,'ordinal':0}],[])
        self.assertEqual(n,0)
        self.assertEqual([x['master'] for x in self.store.matches(C)],[C])

    def test_readonly_import_only_master_registry(self):
        p=Path(self.temp.name)/'old.db'
        with closing(sqlite3.connect(p)) as old,old:
            old.execute('CREATE TABLE operators(id,master_wallet,label,active)')
            old.execute('INSERT INTO operators VALUES(1,?,?,1)',(B,'Imported'))
        bytes_before=p.read_bytes()
        from web_chain import valid_address
        self.assertEqual(self.store.import_watches(p,valid_address),1)
        self.assertEqual(self.store.import_watches(p,valid_address),0)
        self.assertEqual(p.read_bytes(),bytes_before)
        self.assertEqual(self.store.rows('SELECT active FROM watches WHERE address=?',(B,))[0]['active'],0)

    def test_cursor_survives_restart(self):
        self.store.advance(A,B,'signature')
        self.assertEqual(WatchStore(self.path).cursor(A,B),'signature')

    def test_exact_same_slot_order_and_late_rpc_enrichment(self):
        self.store.ingest(A,tx(7,'fund',tx_index=1),[{'wallet':A,'to':B,'amount_sol':1,'ordinal':0}],[])
        self.store.ingest(A,tx(7,'launch',tx_index=4),[],[trade('launch')])
        self.assertEqual(self.store.ingest(A,tx(7,'too-early',tx_index=3),[],[trade('buy')]),0)
        self.assertEqual(self.store.ingest(A,tx(7,'buy'),[],[trade('buy')]),0)
        self.assertEqual(self.store.ingest(A,tx(7,'buy',tx_index=9),[],[trade('buy')]),1)
        self.assertEqual(self.store.ingest(A,tx(7,'buy',tx_index=9),[],[trade('buy')]),0)
        self.assertEqual([r['signature'] for r in self.store.state(0)['events'] if r['kind']=='buy'],['buy'])

    def test_weak_trade_is_visible_without_telegram_then_repeat_funding_corroborates(self):
        link={'wallet':A,'to':B,'amount_sol':1,'ordinal':0}
        self.store.ingest(A,tx(1),[link],[])
        self.store.ingest(A,tx(2),[],[trade('launch')],telegram=True)
        self.store.ingest(A,tx(3),[],[trade('buy')],telegram=True)
        e=self.store.state(0)['events'][0]
        self.assertEqual((e['kind'],e['confidence'],e['telegram'],e['evidence_count']),('buy','weak','filtered',1))
        self.assertEqual(self.store.ingest(A,tx(1),[link],[]),0)
        self.assertEqual(self.store.matches(B)[0]['confidence'],'weak')
        self.store.ingest(A,tx(4),[link],[])
        self.assertEqual(self.store.matches(B)[0]['confidence'],'corroborated')
        self.store.ingest(A,tx(5),[],[trade('sell')],telegram=True)
        e=self.store.state(0)['events'][0]
        self.assertEqual((e['kind'],e['confidence'],e['telegram'],e['evidence_count']),('sell','corroborated','pending',2))
        self.assertEqual(next(row for row in self.store.state(0)['events'] if row['kind']=='buy')['confidence'],'weak')

    def test_blocklisted_services_do_not_become_cluster_members(self):
        self.store.excluded.add(B)
        self.assertEqual(self.store.ingest(A,tx(1),[{'wallet':A,'to':B,'amount_sol':1,'ordinal':0}],[]),0)
        self.assertFalse(self.store.matches(B))

    def test_distribution_groups_distinct_recipients_and_keeps_raw_history_quiet(self):
        now=int(time.time())-17
        for i,(target,amount) in enumerate([(B,1),(M,2),(POOL,3),(B,4),(OTHER_POOL,.00009)]):
            self.store.ingest(A,tx(i+1,ts=now+i),[{'wallet':A,'to':target,'amount_sol':amount,'ordinal':0}],[],telegram=True)
        self.assertEqual(self.store.flush_distributions(now=now+14,telegram=True),0)
        self.assertEqual(self.store.flush_distributions(now=now+15,telegram=True),1)
        self.assertEqual(self.store.flush_distributions(now=now+60,telegram=True),0)
        state=self.store.state(0)
        event=state['events'][0]
        self.assertEqual((event['kind'],event['amount_sol'],event['recipient_count'],event['transfer_count']),
                         ('distribution',10,3,4))
        self.assertEqual(self.store.claim_telegram()['kind'],'distribution')
        self.assertEqual(len([r for r in state['events'] if r['kind']=='sol' and not r['live']]),5)



class WebApiTests(unittest.TestCase):
    def setUp(self):
        fixture_registry(self)
        self.tmp=tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        folder=Path(self.tmp.name)
        store=WatchStore(folder/'web.sqlite3')
        auth=PasswordGate.create(folder/'auth','no-real-secret-only-for-test')
        self.monitor=Monitor(store,Rpc([]),offline=True)
        self.server=WebServer(('127.0.0.1',0),auth,self.monitor,Path(__file__).with_name('web.html'))
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True)
        self.thread.start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)
        self.cookie=''

    def request(self,method,path,body=None,patch=None):
        headers={'Host':self.server.host}
        if self.cookie:
            headers['Cookie']=self.cookie
        if body is not None:
            headers.update({'Content-Type':'application/json','X-ARES-UI':'1','Origin':self.server.origin})
            body=json.dumps(body)
        headers.update(patch or {})
        with closing(http.client.HTTPConnection('127.0.0.1',self.server.server_address[1],timeout=5)) as conn:
            conn.request(method,path,body,headers)
            response=conn.getresponse()
            raw=response.read()
            cookie=response.getheader('Set-Cookie')
            if cookie is not None:
                self.cookie=cookie.split(';')[0]
            return response.status,json.loads(raw) if response.getheader('Content-Type').startswith('application/json') else raw

    def test_csp_hash_matches_browser_newline_normalization(self):
        import hashlib,base64,re
        scripts=re.findall(rb'<script>([\s\S]+?)</script>',self.server.page)
        for script in scripts:
            expected="'sha256-"+base64.b64encode(hashlib.sha256(script.replace(b'\r\n',b'\n').replace(b'\r',b'\n')).digest()).decode('ascii')+"'"
            self.assertIn(expected,self.server.script_policy)

    def test_exchange_check_and_manual_watch_rejection(self):
        self.assertEqual(self.request('POST','/api/login',{'username':'admin','password':'no-real-secret-only-for-test'})[0],200)
        cex='cGfHiC6Kgg3FpFZvgwGcswsCRtp4aBP2fzuXRQPizuN'
        status,result=self.request('POST','/api/check',{'address':cex,'trace':True})
        self.assertEqual(status,200)
        self.assertEqual(result['exchange']['exchange'],'Test exchange A')
        self.assertEqual(result['trace_status'],'exchange_boundary')
        self.assertEqual(self.request('POST','/api/wallets',{'address':cex,'label':'Not allowed'})[0],400)
        self.assertEqual(self.request('GET','/api/state?after=0')[1]['metrics']['clusters'],0)

    def test_session_and_protected_actions(self):
        self.assertEqual(self.request('GET','/api/state')[0],401)
        self.assertEqual(self.request('GET','/',patch={'Host':'test.invalid'})[0],403)
        self.assertEqual(self.request('POST','/api/login',{},patch={'Origin':'https://example.com'})[0],403)
        self.assertEqual(self.request('POST','/api/login',{'username':'admin','password':'wrong'})[0],401)
        self.assertEqual(self.request('POST','/api/login',{'username':'admin','password':'no-real-secret-only-for-test'})[0],200)
        self.assertEqual(self.request('POST','/api/wallets',{'address':'test','label':'bad'})[0],400)
        self.assertEqual(self.request('POST','/api/wallets',{'address':A,'label':'Relay / evidence'})[0],200)
        self.assertEqual(self.request('POST','/api/wallets/start',{'address':A})[0],400)
        self.assertEqual(self.request('POST','/api/check',{'address':A,'trace':True})[1]['trace_status'],'rpc_unavailable')
        self.assertEqual(self.request('POST','/api/check',{'address':A,'trace':False})[1]['matches'][0]['role'],'master')
        self.assertEqual(self.request('GET','/api/state?after=0')[1]['metrics']['clusters'],1)
        self.assertEqual(self.request('POST','/api/logout',{})[0],200)
        self.assertEqual(self.request('GET','/api/state')[0],401)


if __name__=='__main__':
    unittest.main()
