import io
import unittest
from unittest.mock import patch
from urllib.error import HTTPError,URLError
from ares_beta import BetaRpc, configured_rpc_urls, PUBLIC_FALLBACK
from web_runtime import RpcFailure

A='https://one.invalid/?key=secretA';B='https://two.invalid/?key=secretB';C='https://reserve.invalid/'

class RotationTests(unittest.TestCase):
    def test_round_robin_primary_only(self):
        rpc=BetaRpc([A,B],fallback=[C]);calls=[]
        with patch.object(rpc,'_request',side_effect=lambda u,*a:(calls.append(u),{} )[1]),patch('web_runtime.time.sleep'):
            for _ in range(4):self.assertEqual(rpc.call('getTransaction',[]),{})
        self.assertEqual(calls,[A,B,A,B])
    def test_failover_cooldown_and_retry_after(self):
        rpc=BetaRpc([A,B],fallback=[C]);calls=[]
        def request(url,*args):
            calls.append(url)
            if url==A:raise HTTPError(url,429,'secret error',{'Retry-After':'60'},io.BytesIO(b''))
            if url==B:raise URLError('secret query')
            return {'ok':True}
        with patch.object(rpc,'_request',side_effect=request),patch('web_runtime.time.sleep'):
            self.assertEqual(rpc.call('getTransaction',[]),{'ok':True})
            self.assertEqual(rpc.call('getBlock',[]),{'ok':True})
        self.assertEqual(calls,[A,B,C,C]);self.assertGreater(rpc.cooldown[A],rpc.cooldown[B])
    def test_same_host_limit_not_evaded_using_extra_key(self):
        second=A+'2';rpc=BetaRpc([A,second],fallback=[C]);calls=[]
        def request(url,*args):
            calls.append(url)
            if url==A:raise HTTPError(url,429,'rate limited',{'Retry-After':'60'},io.BytesIO(b''))
            return {'ok':True}
        with patch.object(rpc,'_request',side_effect=request),patch('web_runtime.time.sleep'):
            rpc.call('getTransaction',[])
        self.assertEqual(calls,[A,C]);self.assertIn(second,rpc.cooldown)
    def test_null_lookups_and_sanitized_all_failure(self):
        rpc=BetaRpc([A,B],fallback=[C]);calls=[]
        def request(url,*args):
            calls.append(url)
            if url==A:return None
            if url==B:raise URLError('secret credentials')
            return {'blockTime':100}
        with patch.object(rpc,'_request',side_effect=request),patch('web_runtime.time.sleep'):
            self.assertEqual(rpc.call('getTransaction',[]),{'blockTime':100})
        self.assertEqual(calls,[A,B,C])
        rpc=BetaRpc([A,B],fallback=[C])
        with patch.object(rpc,'_request',side_effect=URLError('secret credentials')),patch('web_runtime.time.sleep'):
            with self.assertRaisesRegex(RpcFailure,r'^getTransaction: transport or response error$'):rpc.call('getTransaction',[])
    def test_env_config(self):
        primary,reserve=configured_rpc_urls({'HELIUS_API_KEYS':'test-one,test-two'})
        self.assertEqual(len(primary),2);self.assertEqual(reserve,[PUBLIC_FALLBACK]);self.assertEqual(configured_rpc_urls({}),([],[PUBLIC_FALLBACK]))
        self.assertEqual(configured_rpc_urls({'ARES_RPC_URLS':A+','+B})[0],[A,B])

    def test_poll_retains_cursor_on_total_failure_and_replays_once(self):
        import tempfile,json,time
        from pathlib import Path
        from web_store import WatchStore
        from web_runtime import Monitor
        from test_catfi_regression import MASTER, FUNDING_TX, FIXTURES
        row=json.loads((FIXTURES/(FUNDING_TX+'.json')).read_text(encoding='utf-8'));tx=row['transaction']
        signature=FUNDING_TX;stamp=tx['blockTime'];slot=tx['slot'];old='old-checkpoint'
        rpc=BetaRpc([A,B],fallback=[C]);fail=True
        def request(url,method,params):
            if method=='getSignaturesForAddress':return [{'signature':signature,'slot':slot,'err':None,'blockTime':stamp},{'signature':old,'slot':slot-1,'err':None,'blockTime':stamp-1}]
            if method=='getTransaction':
                if fail:raise URLError('secret')
                return tx
            if method=='getBlock':return {'signatures':[signature]}
            raise AssertionError(method)
        with tempfile.TemporaryDirectory() as folder,patch.object(rpc,'_request',side_effect=request),patch('web_runtime.time.sleep'):
            store=WatchStore(Path(folder)/'temp.sqlite3');store.add_watch(MASTER,'test');store.advance(MASTER,MASTER,old)
            monitor=Monitor(store,rpc,offline=True)
            with self.assertRaises(RpcFailure):monitor.poll_wallet(MASTER,MASTER)
            self.assertEqual(store.cursor(MASTER,MASTER),old)
            fail=False;rpc.cooldown.clear()
            self.assertEqual(monitor.poll_wallet(MASTER,MASTER),'running')
            self.assertEqual(store.cursor(MASTER,MASTER),signature)
            count=store.state(0)['metrics']['signals'];self.assertGreater(count,0)
            self.assertEqual(Monitor(store,rpc,offline=True).poll_wallet(MASTER,MASTER),'running')
            self.assertEqual(store.state(0)['metrics']['signals'],count)

    def test_external_local_config(self):
        import tempfile,json
        from pathlib import Path
        with tempfile.TemporaryDirectory() as folder:
            file=Path(folder)/'rpc.json';file.write_text(json.dumps({'helius_api_keys':['fixture-a','fixture-b']}),encoding='utf-8')
            primary,reserve=configured_rpc_urls({'ARES_RPC_CONFIG':str(file)})
            self.assertEqual(len(primary),2);self.assertEqual(reserve,[PUBLIC_FALLBACK])
            file.write_text('broken secret string',encoding='utf-8')
            with self.assertRaisesRegex(ValueError,'Invalid local RPC configuration'):configured_rpc_urls({'ARES_RPC_CONFIG':str(file)})

    def test_setup_writes_only_external_private_config(self):
        import tempfile,json
        from pathlib import Path
        from configure_rpc_local import save_keys
        with tempfile.TemporaryDirectory() as folder:
            file=Path(folder)/'ARES'/'rpc.json';keys=['fixture-key-one-0000','fixture-key-two-0000']
            save_keys(file,keys);self.assertEqual(json.loads(file.read_text())['helius_api_keys'],keys)
            with self.assertRaises(ValueError):save_keys(file,[keys[0],keys[0]])
            self.assertEqual(list(file.parent.iterdir()),[file])
