import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError

from web_runtime import Monitor, Rpc
from web_store import WatchStore

MASTER='watch-address'
HELIUS='https://mainnet.helius-rpc.com/?api-key=fixture'
RESERVE='https://public.invalid/'

def full_tx(n, *, slot=None, index=2, stamp=100):
    return {'version':0,'slot':n if slot is None else slot,'blockTime':stamp,
            'transactionIndex':index,'transaction':{'signatures':[f'sig-{n}']},
            'meta':{'err':None}}

class RecoveryTest(unittest.TestCase):
    def setUp(self):
        self.folder=tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.store=WatchStore(Path(self.folder.name)/'test.sqlite3')
        self.rpc=Rpc([HELIUS],fallback=[RESERVE])
        self.monitor=Monitor(self.store,self.rpc,offline=True)
        self.store.advance(MASTER,MASTER,'sig-0')

    def backlog(self,n):
        with self.store.write() as db:
            db.execute("INSERT INTO ingest_scan(master,address,checkpoint,newest,phase) VALUES(?,?,?,?,?)",
                (MASTER,MASTER,'sig-0',f'sig-{n}','drain'))
            db.executemany("INSERT INTO ingest_backlog(master,address,signature,slot,seq,failed,block_time) VALUES(?,?,?,?,?,?,?)",
                [(MASTER,MASTER,f'sig-{i}',i,n-i,0,100) for i in range(1,n+1)])

    def test_dense_recovery_hydrates_exact_order_and_keeps_cursor(self):
        self.backlog(20)
        read=[]
        def request(url,method,params):
            read.append((url,method,params))
            if method=='getTransactionsForAddress':
                self.assertEqual(params[1]['filters']['slot'],{'gte':1,'lte':20})
                self.assertEqual(params[1]['commitment'],'finalized')
                self.assertEqual(params[1]['filters']['tokenAccounts'],'none')
                return {'data':[full_tx(i) for i in range(1,21)],'paginationToken':None}
            raise AssertionError(method)
        ingested=[]
        with patch.object(self.rpc,'_request',side_effect=request),patch('web_runtime.read_transfers',return_value=[{}]),patch('web_runtime.parse_pump',return_value=[]),patch.object(self.store,'ingest',side_effect=lambda master,record,*a,**kw:ingested.append(record)):
            self.assertEqual(self.monitor.poll_wallet(MASTER,MASTER),'catching_up')
            self.assertEqual(self.store.cursor(MASTER,MASTER),'sig-0')
            for _ in range(3):
                if self.monitor.poll_wallet(MASTER,MASTER)=='running':
                    break
        self.assertEqual(self.store.cursor(MASTER,MASTER),'sig-20')
        self.assertEqual([(r['signature'],r['tx_index']) for r in ingested],[(f'sig-{i}',2) for i in range(1,21)])
        self.assertEqual(len(read),1)
        self.assertEqual(self.monitor.history_stats['estimated_credits'],10)
        self.assertEqual(self.monitor.history_stats['matched'],20)

    def test_same_slot_anchor_bulk_preserves_chain_order(self):
        child='child-address'
        with self.store.write() as db:
            db.execute("INSERT INTO links(master,address,parent,depth,signature,slot,tx_index,ordinal) VALUES(?,?,?,?,?,?,?,?)",
                       (MASTER,child,MASTER,1,'sig-5',7,5,0))
            db.execute("INSERT INTO ingest_scan(master,address,checkpoint,newest,phase,initial_anchor,anchor_slot,anchor_seen) VALUES(?,?,?,?,?,?,?,?)",
                       (MASTER,child,'sig-5','sig-14','drain',1,7,1))
            db.executemany("INSERT INTO ingest_backlog(master,address,signature,slot,seq,failed,block_time) VALUES(?,?,?,?,?,?,?)",
                [(MASTER,child,f'sig-{i}',7,i,0,100) for i in range(4,15)])
        ingested=[]
        with patch.object(self.rpc,'_request',return_value={'data':[full_tx(i,slot=7,index=i) for i in reversed(range(4,15))]}),patch('web_runtime.read_transfers',return_value=[{}]),patch('web_runtime.parse_pump',return_value=[]),patch.object(self.store,'ingest',side_effect=lambda master,record,*a,**kw:ingested.append(record)):
            for _ in range(3):
                if self.monitor.poll_wallet(MASTER,child)=='running':
                    break
        self.assertEqual(self.store.cursor(MASTER,child),'sig-14')
        self.assertEqual([(r['signature'],r['tx_index']) for r in ingested],[(f'sig-{i}',i) for i in range(5,15)])

    def test_partial_and_overlap_do_not_modify_cursor(self):
        self.backlog(15)
        with patch.object(self.rpc,'_request',return_value={'data':[full_tx(1),full_tx(1),full_tx(2)],'paginationToken':'2:2'}):
            self.monitor._prefetch_backlog(MASTER,MASTER)
        self.assertEqual(set(self.monitor.cache),{'sig-1','sig-2'})
        self.assertEqual(self.monitor.history_stats['fallbacks'],1)
        self.assertEqual(self.store.cursor(MASTER,MASTER),'sig-0')
        self.assertEqual(self.store.rows("SELECT COUNT(*) AS n FROM ingest_backlog")[0]['n'],15)

    def test_conflicting_index_or_slot_discarded(self):
        self.backlog(15)
        bad=full_tx(3,slot=1)
        with patch.object(self.rpc,'_request',return_value={'data':[full_tx(1),bad]}):
            self.monitor._prefetch_backlog(MASTER,MASTER)
        self.assertFalse(self.monitor.cache)
        self.assertEqual(self.store.cursor(MASTER,MASTER),'sig-0')

    def test_quiet_backlog_uses_no_bulk_request(self):
        self.backlog(4)
        with patch.object(self.rpc,'_request') as request:
            self.monitor._prefetch_backlog(MASTER,MASTER)
        request.assert_not_called()

    def test_429_cools_helius_host_and_preserves_standard_fallback(self):
        self.backlog(15)
        calls=[]
        def request(url,method,params):
            calls.append((url,method))
            if url==HELIUS:
                raise HTTPError(url,429,'rate limit',{'Retry-After':'60'},io.BytesIO(b''))
            return {'slot':1}
        with patch.object(self.rpc,'_request',side_effect=request),patch('web_runtime.time.sleep'):
            self.monitor._prefetch_backlog(MASTER,MASTER)
            self.assertEqual(self.rpc.call('getTransaction',['sig-1']),{'slot':1})
        self.assertEqual(calls,[(HELIUS,'getTransactionsForAddress'),(RESERVE,'getTransaction')])
        self.assertEqual(self.store.cursor(MASTER,MASTER),'sig-0')

    def test_non_helius_provider_never_receives_proprietary_method(self):
        rpc=Rpc([RESERVE])
        with patch.object(rpc,'_request') as request:
            self.assertIsNone(rpc.helius_history(MASTER,1,100))
        request.assert_not_called()

    def test_fresh_and_historical_have_reserved_slots(self):
        children=['a','b','c','d','e','f']
        with self.store.write() as db:
            db.executemany("INSERT INTO ingest_scan(master,address,phase) VALUES(?,?,?)",
                           [(MASTER,a,'drain') for a in ('d','e','f')])
        first=self.monitor._poll_candidates(MASTER,children)
        second=self.monitor._poll_candidates(MASTER,children)
        self.assertEqual(first,[('a',8),('b',8),('d',2),('e',2)])
        self.assertEqual(second,[('c',8),('a',8),('f',2),('d',2)])

if __name__=='__main__':
    unittest.main()
