from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from web_runtime import Monitor, Rpc, RpcFailure
from web_store import WatchStore
from web_stream import subscription, transaction_hint


MASTER = 'watch-address'


class RpcFixture:
    urls = ('https://example.invalid/',)

    def __init__(self, history, block=None):
        self.history = history
        self.block = block or {}
        self.missing = set()
        self.requests = []

    def call(self, method, params):
        self.requests.append((method, params))
        if method == 'getSignaturesForAddress':
            options = params[1]
            before = options.get('before')
            start = next((i + 1 for i, row in enumerate(self.history)
                          if row['signature'] == before), 0)
            return self.history[start:start + options['limit']]
        if method == 'getTransaction':
            signature = params[0]
            if signature in self.missing:
                return None
            row = next(row for row in self.history if row['signature'] == signature)
            return {'slot': row['slot'], 'blockTime': row['blockTime']}
        if method == 'getBlock':
            return {'signatures': self.block.get(params[0], [row['signature'] for row in reversed(self.history) if row['slot']==params[0]])}
        raise AssertionError(method)


def entry(number, slot=None, failed=False):
    return {'signature': f'sig-{number}', 'slot': number if slot is None else slot,
            'err': 'InstructionError' if failed else None, 'blockTime': 100}


class IngestTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = WatchStore(Path(self.temp.name) / 'fixture.sqlite3')
        self.store.advance(MASTER, MASTER, 'sig-0')
        self.ingested = []

        def ingest(master, record, transfers, pump, *, telegram):
            self.ingested.append(record.copy())

        patcher = patch.object(self.store, 'ingest', side_effect=ingest)
        patcher.start()
        self.addCleanup(patcher.stop)
        chain = patch('web_runtime.read_transfers', return_value=[{'fixture': True}])
        chain.start()
        self.addCleanup(chain.stop)
        chain = patch('web_runtime.parse_pump', return_value=[])
        chain.start()
        self.addCleanup(chain.stop)

    def test_long_outage_resumes_paging_across_process_restart(self):
        rpc = RpcFixture([entry(i) for i in range(125, -1, -1)])
        monitor = Monitor(self.store, rpc, offline=True)
        self.assertEqual(monitor.poll_wallet(MASTER, MASTER), 'catching_up')
        self.assertEqual(self.ingested, [])
        self.assertEqual(self.store.cursor(MASTER, MASTER), 'sig-0')
        monitor = Monitor(self.store, rpc, offline=True)
        for _ in range(20):
            if monitor.poll_wallet(MASTER, MASTER) == 'running':
                break
        self.assertEqual(self.store.cursor(MASTER, MASTER), 'sig-125')
        self.assertEqual([r['signature'] for r in self.ingested],
                         [f'sig-{i}' for i in range(1,126)])
        boundaries = [params[1].get('before') for method, params in rpc.requests
                      if method == 'getSignaturesForAddress']
        self.assertEqual(boundaries, [None, 'sig-76', 'sig-26'])

    def test_gap_retains_checkpoint_and_recovers_oldest_first(self):
        rpc = RpcFixture([entry(3), entry(2)])
        monitor = Monitor(self.store, rpc, offline=True)
        self.assertEqual(monitor.poll_wallet(MASTER, MASTER), 'history_gap')
        self.assertEqual(self.store.cursor(MASTER, MASTER), 'sig-0')
        self.assertEqual(self.ingested, [])
        with self.store.write() as db:
            db.execute("UPDATE ingest_scan SET retry_at=0")
        rpc.history += [entry(1), entry(0)]
        self.assertEqual(monitor.poll_wallet(MASTER, MASTER), 'running')
        self.assertEqual([r['signature'] for r in self.ingested], ['sig-1','sig-2','sig-3'])

    def _funded_child(self, address='child', anchor='sig-1', slot=1):
        with self.store.write() as db:
            db.execute("INSERT INTO links(master,address,parent,depth,signature,slot,tx_index,ordinal) "
                       "VALUES(?,?,?,?,?,?,?,?)",(MASTER,address,MASTER,1,anchor,slot,0,0))

    def test_new_child_history_pages_to_funding_signature(self):
        self._funded_child()
        rpc=RpcFixture([entry(i) for i in range(120,-1,-1)])
        monitor=Monitor(self.store,rpc,offline=True)
        self.assertEqual(monitor.poll_wallet(MASTER,'child'),'catching_up')
        self.assertIsNone(self.store.cursor(MASTER,'child'))
        self.assertEqual(self.ingested,[])
        monitor=Monitor(self.store,rpc,offline=True)
        for _ in range(20):
            if monitor.poll_wallet(MASTER,'child')=='running':
                break
        self.assertEqual(self.store.cursor(MASTER,'child'),'sig-120')
        self.assertEqual([r['signature'] for r in self.ingested],[f'sig-{i}' for i in range(1,121)])

    def test_anchor_slot_reorders_and_keeps_later_signatures_after_anchor(self):
        self._funded_child(anchor='sig-5',slot=7)
        rpc=RpcFixture([entry(5,7),entry(4,7),entry(6,7),entry(0,6)],
                       block={7:['sig-4','sig-5','sig-6']})
        monitor=Monitor(self.store,rpc,offline=True)
        self.assertEqual(monitor.poll_wallet(MASTER,'child'),'running')
        self.assertEqual([(r['signature'],r.get('tx_index')) for r in self.ingested],
                         [('sig-5',1),('sig-6',2)])

    def test_anchor_gap_blocks_later_transactions_and_can_recover(self):
        self._funded_child(anchor='sig-1',slot=1)
        rpc=RpcFixture([entry(3),entry(2),entry(0)])
        monitor=Monitor(self.store,rpc,offline=True)
        self.assertEqual(monitor.poll_wallet(MASTER,'child'),'history_gap')
        self.assertIsNone(self.store.cursor(MASTER,'child'))
        self.assertFalse(self.ingested)
        with self.store.write() as db:
            db.execute('UPDATE ingest_scan SET retry_at=0')
        rpc.history=[entry(3),entry(2),entry(1),entry(0)]
        self.assertEqual(monitor.poll_wallet(MASTER,'child'),'running')
        self.assertEqual([r['signature'] for r in self.ingested],['sig-1','sig-2','sig-3'])

    def test_new_pool_anchors_to_migration_not_launch(self):
        with self.store.write() as db:
            db.execute("INSERT INTO launches(master,mint,creator,signature,ts,slot,ordinal,tx_index,pool,pool_signature,pool_slot,pool_tx_index,pool_ordinal) "
                       "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",(MASTER,'mint',MASTER,'sig-1',100,1,0,0,
                       'pool','sig-3',3,0,0))
        rpc=RpcFixture([entry(i) for i in range(15,-1,-1)])
        monitor=Monitor(self.store,rpc,offline=True)
        self.assertEqual(monitor.poll_wallet(MASTER,'pool'),'token_traffic_isolated')
        self.assertIsNone(self.store.cursor(MASTER,'pool'))
        self.assertEqual(self.ingested,[])
        self.assertEqual(rpc.requests,[])
        # The exact legacy migration checkpoint remains evidence, not the launch or a pool cursor.
        self.assertEqual(self.store.rows("SELECT pool_signature,pool_slot,pool_verified FROM launches WHERE master=?",(MASTER,)),
                         [dict(pool_signature='sig-3',pool_slot=3,pool_verified=0)])

    def test_exact_same_slot_order_and_failed_then_missing(self):
        rpc = RpcFixture([entry(2, 1), entry(1, 1), entry(3, 1, True), entry(0)],
                         block={1:['sig-2', 'unrelated', 'sig-3', 'sig-1']})
        rpc.missing.add('sig-1')
        monitor = Monitor(self.store, rpc, offline=True)
        self.assertEqual(monitor.poll_wallet(MASTER, MASTER), 'missing_transaction')
        self.assertEqual(self.store.cursor(MASTER, MASTER), 'sig-0')
        self.assertEqual([(r['signature'],r.get('tx_index')) for r in self.ingested], [('sig-2',0)])
        rpc.missing.clear()
        self.assertEqual(monitor.poll_wallet(MASTER, MASTER), 'running')
        self.assertEqual([(r['signature'],r.get('tx_index')) for r in self.ingested], [('sig-2',0),('sig-1',3)])
        self.assertEqual([method for method, _ in rpc.requests].count('getBlock'), 1)

    def test_missing_block_order_holds_checkpoint_then_recovers(self):
        rpc=RpcFixture([entry(1),entry(0)],block={1:[]})
        monitor=Monitor(self.store,rpc,offline=True)
        self.assertEqual(monitor.poll_wallet(MASTER,MASTER),'missing_transaction')
        self.assertEqual(self.store.cursor(MASTER,MASTER),'sig-0')
        self.assertFalse(self.ingested)
        rpc.block[1]=['external','sig-1']
        self.assertEqual(monitor.poll_wallet(MASTER,MASTER),'running')
        self.assertEqual(self.ingested[0]['tx_index'],1)

    def test_stream_dispatches_known_master_without_jumping_rpc_cursor(self):
        rpc = RpcFixture([entry(2), entry(0)], block={2:['other', 'sig-2']})
        monitor = Monitor(self.store, rpc, offline=True)

        class StreamFixture:
            status = 'connected'

            def take_pending(self, limit):
                return [('sig-2', {'slot': 2, 'blockTime': 100, 'transaction': {'message': {
                    'accountKeys': [{'pubkey': MASTER}],
                }}})]

        monitor.stream = StreamFixture()
        with patch('web_runtime.parse_pump', return_value=[
            {'kind':'launch'}, {'kind':'buy'}, {'kind':'sell'}, {'kind':'migration'}
        ]):
            monitor._ingest_stream([{'address': MASTER, 'active': True}])
        self.assertEqual(self.ingested, [
            {'signature':'sig-2','slot':2,'ts':100,'tx_index':1},
        ])
        self.assertEqual(self.store.ingest.call_args.args[3],
                         [{'kind':'launch'}])
        self.assertEqual(self.store.cursor(MASTER, MASTER), 'sig-0')

    def test_v1_rpc_options_and_unknown_version_retains_cursor(self):
        class VersionedRpc(RpcFixture):
            version=2
            def call(self,method,params):
                result=super().call(method,params)
                if method in ('getTransaction','getBlock'):
                    assert params[1]['maxSupportedTransactionVersion']==1
                if method=='getTransaction':
                    result['version']=self.version
                return result
        rpc=VersionedRpc([entry(1),entry(0)])
        monitor=Monitor(self.store,rpc,offline=True)
        with self.assertRaisesRegex(RpcFailure,'unsupported response version'):
            monitor.poll_wallet(MASTER,MASTER)
        self.assertEqual(self.store.cursor(MASTER,MASTER),'sig-0')
        self.assertEqual(self.ingested,[])
        rpc.version=1
        self.assertEqual(monitor.poll_wallet(MASTER,MASTER),'running')
        self.assertEqual(self.store.cursor(MASTER,MASTER),'sig-1')
        self.assertEqual(self.ingested[0]['tx_index'],0)

    def test_rpc_error_sanitized(self):
        from unittest.mock import MagicMock
        response=MagicMock()
        response.__enter__.return_value.read.return_value=b'{"error":{"code":-32015,"message":"private endpoint key"}}'
        rpc=Rpc(['https://example.invalid/?key=secret'])
        with patch('web_runtime._opener.open',return_value=response):
            with self.assertRaisesRegex(RpcFailure,r'^getTransaction: JSON-RPC -32015$'):
                rpc.call('getTransaction',[])

    def test_helius_hint_and_subscription_filter(self):
        request = subscription(['one','two'])
        self.assertEqual(request['params'][0]['accountInclude'], ['one','two'])
        self.assertEqual(request['params'][1]['commitment'], 'confirmed')
        self.assertEqual(request['params'][1]['maxSupportedTransactionVersion'],1)
        result = {'method':'transactionNotification','params':{'result':{
            'signature':'sig-1','slot':7, 'transaction':{
                'transaction':{'signatures':['sig-1']},'meta':{'err':None},'version':1}}}}
        signature, tx = transaction_hint(result)
        self.assertEqual((signature, tx['slot']), ('sig-1',7))
        self.assertEqual(tx['version'],1)
        result['params']['result']['transaction']['version']=2
        self.assertIsNone(transaction_hint(result))
        result['params']['result']['transaction']['version']=1
        result['params']['result']['signature'] = 'mismatched'
        self.assertIsNone(transaction_hint(result))


if __name__ == '__main__':
    unittest.main()
