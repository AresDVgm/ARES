
import json
from pathlib import Path
import queue
import struct
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

from web_chain import PUMP, PUMP_SWAP, SYSTEM, _b58, parse_pump
from web_runtime import Monitor, RpcFailure
from web_store import WatchStore
from web_stream import PriorityInbox, is_pump_transaction
from web_yellowstone import YellowstoneFeed, _instruction, base58, decode_update

from test_yellowstone_hybrid import ROOT, CHILD, envelope, storage


def hint(program):
    return {'transaction':{'message':{'accountKeys':[{'pubkey':program}]}}}


class PriorityQueueTests(unittest.TestCase):
    def test_pump_reservation_and_fair_service(self):
        inbox=PriorityInbox(8)
        for i in range(6):
            inbox.put_nowait((f'ordinary-{i}',hint(SYSTEM)))
        with self.assertRaises(queue.Full):
            inbox.put_nowait(('ordinary-overflow',hint(SYSTEM)))
        self.assertTrue(inbox.put_nowait(('pump-1',hint(PUMP))))
        self.assertTrue(inbox.put_nowait(('pump-2',hint(PUMP_SWAP))))
        self.assertFalse(inbox.put_nowait(('pump-2',hint(PUMP_SWAP))))
        self.assertEqual(inbox.qsize(),8)
        with self.assertRaises(queue.Full):
            inbox.put_nowait(('pump-overflow',hint(PUMP)))
        self.assertEqual([sig for sig,_ in inbox.take(4)],
                         ['pump-1','pump-2','ordinary-0','ordinary-1'])
        self.assertEqual(inbox.qsize(),4)

    def test_funding_capacity_survives_pump_flood(self):
        inbox=PriorityInbox(8)
        for i in range(6):
            inbox.put_nowait((f'pump-{i}',hint(PUMP)))
        with self.assertRaises(queue.Full):
            inbox.put_nowait(('pump-overflow',hint(PUMP)))
        inbox.put_nowait(('fund-0',hint(SYSTEM)))
        inbox.put_nowait(('fund-1',hint(SYSTEM)))
        self.assertEqual([sig for sig,_ in inbox.take(4)],['pump-0','pump-1','pump-2','fund-0'])

    def test_priority_cannot_starve_funding(self):
        inbox=PriorityInbox(64)
        for i in range(6):
            inbox.put_nowait((f'fund-{i}',hint(SYSTEM)))
        for i in range(18):
            inbox.put_nowait((f'pump-{i}',hint(PUMP)))
        order=[sig for sig,_ in inbox.take(64)]
        self.assertEqual(order[3::4],[f'fund-{i}' for i in range(6)])
        self.assertEqual([sig for sig in order if sig.startswith('pump')],[f'pump-{i}' for i in range(18)])

    def test_archived_public_transactions_priority_and_completeness(self):
        archive=Path(__file__).parent/'fixtures'/'independent'
        if not archive.is_dir():
            self.skipTest('Historical case archive unavailable')
        transactions=[]
        for path in sorted(archive.glob('*.json')):
            payload=json.loads(path.read_text(encoding='utf-8-sig'))
            tx=payload.get('result',payload)
            if not isinstance(tx,dict) or 'transaction' not in tx:
                continue
            transactions.append((path.stem,tx))
        self.assertGreaterEqual(len(transactions),50)
        # Compare arrival order against the same batch, not a network latency estimate.
        ordinary=[pair for pair in transactions if not is_pump_transaction(pair[1])]
        pump=[pair for pair in transactions if any(ev['kind'] in ('launch','buy') for ev in parse_pump(pair[1]))]
        self.assertGreater(len(pump),3)
        relevant={sig for sig,_ in pump}
        arrival=ordinary+[pair for pair in transactions if is_pump_transaction(pair[1])]
        self.assertEqual(len(arrival),len(transactions))
        inbox=PriorityInbox(128)
        for pair in arrival:
            inbox.put_nowait(pair)
        selected=inbox.take(128)
        self.assertCountEqual([sig for sig,_ in selected],[sig for sig,_ in arrival])
        self.assertLess(sum(i for i,(sig,_) in enumerate(selected) if sig in relevant),
                        sum(i for i,(sig,_) in enumerate(arrival) if sig in relevant))
        self.assertTrue(any(sig in relevant for sig,_ in selected[:4]))


class PriorityRuntimeTests(unittest.TestCase):
    def setUp(self):
        folder=tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.store=WatchStore(Path(folder.name)/'test.sqlite')
        self.rpc=Mock()
        self.rpc.urls=['mock']
        self.monitor=Monitor(self.store,self.rpc,offline=True)
        self.addCleanup(self.monitor.close)

    def test_urgent_poll_reserves_fair_slot(self):
        addresses=list('abcdefgh')
        with self.store.write() as db:
            db.executemany("INSERT INTO ingest_scan(master,address,phase) VALUES(?,?,?)",
                            [(ROOT,a,'drain') for a in 'efgh'])
        self.monitor._mark_urgent(ROOT,{'d','h','unrelated'})
        rounds=[self.monitor._poll_candidates(ROOT,addresses) for _ in range(4)]
        self.assertIn(('d',8),rounds[0])
        self.assertIn(('h',2),rounds[0])
        self.assertEqual(set(address for selected in rounds for address,_ in selected),set(addresses))

    def test_ranked_link_gets_slot_but_evidence_only_is_not_subscribed(self):
        self.store.add_watch(ROOT,'Test')
        self.store.toggle(ROOT,True)
        priorities=[{'address':'d','active':True,'priority':9},{'address':'x','active':False,'priority':999},
                    {'address':ROOT,'active':True,'priority':100}]
        with patch.object(self.store,'monitor_priorities',return_value=priorities,create=True):
            with patch.object(self.store,'known_wallets',return_value=[ROOT,'a','b','c','d']):
                self.assertEqual(self.monitor.stream_wallets(),(ROOT,'d','a','b','c'))
            turns=[self.monitor._poll_candidates(ROOT,list('abcdefgh')) for _ in range(3)]
        self.assertIn(('d',8),turns[0])
        self.assertEqual(set(address for selected in turns for address,_ in selected),set('abcdefgh'))
        self.assertNotIn('x',[address for selected in turns for address,_ in selected])

    def test_same_slot_block_time_cached_but_not_null(self):
        self.rpc.call.side_effect=[None,1234]
        self.assertIsNone(self.monitor._block_time(10))
        self.assertEqual(self.monitor._block_time(10),1234)
        self.assertEqual(self.monitor._block_time(10),1234)
        self.assertEqual(self.rpc.call.call_count,2)

    def test_address_failure_does_not_change_cursor_or_block_neighbor(self):
        self.store.advance(ROOT,ROOT,'old')
        def poll(master,address,*,budget):
            if address==ROOT:
                raise RpcFailure('getTransaction: HTTP 429')
            return 'running'
        with patch.object(self.monitor,'poll_wallet',side_effect=poll):
            self.monitor._poll_address(ROOT,ROOT,2)
            self.monitor._poll_address(ROOT,CHILD,8)
        self.assertEqual(self.store.cursor(ROOT,ROOT),'old')
        self.assertEqual(self.monitor.address_status[(ROOT,ROOT)][0],'rpc_error')
        self.assertEqual(self.monitor.address_status[(ROOT,CHILD)][0],'running')

    def test_stream_processing_metric_not_chain_time(self):
        with patch('web_runtime.time.time',return_value=200):
            self.monitor._record_stream_delay(dict(hint(PUMP),streamReceivedAt=199.9,blockTime=12))
            self.monitor._record_stream_delay(dict(hint(PUMP),streamReceivedAt=199.8,blockTime=12))
            self.monitor._record_stream_delay(dict(hint(SYSTEM),streamReceivedAt=199.5,blockTime=12))
        self.assertEqual(self.monitor._stream_processing_stats(),{
            'pump':{'samples':2,'p95_ms':200.0},'ordinary':{'samples':1,'p95_ms':500.0}})

    def test_confirmed_transfer_wakes_flow_worker_without_rpc_poll(self):
        self.store.add_watch(ROOT,'Test')
        self.store.toggle(ROOT,True)
        sig,tx=decode_update(envelope())
        tx['blockTime']=int(time.time())
        flushed=threading.Event()
        with patch.object(self.store,'flush_distributions',side_effect=lambda **kw:flushed.set()):
            self.monitor.flow_worker=threading.Thread(target=self.monitor._run_flow_alerts,daemon=True)
            self.monitor.flow_worker.start()
            self.assertTrue(self.monitor.ingest_yellowstone(sig,tx))
            self.assertTrue(flushed.wait(.8))
        self.assertIsNone(self.store.cursor(ROOT,ROOT))
        self.rpc.call.assert_not_called()

    def test_conflicting_recovery_timestamp_is_retried(self):
        self.store.advance(ROOT,ROOT,'old')
        entry={'signature':'sig','slot':10,'block_time':100,'failed':0}
        self.rpc.call.return_value={'slot':10,'blockTime':101}
        self.assertFalse(self.monitor._ingest_entry(ROOT,entry,None))
        self.assertEqual(self.store.cursor(ROOT,ROOT),'old')

    def test_conflicting_stream_index_does_not_advance_cursor(self):
        self.store.add_watch(ROOT,'Test')
        self.store.toggle(ROOT,True)
        self.store.advance(ROOT,ROOT,'old')
        sig,tx=decode_update(envelope())
        tx['blockTime']=int(time.time())
        self.monitor.block_orders[tx['slot']]={sig:8}
        self.assertFalse(self.monitor.ingest_yellowstone(sig,tx))
        self.assertEqual(self.store.cursor(ROOT,ROOT),'old')
        self.assertEqual(self.store.rows('SELECT * FROM signals'),[])


class YellowstoneClockAndNativeFields(unittest.TestCase):
    def test_pending_clock_can_flush_without_network_message(self):
        delivered=[]
        feed=YellowstoneFeed('',lambda:(),lambda sig,tx:delivered.append((sig,tx)))
        feed._queue_transaction('sig',{'slot':5,'transactionIndex':2},time.time()-1,True)
        thread=threading.Thread(target=feed._flush_periodically,daemon=True)
        thread.start()
        self.addCleanup(feed.stop_event.set)
        try:
            for _ in range(20):
                if delivered:
                    break
                time.sleep(.025)
            self.assertEqual([sig for sig,_ in delivered],['sig'])
            self.assertNotIn('blockTime',delivered[0][1])
        finally:
            feed.stop_event.set()
            thread.join(1)

    def test_wrapped_sol_native_fields_preserved(self):
        token='TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA'
        native='So11111111111111111111111111111111111111112'
        account=base58(b'c'*32)
        keys=[ROOT,account,CHILD,SYSTEM,token,native]
        seed=b'test'
        raw=struct.pack('<I',3)+_b58(ROOT)+struct.pack('<Q',len(seed))+seed+struct.pack('<QQ',500_000_000,165)+_b58(token)
        create=storage.CompiledInstruction(program_id_index=3,accounts=b'\0\1\0',data=raw)
        initialize=storage.CompiledInstruction(program_id_index=4,accounts=b'\1\5',data=b'\x12'+_b58(ROOT))
        close=storage.CompiledInstruction(program_id_index=4,accounts=b'\1\2\0',data=b'\x09')
        self.assertEqual(_instruction(create,keys,True)['parsed'],{'type':'createAccountWithSeed','info':
            {'source':ROOT,'newAccount':account,'base':ROOT,'seed':'test','lamports':500_000_000,'space':165,'owner':token}})
        self.assertEqual(_instruction(initialize,keys,True)['parsed'],{'type':'initializeAccount3','info':
            {'account':account,'mint':native,'owner':ROOT}})
        self.assertEqual(_instruction(close,keys,True)['parsed'],{'type':'closeAccount','info':
            {'account':account,'destination':CHILD,'owner':ROOT}})
        update=envelope()
        update.transaction.transaction.meta.fee=5000
        self.assertEqual(decode_update(update)[1]['meta']['fee'],5000)


if __name__=='__main__':
    unittest.main()
