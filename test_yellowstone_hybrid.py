import tempfile
import time
import unittest
from pathlib import Path
import sys
from unittest.mock import Mock

sys.path[:0]=[str(Path(__file__).parent/'vendor'),str(Path(__file__).parent/'generated')]
import geyser_pb2 as pb
import solana_storage_pb2 as storage
from web_yellowstone import decode_update,base58
from web_chain import read_transfers,parse_pump,_b58,SYSTEM,PUMP,TOKEN_PROGRAMS,_discriminator
from web_store import WatchStore
from web_runtime import Monitor
from ares_beta import TenantMonitors

ROOT=base58(b'\x01'*32)
CHILD=base58(b'\x02'*32)
MINT=base58(b'\x03'*32)
SIG=base58(b'\x04'*64)

def envelope():
    message=storage.Message(header=storage.MessageHeader(num_required_signatures=1),
      account_keys=[_b58(ROOT),_b58(CHILD),_b58(SYSTEM)],
      instructions=[storage.CompiledInstruction(program_id_index=2,accounts=b'\0\1',
                   data=b'\x02\0\0\0'+(2_000_000_000).to_bytes(8,'little'))])
    tx=storage.Transaction(signatures=[_b58(SIG)],message=message)
    meta=storage.TransactionStatusMeta(pre_balances=[3,0,1],post_balances=[1,2,1])
    return pb.SubscribeUpdate(filters=['wallets'],transaction=pb.SubscribeUpdateTransaction(slot=20,
      transaction=pb.SubscribeUpdateTransactionInfo(signature=_b58(SIG),transaction=tx,meta=meta,index=9)))

class YellowstoneTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store=WatchStore(Path(self.temp.name)/'test.sqlite')
        self.store.add_watch(ROOT,'Test')
        self.store.toggle(ROOT,True)
        self.rpc=Mock()
        self.rpc.urls=['mock']
        self.monitor=Monitor(self.store,self.rpc,offline=False)
        self.addCleanup(self.monitor.close)

    def test_decoded_transfer_exact(self):
        sig,tx=decode_update(envelope())
        self.assertEqual(sig,SIG)
        self.assertEqual(tx['transactionIndex'],9)
        self.assertEqual(read_transfers(tx),[dict(wallet=ROOT,to=CHILD,amount_sol=2,ordinal=0)])
        tx['blockTime']=int(time.time())
        self.assertTrue(self.monitor.ingest_yellowstone(sig,tx))
        self.assertEqual(self.store.known_wallets(ROOT),[ROOT,CHILD])
        self.assertIsNone(self.store.cursor(ROOT,ROOT))
        self.assertTrue(self.monitor.ingest_yellowstone(sig,tx))
        self.assertEqual(len(self.store.rows("SELECT * FROM signals WHERE kind='sol'")),1)
        self.rpc.call.assert_not_called()

    def test_system_transfer_allows_extra_account_as_in_v1(self):
        update=envelope()
        update.transaction.transaction.transaction.message.instructions[0].accounts=b'\0\1\2'
        decoded=decode_update(update)[1]
        self.assertEqual(read_transfers(decoded),[dict(wallet=ROOT,to=CHILD,amount_sol=2,ordinal=0)])

    def test_bad_signature_or_index_never_ingests(self):
        bad=envelope()
        bad.transaction.transaction.signature=b'\x05'*64
        self.assertIsNone(decode_update(bad))
        bad=envelope()
        bad.transaction.transaction.transaction.message.instructions[0].program_id_index=255
        self.assertIsNone(decode_update(bad))

    def test_missing_block_time_and_zero_index(self):
        sig,tx=decode_update(envelope())
        self.rpc.call.return_value=None
        self.assertFalse(self.monitor.ingest_yellowstone(sig,tx))
        self.assertEqual(self.store.rows('SELECT * FROM signals'),[])
        tx['blockTime']=int(time.time())
        tx['transactionIndex']=0
        self.rpc.call.return_value={'signatures':['not_the_signature']}
        self.assertFalse(self.monitor.ingest_yellowstone(sig,tx))
        self.assertEqual(self.store.rows('SELECT * FROM signals'),[])

    def test_unrelated_or_paused(self):
        sig,tx=decode_update(envelope())
        tx['blockTime']=int(time.time())
        self.store.toggle(ROOT,False)
        self.assertFalse(self.monitor.ingest_yellowstone(sig,tx))
        self.assertEqual(self.store.rows('SELECT * FROM signals'),[])

    def test_earlier_buy_replaces_later_not_duplicate(self):
        stamp=int(time.time())
        def feed(sig,index,transfers=(),pump=()):
            self.store.ingest(ROOT,dict(signature=sig,slot=30,tx_index=index,ts=stamp),list(transfers),list(pump))
        feed('fund',1,[dict(wallet=ROOT,to=CHILD,amount_sol=2,ordinal=0)])
        feed('launch',2,pump=[dict(kind='launch',wallet=ROOT,mint=MINT,venue='pump.fun',ordinal=0)])
        trade=dict(kind='buy',wallet=CHILD,mint=MINT,quantity=10,decimals=0,venue='pump.fun',ordinal=0)
        feed('later',4,pump=[trade])
        last_id=self.store.state(0)['last_id']
        feed('earlier',3,pump=[dict(trade,quantity=20)])
        self.assertEqual(self.store.rows("SELECT signature,quantity FROM signals WHERE kind='buy'"),
                         [dict(signature='earlier',quantity='20')])
        state=self.store.state(last_id)
        self.assertEqual(state['events'],[])
        self.assertEqual([(e['kind'],e['signature']) for e in state['corrections']],[('buy','earlier')])
        self.assertEqual(state['last_id'],last_id)
        feed('later',4,pump=[trade])
        self.assertEqual(self.store.rows("SELECT signature FROM signals WHERE kind='buy'"),[dict(signature='earlier')])

    def test_shared_routing_not_cross_tenant(self):
        tenants=TenantMonitors(Path(self.temp.name)/'tenants',self.rpc,offline=True)
        self.addCleanup(tenants.close)
        a,b=tenants.get('a'*32),tenants.get('b'*32)
        a.store.add_watch(ROOT,'A');a.store.toggle(ROOT,True)
        b.store.add_watch(MINT,'B');b.store.toggle(MINT,True)
        self.assertEqual(set(tenants.stream_addresses()),{ROOT,MINT})
        sig,tx=decode_update(envelope())
        tenants.dispatch_yellowstone(sig,tx)
        self.assertEqual(a.yellowstone_queue.qsize(),1)
        self.assertEqual(b.yellowstone_queue.qsize(),0)

if __name__=='__main__':unittest.main()

