import csv,json,tempfile,time,unittest
from pathlib import Path
from unittest.mock import patch
from web_store import WatchStore
from web_chain import read_transfers
from test_catfi_regression import MASTER,BUYER,MINT,FIXTURES
from test_exchange_boundary import TEST_EXCHANGE_A as BINANCE
from test_registry_helpers import fixture_registry

WALLETS=[
 '5ngKNaQdSq7YE1iFAm58UNsQYXQxWWT3exs7cqUSjtqN',
 'J2uf3KvrCNpwcJMQMSmkPu3Rmc6AtMqiS6BqUg62kz3V',
 'AJ1BaxEVwKtBTNcuUJujDYtAkyaUsanB6s72QHd7oo1m',
 '6NXkyRPUvPSaQPfrwqbfQobQMPp6xo8dHqu2sQLmTrLt',
 'H4mCRTkAQMsiXzXdfesWbKqqFKkRsXV3FR62AXM3H6Ss',
 '3ByKK9ff4SdzqnRLoFmM6q4oYftRNJmNFSZYyTLkj88n',
 'CJwZ6Zg5X1JXGgf7nuBGrgtCTnmurqaM6nwBuJXxwW8K',
 'Cx3irT6dM2S51p6NxjA2dpL7E3qhwAFaXcxjDP9hunrN',
 'E5GLunamJKC1LxzpDAGXgP8VgFihejxLXbAmksj5xnoZ'
]
FUNDING_FIXTURES=Path(__file__).with_name('fixtures')/'catfi'/'early-funding.json'


class SequentialTests(unittest.TestCase):
 def setUp(self):
    fixture_registry(self)
    self.tmp=tempfile.TemporaryDirectory()
    self.addCleanup(self.tmp.cleanup)
    self.path=Path(self.tmp.name)/'test.sqlite3'
    self.store=WatchStore(self.path)
    self.store.add_watch(MASTER,'test')
    self.base=1738321990
    self.slot=1
 def transfer(self, sender, target, offset, amount=1):
    stamp=self.base+offset
    tx={'signature':str(self.slot),'slot':self.slot,'ts':stamp,'tx_index':0}
    self.slot+=1
    with patch('web_store.time.time',return_value=stamp):
        self.store.ingest(MASTER,tx,[{'wallet':sender,'to':target,'amount_sol':amount,'ordinal':0}],[])
 def flush(self,offset,telegram=False):
    stamp=self.base+offset
    with patch('web_store.time.time',return_value=stamp):
        return self.store.flush_distributions(now=stamp,telegram=telegram)
 def alerts(self):
    return self.store.rows("SELECT * FROM signals WHERE kind='distribution' ORDER BY id")
 def test_real_catfi_early_funding_triggers_before_launch_with_exact_time(self):
    rows=json.loads(FUNDING_FIXTURES.read_text())
    for item in rows:
        tx=item['transaction'];sig=tx['transaction']['signatures'][0];stamp=tx['blockTime']
        with patch('web_store.time.time',return_value=stamp):
            self.store.ingest(MASTER,{'signature':sig,'slot':tx['slot'],'ts':stamp,'tx_index':item['tx_index']},read_transfers(tx),[])
        with patch('web_store.time.time',return_value=stamp+15):
            self.store.flush_distributions(now=stamp+15,telegram=False)
    alerts=self.alerts(); self.assertEqual(len(alerts),1)
    event=alerts[0]
    self.assertEqual((event['distribution_mode'],event['distribution_window_sec'],event['funding_span_sec']),('sequential',300,53))
    self.assertEqual((event['recipient_count'],event['transfer_count'],event['amount_sol']),(3,3,4.89))
    self.assertEqual(event['signature'],rows[2]['transaction']['transaction']['signatures'][0])
    self.assertEqual(event['detected_at'],1738322058)
    self.assertEqual(1738322599-event['detected_at'],541)
 def test_maturity_and_restart_no_duplicates(self):
    for i,offset in enumerate((0,25,53)):
        self.transfer(MASTER,WALLETS[i],offset)
        self.flush(offset+14)
    self.assertEqual(self.alerts(),[])
    self.store=WatchStore(self.path)
    self.assertEqual(self.flush(68,telegram=True),1)
    self.assertEqual(self.alerts()[0]['telegram'],'pending')
    self.assertEqual(self.store.claim_telegram()['distribution_mode'],'sequential')
    self.store=WatchStore(self.path)
    self.assertEqual(self.flush(70),0)
    self.assertEqual(len(self.alerts()),1)
 def test_fast_alert_does_not_duplicate_as_sequential(self):
    for i,offset in enumerate((0,5,12)):
        self.transfer(MASTER,WALLETS[i],offset)
    self.assertEqual(self.flush(15),1)
    self.assertEqual(self.flush(30),0)
    self.assertEqual([a['distribution_mode'] for a in self.alerts()],['burst'])
 def test_ordinary_repeats_two_recipients_do_not_trigger(self):
    for i,offset in enumerate((0,30,60,90,120,150)):
        self.transfer(MASTER,WALLETS[i%2],offset)
        self.flush(offset+15)
    self.assertFalse(self.alerts())
 def test_ordinary_spaced_transfers_and_small_dust_do_not_trigger(self):
    for i,offset in enumerate((0,160,301)):
        self.transfer(MASTER,WALLETS[i],offset)
        self.flush(offset+15)
    for i,offset in enumerate((340,370,400)):
        self.transfer(MASTER,WALLETS[3+i],offset,.001)
        self.flush(offset+15)
    self.assertFalse(self.alerts())
 def test_exchange_funding_is_not_part_of_sequential_cluster(self):
    for i,(sender,target) in enumerate(((MASTER,WALLETS[0]),(MASTER,BINANCE),(BINANCE,WALLETS[1]),(MASTER,WALLETS[2]))):
        self.transfer(sender,target,i*30)
        self.flush(i*30+15)
    self.assertFalse(self.alerts())
    self.assertNotIn(BINANCE,self.store.known_wallets(MASTER))
    self.assertNotIn(WALLETS[1],self.store.known_wallets(MASTER))
 def test_different_senders_are_not_combined(self):
    self.transfer(MASTER,WALLETS[0],0);self.flush(15)
    self.transfer(MASTER,WALLETS[0],25);self.flush(40)
    self.transfer(MASTER,WALLETS[1],50);self.flush(65)
    self.transfer(WALLETS[0],WALLETS[2],75);self.flush(90)
    self.transfer(WALLETS[0],WALLETS[3],100);self.flush(115)
    self.assertFalse(self.alerts())
 def test_sequential_alert_cooldown_and_new_episode(self):
    for i,o in enumerate((0,25,53,80,110,140,400,430,460)):
        self.transfer(MASTER,WALLETS[i],o)
        self.flush(o+15)
    alerts=self.alerts()
    self.assertEqual(len(alerts),2)
    self.assertEqual([r['distribution_mode'] for r in alerts],['sequential','sequential'])
    self.assertEqual([r['detected_at'] for r in alerts],[self.base+68,self.base+475])
    # The first episode includes later direct legs; a second alert requires new evidence.
    self.assertEqual([r['amount_sol'] for r in alerts],[6,3])
    self.assertEqual([r['transfer_count'] for r in alerts],[6,3])
 def test_unknown_same_slot_order_not_inferred(self):
    for i,w in enumerate(WALLETS[:3]):
        stamp=self.base+i*30
        # Deliberately conflicting fixture: same slot, distinct signatures, no index.
        with patch('web_store.time.time',return_value=stamp):
            self.store.ingest(MASTER,{'signature':'unknown-'+str(i),'slot':1,'ts':stamp},[{'wallet':MASTER,'to':w,'amount_sol':1,'ordinal':0}],[])
        self.flush(i*30+15)
    self.assertFalse(self.alerts())
 def test_four_hops_and_stop_at_fifth_with_purchase_or_launch(self):
    sender=MASTER
    for i,target in enumerate(WALLETS[:5]):
        self.transfer(sender,target,i*30);sender=target
    for i,target in enumerate(WALLETS[:4],1):
        self.assertEqual(self.store.matches(target)[0]['depth'],i)
    self.assertEqual(self.store.matches(WALLETS[4]),[])
    timestamp=self.base+200
    launch={'kind':'launch','mint':MINT,'wallet':WALLETS[2],'ordinal':0,'venue':'pump.fun'}
    buy={'kind':'buy','mint':MINT,'wallet':WALLETS[3],'ordinal':0,'venue':'pump.fun','quantity':100,'decimals':0}
    with patch('web_store.time.time',return_value=timestamp):
        self.store.ingest(MASTER,{'slot':10,'ts':timestamp,'signature':'launch','tx_index':0},[],[launch])
        self.store.ingest(MASTER,{'slot':11,'ts':timestamp+1,'signature':'buy','tx_index':0},[],[buy])
    self.assertEqual([r['wallet'] for r in self.store.rows("SELECT wallet FROM signals WHERE kind IN ('launch','buy') ORDER BY id")],WALLETS[2:4])


if __name__=='__main__':unittest.main()

