import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch
from web_store import WatchStore
from web_chain import read_transfers,parse_pump
from test_catfi_regression import MASTER,MINT,BUYER,FUNDING_TX,CREATOR_TX,FIRST_BUY_TX,FIXTURES

class GraphIntegrity(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store=WatchStore(Path(self.temp.name)/'graph.sqlite')
        self.now=int(time.time())

    def watch(self,root):
        self.store.add_watch(root,'Replay')
        self.store.toggle(root,True)

    def feed(self,root,index,signature,transfers=(),pump=(),**kwargs):
        return self.store.ingest(root,dict(slot=100,tx_index=index,signature=signature,ts=self.now),list(transfers),list(pump),**kwargs)

    def transfer(self,sender,recipient,ordinal=0):
        return dict(wallet=sender,to=recipient,amount_sol=2,ordinal=ordinal)

    def purchase(self,wallet,mint='mint',ordinal=0):
        return dict(kind='buy',wallet=wallet,mint=mint,quantity=100,decimals=0,venue='pump.fun',ordinal=ordinal)

    def creation(self,wallet,mint='mint',ordinal=0):
        return dict(kind='launch',wallet=wallet,mint=mint,venue='pump.fun',ordinal=ordinal,symbol='MINT')

    def signals(self,kind):
        return self.store.rows('SELECT signature,wallet,mint FROM signals WHERE kind=?',(kind,))

    def recorded(self,root,signature,tx,index):
        stamp=dict(signature=signature,slot=tx['slot'],tx_index=index,ts=tx['blockTime'])
        return self.store.ingest(root,stamp,read_transfers(tx),parse_pump(tx))

    def test_catfi_purchase_before_launch_and_funding(self):
        self.watch(MASTER)
        for signature in (FIRST_BUY_TX,CREATOR_TX,FUNDING_TX):
            record=json.loads((FIXTURES/(signature+'.json')).read_text(encoding='utf-8'))
            self.recorded(MASTER,signature,record['transaction'],record['tx_index'])
            if signature==FIRST_BUY_TX:
                self.assertEqual(self.signals('buy'),[])
                self.assertEqual(self.store.state(0)['graph_deferred']['pending'],1)
                self.store=WatchStore(self.store.path)
        self.assertEqual(self.signals('launch'),[dict(signature=CREATOR_TX,wallet=MASTER,mint=MINT)])
        self.assertEqual(self.signals('buy'),[dict(signature=FIRST_BUY_TX,wallet=BUYER,mint=MINT)])
        self.assertEqual(self.store.state(0)['graph_deferred']['pending'],0)
        self.assertEqual(self.store.rows("SELECT quantity,decimals FROM signals WHERE kind='buy'"),[dict(quantity='25594089097643',decimals=6)])
        self.assertEqual(self.store.rows("SELECT telegram,live FROM signals WHERE kind='buy'"),[dict(telegram='off',live=0)])

    def test_two_launches_reversed_multihop_arrival(self):
        self.watch('root')
        def replay():
            self.feed('root',7,'launch-a',pump=[self.creation('creator-a','mint-a')])
            self.feed('root',8,'launch-b',pump=[self.creation('creator-b','mint-b')])
            self.feed('root',5,'fund-a',[self.transfer('relay','creator-a')])
            self.feed('root',6,'fund-b',[self.transfer('relay','creator-b')])
            self.feed('root',4,'fund-relay',[self.transfer('root','relay')])
        replay()
        self.assertEqual({row['signature'] for row in self.signals('launch')},{'launch-a','launch-b'})
        self.assertEqual(self.signals('buy'),[])
        self.assertEqual(self.store.state(0)['graph_deferred']['pending'],0)
        count=len(self.store.state(0)['events'])
        self.store=WatchStore(self.store.path)
        replay()
        self.assertEqual(len(self.store.state(0)['events']),count)

    def test_multihop_same_slot_and_late_buy_creator_wrong_mint(self):
        self.watch('root')
        self.feed('root',7,'first-buy',pump=[self.purchase('buyer')])
        self.feed('root',8,'later-buy',pump=[self.purchase('buyer')])
        self.feed('root',6,'creation',pump=[self.creation('creator'),self.purchase('creator',ordinal=1)])
        self.feed('root',5,'buyer-fund',[self.transfer('relay','buyer')])
        self.feed('root',4,'creator-fund',[self.transfer('relay','creator')])
        self.feed('root',7,'unrelated-buy',pump=[self.purchase('unrelated')])
        self.feed('root',8,'wrong-mint',pump=[self.purchase('buyer','other-mint')])
        self.assertEqual(self.signals('buy'),[])
        self.assertEqual(self.signals('launch'),[])
        self.feed('root',3,'root-fund',[self.transfer('root','relay')])
        self.assertEqual(self.signals('launch'),[dict(signature='creation',wallet='creator',mint='mint')])
        self.assertEqual(self.signals('buy'),[dict(signature='first-buy',wallet='buyer',mint='mint')])
        self.assertNotIn('unrelated',self.store.known_wallets('root'))
        self.assertEqual(self.store.rows("SELECT telegram FROM signals WHERE kind='buy'"),[dict(telegram='off')])

    def test_future_and_ambiguous_link_never_promote(self):
        self.watch('root')
        self.feed('root',3,'early-launch',pump=[self.creation('future')])
        self.feed('root',6,'future-fund',[self.transfer('root','future')])
        self.feed('root',7,'root-launch',pump=[self.creation('root','own')])
        self.feed('root',8,'early-buy',pump=[self.purchase('late-buyer','own')])
        self.feed('root',9,'late-fund',[self.transfer('root','late-buyer')])
        self.feed('root',None,'unknown-fund',[self.transfer('root','ambiguous')])
        self.feed('root',10,'ambiguous-buy',pump=[self.purchase('ambiguous','own')])
        self.assertEqual(self.signals('launch'),[dict(signature='root-launch',wallet='root',mint='own')])
        self.assertEqual(self.signals('buy'),[])
        self.feed('root',5,'unknown-fund',[self.transfer('root','ambiguous')])
        self.assertEqual(self.signals('buy'),[dict(signature='ambiguous-buy',wallet='ambiguous',mint='own')])
        self.assertTrue(all(row['wallet']!='future' for row in self.signals('launch')))

    def test_bounded_unrelated_evidence_without_cluster_claim(self):
        self.watch('root'); self.store.DEFERRED_LIMIT=2
        for index in range(1,5):
            self.feed('root',index,'unrelated'+str(index),pump=[self.purchase('unrelated'+str(index))])
        self.assertEqual(self.store.known_wallets('root'),['root'])
        self.assertEqual(self.signals('buy'),[])
        self.assertEqual(self.store.state(0)['graph_deferred'],dict(pending=2,expired=0,dropped=2))
        last_received=self.store.rows('SELECT MAX(seen_at) AS latest FROM deferred_events')[0]['latest']
        with patch('web_store.time.time',return_value=last_received+self.store.DEFERRED_TTL+1):
            self.feed('root',6,'unrelated5',pump=[self.purchase('unrelated5')])
        self.assertEqual(self.store.state(0)['graph_deferred'],dict(pending=1,expired=2,dropped=2))

    def test_depth_and_wallet_caps_preserve_real_transfer_not_ownership(self):
        self.watch('root')
        parent='root'
        for hop in range(1,6):
            child='hop'+str(hop)
            self.feed('root',hop,'edge'+str(hop),[self.transfer(parent,child)])
            parent=child
        self.assertIn('hop4',self.store.known_wallets('root'))
        self.assertNotIn('hop5',self.store.known_wallets('root'))
        self.assertEqual(self.store.rows("SELECT flow_role FROM signals WHERE signature='edge5'"),[dict(flow_role='outbound_unlinked')])
        self.feed('root',6,'unobserved-launch',pump=[self.creation('hop5')])
        self.assertEqual(self.signals('launch'),[])
        self.assertEqual(self.store.matches('hop1')[0]['confidence'],'weak')
        for index in range(117):
            self.feed('root',10+index,'direct'+str(index),[self.transfer('root','direct'+str(index))])
        self.assertEqual(len(self.store.known_wallets('root')),121)
        self.assertNotIn('direct116',self.store.known_wallets('root'))
        self.assertEqual(self.store.rows("SELECT flow_role FROM signals WHERE signature='direct116'"),[dict(flow_role='outbound_unlinked')])

    def test_high_fanout_boundary_limits_expansion_not_observed_transfer(self):
        self.watch('root')
        self.feed('root',0,'fund-hub',[self.transfer('root','hub')])
        for i in range(21):
            self.feed('root',i+1,'hub-out'+str(i),[self.transfer('hub','recipient'+str(i))])
        self.assertIn('recipient19',self.store.known_wallets('root'))
        self.assertNotIn('recipient20',self.store.known_wallets('root'))
        self.assertEqual(self.store.rows("SELECT flow_role,confidence,wallet FROM signals WHERE signature='hub-out20'"),
                         [dict(flow_role='outbound_unlinked',confidence='weak',wallet='hub')])
        self.assertEqual(self.store.matches('recipient0')[0]['confidence'],'weak')
        self.feed('root',23,'hub-leaf-launch',pump=[self.creation('recipient20')])
        self.assertEqual(self.signals('launch'),[])

    def test_late_receiver_inbound_is_raw_then_reclassified_only_with_prior_sender_funding(self):
        self.watch('root')
        self.feed('root',10,'inbound',[self.transfer('outside','receiver')])
        self.feed('root',11,'unrelated',[self.transfer('stranger','irrelevant')])
        self.feed('root',12,'future-inbound',[self.transfer('stranger','future-receiver')])
        self.assertEqual(self.signals('sol'),[])
        self.feed('root',2,'fund-receiver',[self.transfer('root','receiver')])
        self.assertEqual(self.store.rows("SELECT id,flow_role,confidence,wallet,destination FROM signals WHERE signature='inbound'"),
                         [dict(id=2,flow_role='inbound',confidence='unknown',wallet='outside',destination='receiver')])
        self.assertEqual(self.store.known_wallets('root'),['root','receiver'])
        self.feed('root',13,'fund-future',[self.transfer('root','future-receiver')])
        self.assertFalse(self.store.rows("SELECT * FROM signals WHERE signature IN ('unrelated','future-inbound')"))
        self.store=WatchStore(self.store.path)
        self.feed('root',10,'inbound',[self.transfer('outside','receiver')])
        self.assertEqual(len(self.store.rows("SELECT id FROM signals WHERE signature='inbound'")),1)
        self.feed('root',3,'fund-sender',[self.transfer('root','outside')])
        self.assertEqual(self.store.rows("SELECT id,flow_role,confidence,wallet,destination FROM signals WHERE signature='inbound'"),
                         [dict(id=2,flow_role='transfer',confidence='weak',wallet='outside',destination='receiver')])
        self.feed('root',10,'inbound',[self.transfer('outside','receiver')])
        self.assertEqual(len(self.store.rows("SELECT id FROM signals WHERE signature='inbound'")),1)
        self.assertEqual(len(self.store.rows("SELECT * FROM deferred_events WHERE signature='inbound'")),0)

    def test_old_deferred_schema_backfills_receiver_without_changing_original_signal(self):
        import sqlite3
        from contextlib import closing
        path=Path(self.temp.name)/'prior-deferred.sqlite'
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("""CREATE TABLE deferred_events (master TEXT NOT NULL,signature TEXT NOT NULL,ordinal INTEGER NOT NULL,
                category TEXT NOT NULL,actor TEXT NOT NULL,slot INTEGER NOT NULL,tx_index INTEGER,stamp TEXT NOT NULL,
                payload TEXT NOT NULL,seen_at INTEGER NOT NULL,max_depth INTEGER NOT NULL,max_wallets INTEGER NOT NULL,
                PRIMARY KEY(master,signature,ordinal,category))""")
            record=dict(signature='legacy-inbound',slot=100,tx_index=10,ts=self.now)
            db.execute("INSERT INTO deferred_events VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",('root','legacy-inbound',0,'transfer','outside',100,10,
                       json.dumps(record),json.dumps(self.transfer('outside','receiver')),self.now,4,120))
        self.store=WatchStore(path);self.watch('root')
        self.assertEqual(self.store.rows("SELECT recipient,inbound_recorded FROM deferred_events"),[dict(recipient='receiver',inbound_recorded=0)])
        self.feed('root',2,'fund-receiver',[self.transfer('root','receiver')])
        self.assertEqual(self.store.rows("SELECT flow_role,confidence,wallet FROM signals WHERE signature='legacy-inbound'"),
                         [dict(flow_role='inbound',confidence='unknown',wallet='outside')])
        self.assertNotIn('outside',self.store.known_wallets('root'))
        self.store=WatchStore(path)
        self.assertEqual(self.store.rows("SELECT inbound_recorded FROM deferred_events"),[dict(inbound_recorded=1)])
        self.store.flush_distributions(now=self.now+30)
        self.assertEqual(len(self.store.rows("SELECT id FROM signals WHERE signature='legacy-inbound'")),1)

if __name__=='__main__':
    unittest.main()
