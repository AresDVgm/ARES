import hashlib
import sqlite3
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from web_store import WatchStore
from test_catfi_regression import MASTER
from test_exchange_boundary import TEST_EXCHANGE_A as BINANCE
from test_registry_helpers import fixture_registry


def address(index):
    alphabet='123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz'
    data=hashlib.sha256(str(index).encode()).digest()
    value=int.from_bytes(data,'big')
    result=''
    while value:
        value,remainder=divmod(value,58)
        result=alphabet[remainder]+result
    return '1'*(len(data)-len(data.lstrip(b'\0')))+result


class FlowEvidenceTests(unittest.TestCase):
    def setUp(self):
        fixture_registry(self)
        temp=tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path=Path(temp.name)/'flows.sqlite3'
        self.store=WatchStore(self.path)
        self.store.add_watch(MASTER,'test')
        self.base=int(time.time())-120
        self.slot=1

    def send(self,legs,offset=0,*,signature=None,max_wallets=120):
        tx={'slot':self.slot,'signature':signature or f'tx-{self.slot}','tx_index':0,'ts':self.base+offset}
        self.slot+=1
        transfers=[dict(wallet=sender,to=recipient,amount_sol=lamports/1000000000,lamports=lamports,ordinal=i)
                   for i,(sender,recipient,lamports) in enumerate(legs)]
        with patch('web_store.time.time',return_value=self.base+offset):
            self.store.ingest(MASTER,tx,transfers,[],max_wallets=max_wallets)
        return tx,transfers

    def flush(self,offset,telegram=False):
        with patch('web_store.time.time',return_value=self.base+offset):
            return self.store.flush_distributions(now=self.base+offset,telegram=telegram)

    def events(self,kind):
        return self.store.rows('SELECT * FROM signals WHERE kind=? ORDER BY id',(kind,))

    def test_fragmentation_4000_direct_returns_preserve_amount_and_dedup(self):
        recipients=[address(i) for i in range(4000)]
        sent=[]
        for start in range(0,4000,20):
            pair=self.send([(MASTER,w,250000000) for w in recipients[start:start+20]],start//2000)
            if start==0 or start==3980:
                sent.append(pair)
            if start==0:
                self.assertEqual(self.flush(0),1)  # No 15-second wait after the actual threshold.
        self.assertEqual(self.flush(16),0)
        dist,=self.events('distribution')
        self.assertEqual((dist['amount_sol'],dist['linked_amount_sol'],dist['unlinked_amount_sol']),(1000,30,970))
        self.assertEqual((dist['recipient_count'],dist['linked_count'],dist['unknown_count'],dist['transfer_count']),(4000,120,3880,4000))
        self.assertEqual(len(self.store.known_wallets(MASTER)),121)
        self.assertEqual(self.store.rows('SELECT count(*) AS n FROM funding_evidence')[0]['n'],4000)
        evidence_only=self.store.investigation(recipients[-1])
        self.assertEqual(evidence_only['matches'],[])
        self.assertEqual(evidence_only['observed_edges'][0]['lamports'],250000000)
        for start in range(0,4000,20):
            pair=self.send([(w,MASTER,249990000) for w in recipients[start:start+20]],30+start//2000)
            if start==0 or start==3980:
                sent.append(pair)
        self.assertEqual(self.flush(50),1)
        accum,=self.events('accumulation')
        self.assertEqual((accum['amount_sol'],accum['linked_amount_sol'],accum['unlinked_amount_sol']),(999.96,29.9988,969.9612))
        self.assertEqual((accum['sender_count'],accum['linked_count'],accum['unknown_count'],accum['transfer_count']),(4000,120,3880,4000))
        self.assertEqual(accum['net_amount_sol'],999.96)
        self.assertEqual(accum['amount_semantics'],'direct_ingress_gross')
        self.assertEqual(self.store.rows('SELECT count(*) AS n FROM flow_evidence')[0]['n'],8000)
        self.assertEqual(self.store.rows('SELECT count(*) AS n FROM flow_signal_members')[0]['n'],8000)
        self.assertEqual(self.store.state(0)['metrics']['observed_edge_count'],8000)
        self.assertEqual(self.store.state(0)['metrics']['observed_address_count'],4001)
        self.store=WatchStore(self.path)
        for tx,transfers in sent:
            self.store.ingest(MASTER,tx,transfers,[])
        self.assertEqual(self.flush(70),0)
        self.assertEqual(len(self.events('distribution')),1)
        self.assertEqual(len(self.events('accumulation')),1)
        self.assertEqual(self.store.rows('SELECT count(*) AS n FROM flow_evidence')[0]['n'],8000)

    def test_cycles_and_relay_do_not_claim_unique_original_capital(self):
        a,b,c,d=[address(i) for i in range(4)]
        self.send([(MASTER,a,2000000000)],0)
        relay,_=self.send([(a,b,2000000000)],1)
        self.send([(b,MASTER,2000000000)],2)
        self.send([(MASTER,c,2000000000)],3)
        self.send([(c,MASTER,2000000000)],4)
        self.flush(20)
        self.assertEqual(self.events('accumulation'),[]) # Two contributors do not satisfy the threshold.
        self.send([(MASTER,d,2000000000)],5)
        self.send([(d,MASTER,2000000000)],6)
        self.flush(22)
        accum,=self.events('accumulation')
        self.assertEqual((accum['amount_sol'],accum['net_amount_sol'],accum['sender_count']),(6,2,3))
        self.assertEqual(accum['amount_semantics'],'direct_ingress_gross')
        self.assertFalse(self.store.rows("SELECT 1 FROM flow_signal_members WHERE kind='accumulation' AND signature=?",(relay['signature'],)))
        self.assertEqual((accum['flow_window_start_ts'],accum['flow_window_end_ts']),(self.base+2,self.base+6))
        self.assertEqual(self.store.cluster_history(MASTER,'accumulation')['events'][0]['amount_sol'],6)

    def test_late_burst_and_conflicting_replay(self):
        a,b,c,d,e=[address(i) for i in range(5)]
        tx,legs=self.send([(MASTER,a,100000000)],1)
        self.send([(MASTER,b,100000000)],2)
        self.assertEqual(self.flush(20),0)
        self.send([(MASTER,c,100000000)],3)
        self.assertEqual(self.flush(20),1)
        # A late earlier leg can extend the observed interval without creating a duplicate signal.
        self.send([(MASTER,d,100000000)],0)
        self.assertEqual(self.flush(21),0)
        event,=self.events('distribution')
        self.assertEqual((event['amount_sol'],event['transfer_count'],event['flow_window_start_ts']),(.4,4,self.base))
        bad=[{**legs[0],'to':e}]
        self.assertEqual(self.store.ingest(MASTER,tx,bad,[]),0)
        self.assertNotIn(e,self.store.known_wallets(MASTER))
        self.assertEqual(self.store.rows('SELECT count(*) AS n FROM flow_evidence')[0]['n'],4)

    def test_multiple_instructions_same_signature_and_dust_included(self):
        a,b,c=[address(i) for i in range(3)]
        self.send([(MASTER,a,100000000),(MASTER,a,200000000),(MASTER,b,100000000),(MASTER,c,100000000),(MASTER,c,1)])
        self.assertEqual(self.flush(0),1)
        signal,=self.events('distribution')
        self.assertEqual((signal['amount_sol'],signal['transfer_count'],signal['recipient_count']),(0.500000001,5,3))
        self.assertEqual(self.store.rows('SELECT count(*) AS n FROM funding_evidence')[0]['n'],4)
        self.assertEqual(self.store.rows('SELECT count(*) AS n FROM flow_evidence')[0]['n'],5)
        self.send([(MASTER,address(10),100000000)],1)
        self.assertEqual(self.flush(1),0)
        self.assertEqual(self.events('distribution')[0]['amount_sol'],0.600000001)

    def test_boundaries_recorded_but_not_aggregated_and_prioritized_candidate_not_linked(self):
        tip=next(iter(self.store.service_labels))
        a,b,c=[address(i) for i in range(3)]
        self.send([(MASTER,a,100000000)],0,max_wallets=1)
        self.send([(MASTER,b,200000000),(MASTER,BINANCE,300000000),(MASTER,tip,400000000)],1,max_wallets=1)
        self.send([(BINANCE,c,300000000),(tip,c,400000000)],2,max_wallets=1)
        self.assertEqual(self.flush(20),0)
        self.assertEqual(self.store.known_wallets(MASTER),[MASTER,a])
        self.assertEqual(self.store.rows('SELECT boundary FROM flow_evidence WHERE boundary IS NOT NULL ORDER BY boundary'),
                         [{'boundary':'exchange'},{'boundary':'service'}])
        ranked={row['address']:row for row in self.store.monitor_priorities(MASTER)}
        self.assertTrue(ranked[MASTER]['active']);self.assertTrue(ranked[a]['active']);self.assertFalse(ranked[b]['active'])
        self.assertNotIn(BINANCE,ranked);self.assertNotIn(tip,ranked);self.assertNotIn(c,ranked)
        self.assertEqual(self.store.monitor_priorities(MASTER)[0]['address'],MASTER)

    def test_legacy_funding_schema_and_pending_migrate_once(self):
        legacy=Path(self.path.parent)/'legacy.sqlite3'
        with closing(sqlite3.connect(legacy)) as db,db:
            db.executescript('''CREATE TABLE funding_evidence(master TEXT NOT NULL,sender TEXT NOT NULL,recipient TEXT NOT NULL,
                signature TEXT NOT NULL,slot INTEGER NOT NULL,tx_index INTEGER,ordinal INTEGER NOT NULL,amount_sol REAL NOT NULL,ts INTEGER NOT NULL,
                PRIMARY KEY(master,recipient,signature));
                CREATE TABLE distribution_queue(master TEXT NOT NULL,signature TEXT NOT NULL,ordinal INTEGER NOT NULL,
                    ts INTEGER NOT NULL,sender TEXT NOT NULL,recipient TEXT NOT NULL,amount_sol REAL NOT NULL,PRIMARY KEY(master,signature,ordinal));''')
            for i in range(3):
                db.execute('INSERT INTO funding_evidence VALUES(?,?,?,?,?,?,?,?,?)',(MASTER,MASTER,address(i),'legacy',1,0,i,.25,self.base))
                db.execute('INSERT INTO distribution_queue VALUES(?,?,?,?,?,?,?)',(MASTER,'legacy',i,self.base,MASTER,address(i),.25))
        self.store=WatchStore(legacy);self.store.add_watch(MASTER,'legacy')
        self.assertEqual(self.flush(20),1)
        signal,=self.events('distribution')
        self.assertEqual(signal['amount_sol'],.75)
        self.assertEqual(self.store.rows('SELECT count(*) AS n FROM flow_evidence')[0]['n'],3)
        self.store=WatchStore(legacy)
        self.assertEqual(self.flush(30),0)
        self.assertEqual(len(self.events('distribution')),1)


if __name__=='__main__':
    unittest.main()