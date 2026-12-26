from test_registry_helpers import fixture_registry
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch
from web_store import WatchStore
from web_runtime import Monitor
from exchange_registry import load_exchange_labels
from web_chain import read_transfers
from test_catfi_regression import MASTER,BUYER,FIXTURES

TEST_EXCHANGE_A='cGfHiC6Kgg3FpFZvgwGcswsCRtp4aBP2fzuXRQPizuN'
TEST_EXCHANGE_B='A77HErqtfN1hLLpvZ9pCtu66FEtM8BveoaKbbMoZ4RiR'
INBOUND='4eSD545JGCccXKyQ7SHdxwVMqZhYiNZQKA1wdJHX8kktQtm7dURTgGydrvduPC6nM7V4HnYbRaq8AUEjWorrBGMb'
RECIPIENT='2vpfZT1vnYgyeCA6vhPykMNdEHhqGsCsy3f5Mr6nLAWw'


class NoRpc:
    urls=('fixture',)
    def call(self,method,params):raise AssertionError('No polling of exchange: '+method)


class ExchangeBoundaryTests(unittest.TestCase):
    def setUp(self):
        fixture_registry(self)
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store=WatchStore(Path(self.temp.name)/'test.sqlite3')
        self.store.add_watch(MASTER,'CATFI')
        self.store.toggle(MASTER,True)

    def transfer(self, sender, target, slot, amount=1, max_wallets=120):
        tx={'signature':f'local-test-{slot}','slot':slot,'ts':int(time.time()),'tx_index':0}
        return self.store.ingest(MASTER,tx,[{'wallet':sender,'to':target,'amount_sol':amount,'ordinal':0}],[],max_wallets=max_wallets)

    def test_scoped_registry_has_test_labels_and_exact_match(self):
        labels=load_exchange_labels()
        self.assertEqual(len(labels),2)
        self.assertEqual(labels[TEST_EXCHANGE_A]['exchange'],'Test exchange A')
        self.assertEqual(labels[TEST_EXCHANGE_B]['exchange'],'Test exchange B')
        self.assertNotIn(BUYER,labels)

    def test_cex_transfer_visible_without_link_and_no_fanout(self):
        self.assertEqual(self.transfer(MASTER,TEST_EXCHANGE_A,1),1)
        self.assertEqual(self.transfer(TEST_EXCHANGE_A,RECIPIENT,2),0)
        self.assertEqual(self.store.known_wallets(MASTER),[MASTER])
        self.assertEqual(self.store.matches(TEST_EXCHANGE_A),[])
        self.assertEqual(self.store.matches(RECIPIENT),[])
        state=self.store.state(0)
        self.assertEqual(state['events'][0]['destination_exchange']['exchange'],'Test exchange A')
        self.assertEqual(self.store.rows('SELECT * FROM distribution_queue'),[])
        monitor=Monitor(self.store,NoRpc(),offline=True)
        self.assertEqual(monitor.poll_wallet(MASTER,TEST_EXCHANGE_A),'excluded')
        self.assertEqual(monitor.check(TEST_EXCHANGE_A,True)['trace_status'],'exchange_boundary')
        self.assertIn(MASTER,monitor.stream_addresses())
        self.assertNotIn(TEST_EXCHANGE_A,monitor.stream_addresses())
        with self.assertRaises(ValueError):self.store.add_watch(TEST_EXCHANGE_A,'bad seed')

    def test_service_tip_is_not_linked_or_polled(self):
        tip='gBxS1f6uyyGPuW5MzGBukidSb71jdsCb5fZaoSzULE5'
        self.assertIn(tip,self.store.service_labels)
        self.assertEqual(len(self.store.service_labels),1)
        self.assertEqual(self.transfer(MASTER,tip,1,amount=0.1),0)
        self.assertEqual(self.transfer(tip,RECIPIENT,2),0)
        self.assertEqual(self.store.known_wallets(MASTER),[MASTER])
        monitor=Monitor(self.store,NoRpc(),offline=True)
        self.assertEqual(monitor.poll_wallet(MASTER,tip),'excluded')
        self.assertEqual(monitor.check(tip,True)['trace_status'],'service_boundary')
        self.assertEqual(monitor.check(tip,True)['service']['name'],'Test service')
        with self.assertRaises(ValueError):self.store.add_watch(tip,'tip')
    
    def test_public_catfi_funding_with_synthetic_boundary(self):
        row=json.loads((FIXTURES/(INBOUND+'.json')).read_text(encoding='utf-8'))
        tx=row['transaction'];record={'slot':tx['slot'],'signature':INBOUND,'ts':tx['blockTime'],'tx_index':row['tx_index']}
        with patch('web_store.time.time',return_value=tx['blockTime']):
            self.assertEqual(self.store.ingest(MASTER,record,read_transfers(tx),[]),1)
        event=self.store.state(0)['events'][0]
        self.assertEqual(event['wallet_exchange']['exchange'],'Test exchange B')
        self.assertEqual(event['amount_sol'],29.5982661)
        self.assertEqual(event['to'],MASTER)
        self.assertEqual(self.store.known_wallets(MASTER),[MASTER])

    def test_trace_stops_at_exchange_even_when_found_as_incoming_funder(self):
        row=json.loads((FIXTURES/(INBOUND+'.json')).read_text(encoding='utf-8'))
        tx=row['transaction']
        class ArchiveRpc:
            urls=('archive',)
            def __init__(self):self.calls=[]
            def call(self,method,params):
                self.calls.append((method,params))
                if method=='getSignaturesForAddress':
                    if params[0]!=MASTER: raise AssertionError('Trace crossed exchange')
                    return [{'signature':INBOUND,'err':None}]
                if method=='getTransaction':return tx
                raise AssertionError(method)
        rpc=ArchiveRpc()
        monitor=Monitor(self.store,rpc,offline=False)
        result=monitor.check(MASTER,True)
        self.assertEqual(len(result['candidates']),1)
        self.assertEqual(result['candidates'][0]['exchange']['exchange'],'Test exchange B')
        self.assertEqual([x[0] for x in rpc.calls],['getSignaturesForAddress','getTransaction'])

    def test_old_exchange_branch_is_cut_but_new_independent_funding_can_reparent(self):
        labels=self.store.exchange_labels
        self.store.excluded.remove(TEST_EXCHANGE_A); self.store.exchange_labels={}
        self.transfer(MASTER,TEST_EXCHANGE_A,1)
        self.transfer(TEST_EXCHANGE_A,RECIPIENT,2)
        self.assertIn(RECIPIENT,self.store.known_wallets(MASTER))
        self.store.exchange_labels=labels; self.store.excluded.add(TEST_EXCHANGE_A)
        self.assertEqual(self.store.known_wallets(MASTER),[MASTER])
        self.assertEqual(self.store.matches(RECIPIENT),[])
        self.assertEqual(self.store.state(0)['metrics']['wallets'],1)
        self.transfer(RECIPIENT,BUYER,3)
        self.assertNotIn(BUYER,self.store.known_wallets(MASTER))
        self.transfer(MASTER,RECIPIENT,4,max_wallets=2)
        self.assertIn(RECIPIENT,self.store.known_wallets(MASTER))
        self.assertEqual(self.store.matches(RECIPIENT)[0]['parent'],MASTER)


if __name__=='__main__':unittest.main()

