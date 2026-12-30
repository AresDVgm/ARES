
import json
from pathlib import Path
import tempfile
import unittest

from test_catfi_regression import (MASTER as CATFI_ROOT, MINT as CATFI_MINT, BUYER as CATFI_BUYER,
    FUNDING_TX, CREATOR_TX, FIRST_BUY_TX, FIXTURES)
from web_chain import parse_pump, read_transfers
from web_pool import _encode
from web_store import WatchStore, InvestigationNotFound


def addr(letter):
    return _encode(letter.encode()*32)


ROOT,CREATOR,BUYER,SECOND,LATE,AMBIGUOUS,MINT,OLDER,OTHER_MINT,SERVICE=map(addr,'RCBSLAMODS')
# Distinct synthetic keys independent of public wallet labels.
SERVICE=addr('X')
BASE=1798000000


def seed(store):
    store.add_watch(ROOT,'Fixture')
    def send(signature,slot,ts,transfers=(),pump=(),index=1):
        store.ingest(ROOT,dict(signature=signature,slot=slot,ts=ts,tx_index=index),list(transfers),list(pump))
    def pay(sender,receiver,amount=1,ordinal=0):
        return dict(wallet=sender,to=receiver,amount_sol=amount,ordinal=ordinal)
    def event(kind,wallet,mint=MINT,ordinal=0,venue='pump.fun',**kwargs):
        return dict(kind=kind,wallet=wallet,mint=mint,ordinal=ordinal,venue=venue,**kwargs)
    send('creator-fund',10,BASE-180,[pay(ROOT,CREATOR)])
    send('previous-launch',20,BASE-150,pump=[event('launch',CREATOR,OLDER)])
    send('buyer-fund',25,BASE-100,[pay(ROOT,BUYER),pay(ROOT,SECOND,ordinal=1),pay(ROOT,LATE,ordinal=2),pay(ROOT,AMBIGUOUS,ordinal=3)])
    send('launch',30,BASE,pump=[event('launch',CREATOR),event('buy',CREATOR,ordinal=1)],index=5)
    send('pre-launch-buy',30,BASE,pump=[event('buy',BUYER)],index=4)
    send('unknown-order-buy',30,BASE,pump=[event('buy',AMBIGUOUS)],index=None)
    send('good-buy',30,BASE,pump=[event('buy',BUYER)],index=6)
    send('second-buy',31,BASE+1,pump=[event('buy',SECOND)])
    send('repeat-buy',32,BASE+2,pump=[event('buy',BUYER)])
    send('irrelevant-mint',33,BASE+4,pump=[event('buy',LATE,OTHER_MINT)])
    send('unknown-pool',34,BASE+5,pump=[event('buy',AMBIGUOUS,venue='PumpSwap',pool=addr('P'))])
    send('late-buy',40,BASE+301,pump=[event('buy',LATE)])
    send('late-funding',41,BASE+302,[pay(ROOT,BUYER,100)])
    # Old observed service payments must not join participants after a registry update.
    send('service-creator',22,BASE-130,[pay(SERVICE,CREATOR,20)])
    send('service-buyer',23,BASE-120,[pay(SERVICE,BUYER,20)])
    store.excluded.add(SERVICE)


class LaunchProfileTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store=WatchStore(Path(self.temp.name)/'profile.sqlite3')

    def test_exact_observed_buyers_and_funding(self):
        seed(self.store)
        before=self.store.rows('SELECT * FROM signals')
        profile=self.store.launch_profile(ROOT,MINT)
        self.assertEqual(profile['scope'],'observed_watch_only')
        self.assertFalse(profile['network_coverage_complete'])
        self.assertEqual([(b['wallet'],b['signature']) for b in profile['buyers']],[(BUYER,'good-buy'),(SECOND,'second-buy')])
        self.assertEqual(profile['unordered_trades'],1)
        self.assertEqual([x['mint'] for x in profile['previous_creator_launches']],[OLDER])
        source,=profile['shared_sources']
        self.assertEqual(source['sender'],ROOT)
        self.assertTrue(source['includes_creator'])
        self.assertEqual(source['recipient_count'],3)
        self.assertEqual(source['observed_lamports'],'3000000000')
        self.assertEqual({e['recipient'] for e in source['evidence']},{CREATOR,BUYER,SECOND})
        self.assertEqual(self.store.rows('SELECT * FROM signals'),before)
        self.assertEqual(self.store.launch_profile(ROOT,MINT),profile)

    def test_hidden_and_wrong_watch(self):
        seed(self.store)
        self.store.add_watch(addr('Q'),'Separate watch')
        with self.assertRaises(InvestigationNotFound):
            self.store.launch_profile(addr('Q'),MINT)
        with self.assertRaises(ValueError):
            self.store.launch_profile(ROOT,'bad')
        self.store.clear_panel('wallet',ROOT)
        with self.assertRaises(InvestigationNotFound):
            self.store.launch_profile(ROOT,MINT)

    def test_repeated_non_root_branch_and_missing_proof(self):
        relay,first,second,outsider,first_mint,second_mint,other_mint=map(addr,'TYZUVWF')
        self.store.add_watch(ROOT,'Branch')
        def payment(sender,receiver,slot):
            self.store.ingest(ROOT,dict(signature=f'pay-{slot}',slot=slot,ts=BASE+slot,tx_index=1),
                              [dict(wallet=sender,to=receiver,amount_sol=2,ordinal=0)],[])
        def launch(creator,mint,slot):
            self.store.ingest(ROOT,dict(signature=f'launch-{slot}',slot=slot,ts=BASE+slot,tx_index=1),[],
                              [dict(kind='launch',wallet=creator,mint=mint,venue='pump.fun',ordinal=0)])
        payment(ROOT,relay,1)
        payment(relay,first,2)
        payment(relay,second,3)
        payment(ROOT,outsider,4)
        launch(first,first_mint,5)
        launch(outsider,other_mint,6)
        launch(second,second_mint,7)
        profile=self.store.launch_profile(ROOT,second_mint)
        self.assertEqual([(e['sender'],e['recipient']) for e in profile['creator_path']],[(ROOT,relay),(relay,second)])
        self.assertEqual([(e['mint'],e['shared_intermediaries']) for e in profile['related_branch_launches']],[(first_mint,[relay])])
        self.assertEqual(profile['previous_creator_launches'],[])
        with self.store.write() as db:
            db.execute("DELETE FROM funding_evidence WHERE master=? AND recipient=?",(ROOT,first))
        self.assertEqual(self.store.launch_profile(ROOT,second_mint)['related_branch_launches'],[])

    def test_previous_creator_on_funding_route(self):
        new_creator,new_mint=map(addr,'NK')
        self.store.add_watch(ROOT,'Capital route')
        self.store.ingest(ROOT,dict(signature='old-root-launch',slot=1,ts=BASE,tx_index=1),[],
                          [dict(kind='launch',wallet=ROOT,mint=OLDER,venue='pump.fun',ordinal=0)])
        self.store.ingest(ROOT,dict(signature='creator-to-next',slot=2,ts=BASE+1,tx_index=1),
                          [dict(wallet=ROOT,to=new_creator,amount_sol=2,ordinal=0)],[])
        self.store.ingest(ROOT,dict(signature='new-launch',slot=3,ts=BASE+2,tx_index=1),[],
                          [dict(kind='launch',wallet=new_creator,mint=new_mint,venue='pump.fun',ordinal=0)])
        related,=self.store.launch_profile(ROOT,new_mint)['related_branch_launches']
        self.assertEqual(related['mint'],OLDER)
        self.assertTrue(related['previous_creator_on_path'])
        self.assertEqual(related['shared_intermediaries'],[])

    def test_unverified_buyer_path_not_counted(self):
        seed(self.store)
        with self.store.write() as db:
            db.execute("DELETE FROM funding_evidence WHERE master=? AND recipient=?",(ROOT,BUYER))
        profile=self.store.launch_profile(ROOT,MINT)
        self.assertEqual([b['wallet'] for b in profile['buyers']],[SECOND])
        self.assertGreater(profile['unverified_buyer_paths'],0)

    def test_catfi_archived_launch_and_linked_purchase(self):
        self.store.add_watch(CATFI_ROOT,'Archived CATFI')
        for signature in (FUNDING_TX,CREATOR_TX,FIRST_BUY_TX):
            record=json.loads((FIXTURES/(signature+'.json')).read_text(encoding='utf-8'))
            tx=record['transaction']
            stamp=dict(signature=signature,slot=tx['slot'],ts=tx['blockTime'],tx_index=record['tx_index'])
            self.store.ingest(CATFI_ROOT,stamp,read_transfers(tx),parse_pump(tx))
        profile=self.store.launch_profile(CATFI_ROOT,CATFI_MINT)
        self.assertEqual(profile['signature'],CREATOR_TX)
        self.assertEqual([(x['wallet'],x['signature']) for x in profile['buyers']],[(CATFI_BUYER,FIRST_BUY_TX)])
        self.assertFalse(profile['network_coverage_complete'])


if __name__=='__main__':
    unittest.main()
