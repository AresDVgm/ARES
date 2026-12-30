
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch

from ares_beta import TenantMonitors
from web_chain import PUMP,PUMP_SWAP,_discriminator,parse_pump
from web_pool import canonical_pool,pool_authority,verified_pump,WSOL,_encode
from web_runtime import Monitor,Rpc
from web_store import WatchStore
from web_yellowstone import base58
from test_web_chain import ix,balance,transaction,WALLET,OTHER


ROOT=base58(b'R'*32)
MINT=base58(b'M'*32)
POOL=canonical_pool(MINT)
AUTH=pool_authority(MINT)

def load(role):
    if role=='fixture_launch':
        tx=transaction([ix(PUMP,'create_v2',{0:MINT,5:ROOT},16)])
        sig='fixture-launch'
        idx=31
    elif role=='fixture_migration':
        parent=ix(PUMP,'migrate_v2',{2:MINT,3:WSOL,7:ROOT,9:PUMP_SWAP,10:POOL},27)
        child=ix(PUMP_SWAP,'create_pool',{0:POOL,2:AUTH,3:MINT,4:WSOL},8)
        child['data']=_encode(_discriminator('create_pool')+b'\0\0')
        tx=transaction([parent],inner=[child])
        sig='fixture-migration'
        idx=32
    else:
        raise ValueError(role)
    tx['transaction']['message']['accountKeys']=[dict(pubkey=a,signer=(a==ROOT)) for a in (ROOT,MINT,POOL,AUTH,WSOL,PUMP,PUMP_SWAP)]
    tx['transaction']['signatures']=[sig]
    tx.update(slot=500000000,transactionIndex=idx,blockTime=1798000000,version='legacy')
    return tx

LAUNCH=load('fixture_launch')
MIGRATION=load('fixture_migration')
MIGRATION_SIG=MIGRATION['transaction']['signatures'][0]
AUTH=pool_authority(MINT)
BUYER=base58(b'B'*32)
PAYER=base58(b'P'*32)
UNRELATED=base58(b'U'*32)


def linked_trade():
    trade=ix(PUMP_SWAP,'buy_v2',{0:POOL,1:BUYER,3:MINT,5:WALLET},17)
    tx=transaction([trade])
    tx['transaction']['message']['accountKeys']=[dict(pubkey=a,signer=(a==BUYER)) for a in [BUYER,MINT,WALLET,POOL,OTHER]]
    tx['transaction']['signatures']=['linked-buy']
    tx['meta']['preTokenBalances']=[dict(balance(20,owner=BUYER,mint=MINT))]
    tx['meta']['postTokenBalances']=[dict(balance(33,owner=BUYER,mint=MINT))]
    tx.update(slot=LAUNCH['slot']+5,transactionIndex=4,blockTime=int(time.time()),version='legacy')
    return tx


def unrelated_migration():
    # Synthetic unrelated fee payer, canonical CPI layout in the synthetic fixture.
    tx=load('fixture_migration')
    def substitute(obj):
        if isinstance(obj,dict):
            return {k:substitute(v) for k,v in obj.items()}
        if isinstance(obj,list):
            return [substitute(v) for v in obj]
        return PAYER if obj==ROOT else obj
    tx=substitute(tx)
    tx['transaction']['signatures']=['external-migration']
    tx['transactionIndex']=32
    return tx


def seed(store):
    store.add_watch(ROOT,'Fixture')
    store.toggle(ROOT,True)
    stamp=LAUNCH['blockTime']
    store.ingest(ROOT,dict(signature='fund-buyer',slot=LAUNCH['slot']-1,tx_index=1,ts=stamp-1),
                 [dict(wallet=ROOT,to=BUYER,amount_sol=2,ordinal=0)],[])
    store.ingest(ROOT,dict(signature=LAUNCH['transaction']['signatures'][0],slot=LAUNCH['slot'],tx_index=31,ts=stamp),
                 [],verified_pump(LAUNCH))


class ControlRpc:
    urls=('fixture',)
    def __init__(self,body):
        self.body=body
        self.signature=body['transaction']['signatures'][0]
        self.calls=[]
    def call(self,method,params):
        self.calls.append((method,params))
        if method=='getSignaturesForAddress':
            if params[0]!=AUTH:
                raise AssertionError('Mass pool/mint history was queried')
            return [dict(signature='failed',slot=self.body['slot']+1,blockTime=self.body['blockTime']+1,err='failed'),
                    dict(signature=self.signature,slot=self.body['slot'],blockTime=self.body['blockTime'],err=None)]
        if method=='getTransaction':
            if params[0]!=self.signature:
                raise AssertionError('Non-migration body requested')
            return self.body
        if method=='getBlock':
            return {'signatures':[f'block-{i}' for i in range(32)]+[self.signature]}
        raise AssertionError(method)


class PoolIsolationTests(unittest.TestCase):
    def setUp(self):
        folder=tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.store=WatchStore(Path(folder.name)/'test.sqlite')
        seed(self.store)

    def test_pda_against_documented_example_and_synthetic_migration(self):
        example='7LSsEoJGhLeZzGvDofTdNg7M3JttxQqGWNLo6vWMpump'
        self.assertEqual(pool_authority(example),'9XDYTfQKwW8sHPqnFdUreMmtmffmkHVPGTNV2e3LKxNW')
        self.assertEqual(canonical_pool(example),'GseMAnNDvntR5uFePZ51yZBXzNSn7GdFPkfHwfr6d77J')
        self.assertEqual(canonical_pool(MINT),POOL)
        event,=verified_pump(MIGRATION)
        self.assertTrue(event['pool_verified'])
        self.assertEqual(event['pool'],POOL)

    def test_noop_or_spoof_cannot_authorize_pool(self):
        no_op=load('fixture_migration')
        no_op['meta']['innerInstructions']=[]
        self.assertEqual(len(parse_pump(no_op)),1)
        self.assertEqual(verified_pump(no_op),[])
        wrong=load('fixture_migration')
        wrong['transaction']['message']['instructions'][0]['accounts'][10]=UNRELATED
        self.assertEqual(verified_pump(wrong),[])
        forged={**parse_pump(MIGRATION)[0],'pool':UNRELATED,'pool_verified':True,'quote_mint':WSOL}
        self.store.ingest(ROOT,dict(signature='forged',slot=LAUNCH['slot']+1,tx_index=1,ts=LAUNCH['blockTime']+1),[],[forged])
        self.assertEqual(self.store.rows("SELECT pool_verified FROM launches"),[dict(pool_verified=0)])

    def test_nonlinked_migrator_control_releases_linked_trade(self):
        rpc=ControlRpc(unrelated_migration())
        monitor=Monitor(self.store,rpc,offline=True)
        self.addCleanup(monitor.close)
        self.assertEqual(parse_pump(linked_trade())[0]['wallet'],BUYER)
        self.assertTrue(monitor.ingest_yellowstone('linked-buy',linked_trade()))
        self.assertEqual(self.store.rows("SELECT * FROM signals WHERE kind='buy'"),[])
        monitor.migrations.sync()
        self.assertIn(AUTH,monitor.stream_controls())
        self.assertNotIn(MINT,monitor.stream_addresses())
        self.assertNotIn(POOL,monitor.stream_addresses())
        for _ in range(4):
            monitor.migrations.step()
            if self.store.rows("SELECT pool_verified FROM launches")[0]['pool_verified']:
                break
        self.assertEqual(self.store.rows("SELECT pool,pool_verified,pool_signature FROM launches"),
                         [dict(pool=POOL,pool_verified=1,pool_signature='external-migration')])
        self.assertEqual(self.store.rows("SELECT wallet,quantity,signature,live FROM signals WHERE kind='buy'"),
                         [dict(wallet=BUYER,quantity='13',signature='linked-buy',live=1)])
        self.assertEqual(set(self.store.known_wallets(ROOT)),{ROOT,BUYER})
        self.assertEqual([method for method,_ in rpc.calls],['getSignaturesForAddress','getTransaction','getBlock'])
        self.assertEqual(rpc.calls[0][1][0],AUTH)
        self.assertEqual(monitor.migrations.state()['verified'],1)

    def test_legacy_revalidation_uses_exact_migration_signature(self):
        with self.store.write() as db:
            db.execute("UPDATE launches SET pool=?,pool_signature=?,pool_slot=?,pool_tx_index=?,pool_ordinal=0 WHERE master=?",
                       (POOL,MIGRATION_SIG,LAUNCH['slot'],32,ROOT))
        rpc=ControlRpc(MIGRATION)
        monitor=Monitor(self.store,rpc,offline=True)
        self.addCleanup(monitor.close)
        self.assertTrue(monitor.ingest_yellowstone('linked-buy',linked_trade()))
        self.assertEqual(self.store.rows("SELECT * FROM signals WHERE kind='buy'"),[])
        monitor.migrations.sync()
        self.assertTrue(monitor.migrations.step())
        self.assertEqual(self.store.rows("SELECT pool_verified,pool_signature FROM launches"),
                         [dict(pool_verified=1,pool_signature=MIGRATION_SIG)])
        self.assertEqual([method for method,_ in rpc.calls],['getTransaction','getBlock'])
        self.assertEqual(rpc.calls[0][1],[MIGRATION_SIG,{'encoding':'jsonParsed','maxSupportedTransactionVersion':1,'commitment':'confirmed'}])
        self.assertEqual(len(self.store.rows("SELECT * FROM signals WHERE kind='buy'")),1)

    def test_proven_pool_edge_is_preserved_but_never_polled_as_wallet(self):
        self.store.ingest(ROOT,dict(signature='pool-edge',slot=LAUNCH['slot']-1,tx_index=2,ts=LAUNCH['blockTime']-1),
                          [dict(wallet=ROOT,to=POOL,amount_sol=1,ordinal=0)],[])
        rpc=ControlRpc(unrelated_migration())
        monitor=Monitor(self.store,rpc,offline=True)
        self.addCleanup(monitor.close)
        self.assertIn(POOL,self.store.known_wallets(ROOT))
        self.store.advance(ROOT,POOL,'old-pool-cursor')
        with self.store.write() as db:
            db.execute("INSERT INTO ingest_scan(master,address,checkpoint,phase) VALUES(?,?,?,'drain')",
                       (ROOT,POOL,'old-pool-cursor'))
            db.execute("INSERT INTO ingest_backlog(master,address,signature,slot,seq,failed,block_time) VALUES(?,?,?,?,?,?,?)",
                       (ROOT,POOL,'old-pool-trade',LAUNCH['slot']+30,1,0,LAUNCH['blockTime']+5))
        monitor.migrations.sync()
        for _ in range(4):
            monitor.migrations.step()
            if self.store.rows("SELECT pool_verified FROM launches")[0]['pool_verified']:
                break
        self.assertNotIn(POOL,monitor.stream_wallets())
        self.assertIn(POOL,self.store.known_wallets(ROOT))
        self.assertEqual(self.store.cursor(ROOT,POOL),'old-pool-cursor')
        self.assertEqual(self.store.rows("SELECT signature FROM retired_token_backlog"),[dict(signature='old-pool-trade')])
        self.assertEqual(self.store.rows("SELECT * FROM ingest_backlog"),[])
        self.assertEqual(len(self.store.rows("SELECT * FROM flow_evidence WHERE recipient=?",(POOL,))),1)

    def test_archive_10000_token_pool_backlog_preserves_wallet_cursors_and_evidence(self):
        monitor=Monitor(self.store,ControlRpc(MIGRATION),offline=True)
        self.addCleanup(monitor.close)
        paused=base58(b'Q'*32)
        self.store.add_watch(paused,'Paused')
        with self.store.write() as db:
            db.execute("UPDATE launches SET pool=?,pool_signature=?,pool_slot=?,pool_tx_index=?,pool_ordinal=0 WHERE master=?",
                       (POOL,MIGRATION_SIG,LAUNCH['slot'],32,ROOT))
            for address in (POOL,MINT,BUYER):
                db.execute("INSERT INTO ingest_scan(master,address,checkpoint,phase) VALUES(?,?,?,'drain')",
                           (ROOT,address,'old-'+address))
            db.executemany("INSERT INTO ingest_backlog(master,address,signature,slot,seq,failed,block_time) VALUES(?,?,?,?,?,?,?)",
                           [(ROOT,POOL,f'pool-{i}',100+i,i,0,100) for i in range(8000)]+
                           [(ROOT,MINT,f'mint-{i}',100+i,i,0,100) for i in range(2000)]+
                           [(ROOT,BUYER,f'buy-{i}',100+i,i,0,100) for i in range(87)]+
                           [(paused,paused,f'paused-{i}',100+i,i,0,100) for i in range(31)])
        for address in (ROOT,POOL,MINT,BUYER):
            self.store.advance(ROOT,address,'retained-'+address)
        before_events=self.store.rows("SELECT event_key FROM signals ORDER BY id")
        before_edges=self.store.rows("SELECT master,signature,ordinal FROM flow_evidence")
        reopened=Monitor(self.store,ControlRpc(MIGRATION),offline=True)
        self.addCleanup(reopened.close)
        counts=reopened.state(0)['monitor_health']
        self.assertEqual(counts['backlog_entries'],87)
        self.assertEqual(counts['paused_backlog_entries'],31)
        self.assertEqual(counts['total_backlog_entries'],118)
        self.assertEqual(counts['retired_token_backlog'],10000)
        self.assertEqual(counts['retired_token_scans'],2)
        self.assertEqual(self.store.rows("SELECT address,count(*) AS n FROM ingest_backlog GROUP BY address ORDER BY address"),
                         sorted([dict(address=BUYER,n=87),dict(address=paused,n=31)],key=lambda row:row['address']))
        self.assertEqual(self.store.rows("SELECT event_key FROM signals ORDER BY id"),before_events)
        self.assertEqual(self.store.rows("SELECT master,signature,ordinal FROM flow_evidence"),before_edges)
        for address in (ROOT,POOL,MINT,BUYER):
            self.assertEqual(self.store.cursor(ROOT,address),'retained-'+address)
        again=Monitor(self.store,ControlRpc(MIGRATION),offline=True)
        self.addCleanup(again.close)
        self.assertEqual(again.state(0)['monitor_health']['retired_token_backlog'],10000)
        self.assertEqual(again.poll_wallet(ROOT,POOL),'token_traffic_isolated')
        self.assertEqual(again.rpc.calls,[])


class SharedPoolRoutingTests(unittest.TestCase):
    def test_10000_unrelated_pool_transactions_do_not_enter_wallet_queue(self):
        folder=tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        tenants=TenantMonitors(Path(folder.name),ControlRpc(unrelated_migration()),offline=True)
        self.addCleanup(tenants.close)
        monitor=tenants.get('a'*32)
        seed(monitor.store)
        monitor.migrations.sync()
        other=tenants.get('b'*32)
        other.store.add_watch(UNRELATED,'Independent')
        # Other tenant is paused; neither history nor events can cross account boundaries.
        addresses=tenants.stream_addresses()
        self.assertIn(ROOT,addresses);self.assertIn(BUYER,addresses);self.assertIn(AUTH,addresses)
        self.assertNotIn(MINT,addresses);self.assertNotIn(POOL,addresses)
        noise={'transaction':{'message':{'accountKeys':[{'pubkey':POOL},{'pubkey':MINT},{'pubkey':UNRELATED},{'pubkey':PUMP_SWAP}]}}}
        before=time.perf_counter()
        for i in range(10000):
            tenants.dispatch_yellowstone('noise-'+str(i),noise)
        elapsed=time.perf_counter()-before
        self.assertEqual(monitor.yellowstone_queue.qsize(),0)
        self.assertEqual(monitor.yellowstone_stats['overflow'],0)
        self.assertEqual(len(monitor.store.rows("SELECT * FROM signals WHERE kind='buy'")),0)
        self.assertGreaterEqual(elapsed,0) # CPU-only timing, no live latency claim.
        tenants.dispatch_yellowstone('linked-buy',linked_trade())
        tenants.dispatch_yellowstone('external-migration',unrelated_migration())
        self.assertEqual(monitor.yellowstone_queue.qsize(),2)
        self.assertEqual(other.yellowstone_queue.qsize(),0)
        for _ in range(2):
            signature,tx=monitor.yellowstone_queue.get(timeout=.1)
            self.assertTrue(monitor.ingest_yellowstone(signature,tx))
        self.assertEqual(monitor.store.rows("SELECT signature,wallet,quantity FROM signals WHERE kind='buy'"),
                         [dict(signature='linked-buy',wallet=BUYER,quantity='13')])
        self.assertEqual(other.store.rows("SELECT * FROM signals"),[])


if __name__=='__main__':
    unittest.main()
