
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from web_chain import parse_pump
from web_history import HistoryBusy, WINDOW
from web_runtime import Monitor, Rpc
from web_store import WatchStore
from web_yellowstone import base58
from ares_beta import TenantMonitors
import test_beta_isolation as beta

from test_web_chain import ix, transaction
from web_chain import PUMP

ROOT=base58(b'R'*32)
MINT=base58(b'M'*32)
SIG=base58(b'S'*64)
STAMP=1798000000
RTC=transaction([ix(PUMP,'create_v2',{0:MINT,5:ROOT},16)])
RTC['transaction']['message']['accountKeys']=[dict(pubkey=a,signer=(a==ROOT)) for a in (ROOT,MINT)]
RTC['transaction']['signatures']=[SIG]
RTC.update(slot=500000000,transactionIndex=31,blockTime=STAMP,version='legacy')


class StandardFixture:
    urls=('fixture',)
    def __init__(self,rows):
        self.rows=rows
        self.calls=[]
    def call(self,method,params):
        self.calls.append((method,params))
        if method=='getSignaturesForAddress':
            options=params[1]
            before=options.get('before')
            start=next((i+1 for i,row in enumerate(self.rows) if row['signature']==before),0)
            return self.rows[start:start+options['limit']]
        if method=='getTransaction':
            if params[0]!=SIG:
                raise AssertionError('Fetched a failed transaction body')
            return RTC
        if method=='getBlock':
            index=RTC['transactionIndex']
            return {'signatures':[f'block-{i}' for i in range(index)]+[SIG]}
        raise AssertionError(method)


class FilteredFixture(StandardFixture):
    def __init__(self,*,paged=False):
        super().__init__([])
        self.paged=paged
    def history_window(self,address,lower,upper,cursor,limit):
        self.calls.append(('filtered',(address,lower,upper,cursor,limit)))
        if not lower<=STAMP<=upper:
            raise AssertionError('Launch outside fixture window')
        if cursor:
            return {'data':[],'paginationToken':None}
        return {'data':[RTC],'paginationToken':f"{RTC['slot']}:{RTC['transactionIndex']}" if self.paged else None}


class HistoricalScanTests(unittest.TestCase):
    def setUp(self):
        self.folder=tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.store=WatchStore(Path(self.folder.name)/'fixture.sqlite')
        self.store.add_watch(ROOT,'RTC')
        self.store.toggle(ROOT,True)
        self.store.advance(ROOT,ROOT,'live-checkpoint')

    def make_monitor(self,rpc,now=STAMP+120):
        monitor=Monitor(self.store,rpc,offline=True)
        self.addCleanup(monitor.close)
        monitor.history.ensure(ROOT,now)
        # Fixture's synthetic live checkpoint is already resolved; exact explicit anchor is tested separately.
        with self.store.write() as db:
            db.execute("UPDATE history_scan SET ready=1,anchor_signature=NULL WHERE master=? AND address=?",(ROOT,ROOT))
        return monitor

    def finish(self,monitor,budget=50):
        for _ in range(budget):
            job=monitor.history.state()['jobs'][0]
            if job['status'] in ('complete','partial'):
                return job
            self.assertTrue(monitor.history.step(),job)
        self.fail(monitor.history.state())

    def assert_rtc(self,monitor):
        self.assertIn(('launch',ROOT,MINT),[(e['kind'],e['wallet'],e['mint']) for e in parse_pump(RTC)])
        self.assertEqual(self.store.rows("SELECT mint,signature,historical,live,telegram FROM signals WHERE kind='launch'"),
                         [dict(mint=MINT,signature=SIG,historical=1,live=0,telegram='off')])
        self.assertEqual(self.store.rows("SELECT * FROM signals WHERE kind='buy'"),[])
        self.assertEqual(self.store.cursor(ROOT,ROOT),'live-checkpoint')
        self.assertIsNone(self.store.claim_telegram())
        self.assertEqual(sum(event['historical'] for event in monitor.state(0)['events'] if event['kind']=='launch'),1)

    def test_rtc_filtered_history_finds_verified_launch_without_retroactive_delivery(self):
        monitor=self.make_monitor(FilteredFixture())
        with patch('web_store.time.time',return_value=STAMP+120):
            job=self.finish(monitor)
        self.assertEqual((job['status'],job['provider'],job['processed']),('complete','helius',1))
        self.assertEqual((job['covered_from'],job['covered_to']),(STAMP+120-WINDOW,STAMP+120))
        self.assert_rtc(monitor)
        self.assertEqual(len(monitor.rpc.calls),1)
        self.assertEqual(len(self.store.rows("SELECT * FROM launches")),1)
        monitor.history.sync()
        reopened=Monitor(self.store,monitor.rpc,offline=True)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.history.state()['jobs'][0]['status'],'complete')
        self.assert_rtc(reopened)

    def test_12000_failed_attempts_and_synthetic_launch_only_one_body_fetched(self):
        upper=STAMP+1200
        lower=upper-WINDOW
        target=9500
        rows=[]
        for i in range(12000):
            if i==target:
                rows.append(dict(signature=SIG,slot=RTC['slot'],blockTime=STAMP,err=None))
            else:
                rows.append(dict(signature=f'failed-{i}',slot=RTC['slot']+target-i,
                                 blockTime=STAMP+(target-i)//20,err={'InstructionError':[0,'Custom']}))
        rows.append(dict(signature='older-boundary',slot=RTC['slot']+target-len(rows),blockTime=lower-1,err='failed'))
        rpc=StandardFixture(rows)
        monitor=self.make_monitor(rpc,upper)
        job=self.finish(monitor)
        self.assertEqual((job['status'],job['provider'],job['processed'],job['failed_skipped'],job['scanned']),
                         ('complete','standard',1,11999,12001))
        self.assertEqual((job['covered_from'],job['covered_to']),(lower,upper))
        self.assertEqual([params[0] for method,params in rpc.calls if method=='getTransaction'],[SIG])
        self.assertEqual(sum(method=='getSignaturesForAddress' for method,_ in rpc.calls),13)
        self.assert_rtc(monitor)

    def test_rpc_exhaustion_is_partial_not_claimed_coverage(self):
        rpc=StandardFixture([dict(signature=SIG,slot=RTC['slot'],blockTime=STAMP,err=None)])
        monitor=self.make_monitor(rpc)
        job=self.finish(monitor)
        self.assertEqual((job['status'],job['reason']),('partial','archive_boundary_unverified'))
        self.assertIsNone(job['covered_from'])
        self.assertIsNone(job['covered_to'])
        self.assert_rtc(monitor)

    def test_pause_resume_restart_retains_staged_page(self):
        rpc=FilteredFixture(paged=True)
        monitor=self.make_monitor(rpc)
        self.assertTrue(monitor.history.step())
        self.assertEqual(monitor.history.state()['pending_entries'],1)
        monitor.history.control(ROOT,'pause')
        self.assertFalse(monitor.history.step())
        self.assertEqual(monitor.history.state()['jobs'][0]['status'],'paused')
        reopened=Monitor(self.store,rpc,offline=True)
        self.addCleanup(reopened.close)
        self.assertEqual(reopened.history.state()['pending_entries'],1)
        reopened.history.control(ROOT,'resume')
        job=self.finish(reopened)
        self.assertEqual(job['status'],'complete')
        self.assert_rtc(reopened)

    def test_live_bootstrap_keeps_independent_fixed_boundary(self):
        fresh='9xQeWvG816bUx9EPfEZhMNozwD1ZsL9dPncBfJbFww1'
        self.store.add_watch(fresh,'Fresh')
        self.store.toggle(fresh,True,active_limit=3)
        rpc=StandardFixture([dict(signature='newest',slot=RTC['slot'],blockTime=STAMP,err='failed')])
        monitor=Monitor(self.store,rpc,offline=True)
        self.addCleanup(monitor.close)
        monitor.history.ensure(fresh,STAMP-10)
        before=self.store.rows("SELECT ready,to_ts FROM history_scan WHERE master=?",(fresh,))[0]
        self.assertEqual(before,{'ready':1,'to_ts':STAMP-11})
        with patch('web_runtime.time.time',return_value=STAMP):
            monitor._scan_page(monitor._checkpoint(fresh,fresh))
        after=self.store.rows("SELECT ready,to_ts FROM history_scan WHERE master=?",(fresh,))[0]
        self.assertEqual(after,{'ready':1,'to_ts':STAMP-11})
        self.assertIsNone(self.store.cursor(fresh,fresh))

    def test_upgrade_with_existing_cursor_preserves_recent_live_signal(self):
        monitor=self.make_monitor(FilteredFixture(),STAMP+10)
        self.assertIsNone(monitor.history.activation(ROOT))
        with patch('web_runtime.time.time',return_value=STAMP+10):
            self.assertTrue(monitor.ingest_yellowstone(SIG,RTC))
        self.assertEqual(self.store.rows("SELECT historical,live FROM signals WHERE kind='launch'"),
                         [dict(historical=0,live=1)])
        self.assertEqual(self.store.cursor(ROOT,ROOT),'live-checkpoint')

    def test_exact_existing_live_cursor_bounds_upgrade_history(self):
        self.store.advance(ROOT,ROOT,SIG)
        monitor=Monitor(self.store,FilteredFixture(),offline=True)
        self.addCleanup(monitor.close)
        monitor.history.ensure(ROOT,STAMP+120)
        self.assertIsNone(monitor.history.activation(ROOT))
        self.assertTrue(monitor.history.step())
        anchor=self.store.rows("SELECT anchor_slot,anchor_index,to_ts,ready FROM history_scan WHERE master=?",(ROOT,))[0]
        self.assertEqual(anchor,dict(anchor_slot=RTC['slot'],anchor_index=RTC['transactionIndex'],to_ts=STAMP,ready=1))
        job=self.finish(monitor)
        self.assertEqual((job['status'],job['covered_to']),('complete',STAMP-1))
        self.assertEqual(self.store.cursor(ROOT,ROOT),SIG)
        self.assertEqual(self.store.rows("SELECT historical,live FROM signals WHERE kind='launch'"),
                         [dict(historical=1,live=0)])

    def test_new_watch_scans_all_post_activation_metadata_not_just_eight(self):
        folder=tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        store=WatchStore(Path(folder.name)/'new.sqlite')
        store.add_watch(ROOT,'New RTC')
        store.toggle(ROOT,True)
        rows=[dict(signature=f'new-failed-{i}',slot=RTC['slot']+1500-i,blockTime=STAMP+1,err='failed')
              for i in range(1500)]
        rows.extend([dict(signature=SIG,slot=RTC['slot'],blockTime=STAMP,err=None),
                     dict(signature='before-start',slot=RTC['slot']-1,blockTime=STAMP-1,err='failed')])
        rpc=StandardFixture(rows)
        monitor=Monitor(store,rpc,offline=True)
        self.addCleanup(monitor.close)
        monitor.history.ensure(ROOT,STAMP)
        with patch('web_runtime.time.time',return_value=STAMP+5):
            for _ in range(4):
                if monitor.poll_wallet(ROOT,ROOT)=='running':
                    break
        self.assertEqual(store.cursor(ROOT,ROOT),'new-failed-0')
        self.assertEqual(store.rows("SELECT mint,historical,live FROM signals WHERE kind='launch'"),
                         [dict(mint=MINT,historical=0,live=1)])
        self.assertEqual(monitor.history.state()['jobs'][0]['to_ts'],STAMP-1)
        self.assertEqual(sum(method=='getSignaturesForAddress' for method,_ in rpc.calls),2)
        self.assertEqual([params[0] for method,params in rpc.calls if method=='getTransaction'],[SIG])

    def test_history_replay_never_overwrites_already_live_signal(self):
        monitor=self.make_monitor(FilteredFixture(),STAMP+10)
        with patch('web_runtime.time.time',return_value=STAMP+10):
            self.assertTrue(monitor.ingest_yellowstone(SIG,RTC))
            self.finish(monitor)
        self.assertEqual(self.store.rows("SELECT signature,historical,live,telegram FROM signals WHERE kind='launch'"),
                         [dict(signature=SIG,historical=0,live=1,telegram='off')])

    def test_historical_distribution_never_live_even_recent(self):
        now=int(time.time())
        for i in range(3):
            recipient=base58(bytes([i+30])*32)
            self.store.ingest(ROOT,dict(signature=f'fund-{i}',slot=10+i,tx_index=1,ts=now-20+i,historical=True),
                              [dict(wallet=ROOT,to=recipient,amount_sol=1,ordinal=0)],[],telegram=True)
        self.store.flush_distributions(telegram=True,now=now)
        self.assertEqual(self.store.rows("SELECT historical,live,telegram FROM signals WHERE kind='distribution'"),
                         [dict(historical=1,live=0,telegram='off')])
        self.assertIsNone(self.store.claim_telegram())


class SharedHistoryTests(unittest.TestCase):
    def test_filtered_provider_request_and_background_quota(self):
        rpc=Rpc(['https://mainnet.helius-rpc.com/?api-key=fixture'],interval=.16)
        with patch.object(rpc,'_request',return_value={'data':[]}) as request:
            rpc.history_window(ROOT,STAMP-3600,STAMP,None,100)
            options=request.call_args.args[2][1]
            self.assertEqual(options['filters'],dict(blockTime={'gte':STAMP-3600,'lte':STAMP},
                                                     status='succeeded',tokenAccounts='none'))
            with self.assertRaises(HistoryBusy):
                rpc.history_window(ROOT,STAMP-3600,STAMP,None,100)
            # Live request does not wait on history allowance.
            rpc.call('getSlot',[])
            self.assertEqual(request.call_count,2)

    def test_two_tenants_share_only_public_signature_fetch(self):
        folder=tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        rpc=Rpc(['https://example.invalid/'])
        tenants=TenantMonitors(Path(folder.name)/'tenants',rpc,offline=True)
        self.addCleanup(tenants.close)
        a,b=tenants.get('a'*32),tenants.get('b'*32)
        a.store.add_watch(ROOT,'Private A')
        with patch.object(rpc,'_request',return_value=RTC) as request:
            self.assertEqual(a.get_transaction(SIG),RTC)
            self.assertEqual(b.get_transaction(SIG,history=True),RTC)
            self.assertEqual(request.call_count,1)
        self.assertEqual(b.store.watches(),[])
        self.assertEqual(b.history.state()['jobs'],[])
        self.assertEqual(b.store.rows("SELECT * FROM signals"),[])

    def test_real_beta_http_history_control_is_tenant_scoped(self):
        fixture=beta.BetaTests('test_registration_login_and_scoped_private_storage')
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        a,b=fixture.register(beta.ACCOUNT1),fixture.register(beta.ACCOUNT2)
        self.assertEqual(fixture.request('POST','/api/wallets',{'address':ROOT,'label':'RTC'},a)[0],200)
        self.assertEqual(fixture.request('POST','/api/history-control',{'master':ROOT,'action':'pause'},b)[0],400)
        self.assertEqual(fixture.request('POST','/api/history-control',{'master':ROOT,'action':'pause'},a)[0],200)
        snapshot=fixture.request('GET','/api/state',cookie=a)[1]
        self.assertEqual(snapshot['monitor_health']['historical_scan']['jobs'][0]['status'],'paused')
        self.assertEqual(fixture.request('GET','/api/state',cookie=b)[1]['monitor_health']['historical_scan']['jobs'],[])


if __name__=='__main__':
    unittest.main()
