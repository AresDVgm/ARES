"""Loopback ARES polling, bounded lookups, and independent Telegram delivery."""
from __future__ import annotations

import json
import logging
import os
import queue
import threading
import time
from collections import deque, OrderedDict
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import build_opener, HTTPRedirectHandler, Request

from web_chain import read_transfers, parse_pump
from web_stream import HeliusStream, PriorityInbox, is_pump_transaction, transaction_keys
from web_history import HistoryScan, HistoryBusy
from web_migration import MigrationControl
from web_pool import verified_pump


class RpcFailure(Exception):
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


_opener = build_opener(NoRedirect())


class Rpc:
    def __init__(self, urls, *, fallback=(), interval=.16):
        def valid(url):
            try:
                parsed=urlparse(url)
                return parsed.scheme=='https' and bool(parsed.hostname) and not parsed.username and not parsed.password and not parsed.fragment
            except (TypeError,ValueError):return False
        self.primary=tuple(dict.fromkeys(url for url in urls if valid(url)))
        self.fallback=tuple(dict.fromkeys(url for url in fallback if valid(url) and url not in self.primary))
        self.urls=self.primary+self.fallback
        self.lock=threading.Lock()
        self.next_request=0.0
        self.interval=max(.16,float(interval))
        self.choice=0
        self.cooldown={}
        self.history_retry_at=0.0
        self.history_gate=threading.Lock()
        self.history_next=0.0
        self.background_lock=threading.Lock()
        self.background_waiting={'history':0.0,'control':0.0}
        self.control_streak=0
        self.public_cache=OrderedDict()
        self.public_cache_lock=threading.Lock()
        self.public_inflight={}

    def _reserve(self,tried):
        rejected=set()
        for _ in range(len(self.urls)):
            with self.lock:
                now=time.monotonic()
                ordered=self.primary[self.choice:]+self.primary[:self.choice]
                available=[url for url in ordered+self.fallback if url not in tried and url not in rejected and self.cooldown.get(url,0)<=now]
                if not available:return None
                url=available[0]
                if url in self.primary:self.choice=(self.primary.index(url)+1)%len(self.primary)
                delay=max(0,self.next_request-now)
                self.next_request=now+delay+self.interval
            if delay:time.sleep(delay)
            with self.lock:
                if self.cooldown.get(url,0)<=time.monotonic():return url
            rejected.add(url)
        return None

    def _request(self,url,method,params):
        request=Request(url,data=json.dumps(dict(jsonrpc='2.0',id=1,method=method,params=params)).encode(),
                        headers={'Content-Type':'application/json'},method='POST')
        with _opener.open(request,timeout=9) as response:
            payload=json.loads(response.read(5*1024*1024))
        if not isinstance(payload,dict) or 'error' in payload or 'result' not in payload:
            error=payload.get('error') if isinstance(payload,dict) else None
            code=error.get('code') if isinstance(error,dict) else None
            diagnostic=f'JSON-RPC {code}' if type(code) is int else 'invalid response'
            raise RpcFailure(f'{method}: {diagnostic}')
        return payload['result']

    def _background_request(self,lane,request,*args):
        # Both background lanes share the existing RPC allowance. A pending migration gets
        # three slots per historical slot when both are busy; live requests use neither gate.
        now=time.monotonic()
        with self.background_lock:
            self.background_waiting[lane]=now+max(2,self.interval*4)
            other='history' if lane=='control' else 'control'
            if self.background_waiting[other]>now and ((lane=='control' and self.control_streak>=3) or
                    (lane=='history' and self.control_streak<3)):
                raise HistoryBusy
        if not self.history_gate.acquire(blocking=False):
            raise HistoryBusy
        try:
            if time.monotonic()<self.history_next:
                raise HistoryBusy
            with self.background_lock:
                self.background_waiting[lane]=0
                self.control_streak=min(3,self.control_streak+1) if lane=='control' else 0
            try:
                return request(*args)
            finally:
                self.history_next=time.monotonic()+max(.25,self.interval*3)
        finally:
            self.history_gate.release()

    def history_request(self,request,*args):
        return self._background_request('history',request,*args)

    def control_request(self,request,*args):
        return self._background_request('control',request,*args)

    def remember_transaction(self, signature, tx):
        # Public chain payloads only; no watch or tenant state enters this shared cache.
        if (isinstance(tx,dict) and (tx.get('transaction') or {}).get('signatures',[None])[0]==signature and
            tx.get('version','legacy') in ('legacy',0,1)):
            with self.public_cache_lock:
                self.public_cache[signature]=tx
                self.public_cache.move_to_end(signature)
                while len(self.public_cache)>2048:
                    self.public_cache.popitem(last=False)

    def transaction(self,signature,*,history=False,control=False):
        while True:
            with self.public_cache_lock:
                if signature in self.public_cache:
                    self.public_cache.move_to_end(signature)
                    return self.public_cache[signature]
                pending=self.public_inflight.get(signature)
                if pending is None:
                    pending=threading.Event()
                    self.public_inflight[signature]=pending
                    break
            if history:
                raise HistoryBusy
            if not pending.wait(12):
                raise RpcFailure('getTransaction: shared request timed out')
        try:
            params=[signature,{'encoding':'jsonParsed','maxSupportedTransactionVersion':1,'commitment':'confirmed'}]
            tx=(self.control_request(self.call,'getTransaction',params) if control else
                self.history_request(self.call,'getTransaction',params) if history else self.call('getTransaction',params))
            if tx is not None:
                self.remember_transaction(signature,tx)
            return tx
        finally:
            with self.public_cache_lock:
                self.public_inflight.pop(signature,None)
                pending.set()

    def history_window(self,address,lower,upper,cursor,limit):
        return self.history_request(self._history_window,address,lower,upper,cursor,limit)

    def _history_window(self,address,lower,upper,cursor,limit):
        hosts={'mainnet.helius-rpc.com','rpc.helius.xyz'}
        # A filtered pagination token remains provider-local. One endpoint serves the whole window;
        # if it fails, standard RPC starts its own pagination, never reuses that token.
        eligible=[url for url in self.primary if urlparse(url).hostname in hosts]
        if not eligible or self.history_retry_at>time.monotonic():
            return None
        url=self._reserve(set(self.urls)-{eligible[0]})
        if url is None:
            return None
        options={'transactionDetails':'full','encoding':'jsonParsed','maxSupportedTransactionVersion':1,
                 'commitment':'confirmed','sortOrder':'asc','limit':limit,
                 'filters':{'blockTime':{'gte':lower,'lte':upper},'status':'succeeded','tokenAccounts':'none'}}
        if cursor:
            options['paginationToken']=cursor
        try:
            return self._request(url,'getTransactionsForAddress',[address,options])
        except (RpcFailure,URLError,TimeoutError,ValueError,OSError) as exc:
            with self.lock:
                if isinstance(exc,HTTPError) and exc.code==429:
                    retry=exc.headers.get('Retry-After','') if exc.headers else ''
                    seconds=min(300,max(1,int(retry))) if retry.isascii() and retry.isdigit() and len(retry)<8 else 30
                    for endpoint in self.urls:
                        if urlparse(endpoint).hostname==urlparse(url).hostname:
                            self.cooldown[endpoint]=max(self.cooldown.get(endpoint,0),time.monotonic()+seconds)
                else:
                    self.history_retry_at=time.monotonic()+60
            return None

    def helius_history(self, address, lower_slot, upper_slot, limit=100):
        # The proprietary method never goes to a standard RPC fallback.
        # Request a single bounded page; missing records use standard recovery.
        hosts={'mainnet.helius-rpc.com','rpc.helius.xyz'}
        eligible={url for url in self.primary if urlparse(url).hostname in hosts}
        if not eligible or self.history_retry_at>time.monotonic():
            return None
        url=self._reserve(set(self.urls)-eligible)
        if url is None:
            return None
        method='getTransactionsForAddress'
        try:
            return self._request(url,method,[address,{'transactionDetails':'full',
                'encoding':'jsonParsed','maxSupportedTransactionVersion':1,
                'commitment':'finalized','sortOrder':'asc','limit':limit,
                'filters':{'slot':{'gte':lower_slot,'lte':upper_slot},
                           'status':'any','tokenAccounts':'none'}}])
        except (RpcFailure,URLError,TimeoutError,ValueError,OSError) as exc:
            with self.lock:
                if isinstance(exc,HTTPError) and exc.code==429:
                    retry=exc.headers.get('Retry-After','') if exc.headers else ''
                    seconds=min(300,max(1,int(retry))) if retry.isascii() and retry.isdigit() and len(retry)<8 else 30
                    affected=[u for u in self.urls if urlparse(u).hostname==urlparse(url).hostname]
                else:
                    # An unsupported proprietary method must not disable normal RPC.
                    self.history_retry_at=time.monotonic()+300
                    return None
                for endpoint in affected:
                    self.cooldown[endpoint]=max(self.cooldown.get(endpoint,0),time.monotonic()+seconds)
            return None

    def call(self,method,params):
        if not self.urls:raise RpcFailure('No configured RPC')
        tried=set();last=None;empty=False
        # All current ARES methods are read-only. Never replay a mutation on failover.
        repeatable=method in {'getSignaturesForAddress','getTransaction','getBlock','getTokenSupply','getTokenAccountsByOwner','getSlot','getBlockTime','getHealth','getBalance','getAccountInfo'}
        for _ in range(len(self.urls) if repeatable else 1):
            url=self._reserve(tried)
            if url is None:break
            tried.add(url)
            try:
                result=self._request(url,method,params)
                if result is None and method in {'getTransaction','getBlock'}:
                    empty=True;continue
                return result
            except (RpcFailure,URLError,TimeoutError,ValueError,OSError) as exc:
                seconds=10
                if isinstance(exc,HTTPError):
                    if exc.code==429:
                        retry=exc.headers.get('Retry-After','') if exc.headers else ''
                        seconds=min(300,max(1,int(retry))) if retry.isascii() and retry.isdigit() and len(retry)<8 else 30
                    elif exc.code in (401,403):seconds=300
                    diagnostic=f'HTTP {exc.code}'
                elif isinstance(exc,RpcFailure):diagnostic=str(exc).removeprefix(method+': ')
                else:diagnostic='transport or response error'
                # Provider URLs and provider exception messages never enter logs.
                last=RpcFailure(f'{method}: {diagnostic}')
                with self.lock:
                    # Keys from one provider may share a quota. Cool the entire host on 429.
                    affected=[u for u in self.urls if urlparse(u).hostname==urlparse(url).hostname] if isinstance(exc,HTTPError) and exc.code==429 else [url]
                    for endpoint in affected:self.cooldown[endpoint]=max(self.cooldown.get(endpoint,0),time.monotonic()+seconds)
        if empty:return None
        if last:raise last from None
        raise RpcFailure(f'{method}: all RPC providers cooling down')


class Monitor:
    def __init__(self, store, rpc, *, offline=False, telegram_token='', telegram_chat='', telegram=False):
        self.store, self.rpc, self.offline = store,rpc,offline
        self.telegram_token, self.telegram_chat = telegram_token,telegram_chat
        self.telegram = bool(telegram and not offline and telegram_token and telegram_chat)
        self.stop_event=threading.Event()
        self.log_lock=threading.Lock()
        self.logs=deque(maxlen=150)
        self.log_times={}
        self.status={}
        self.cache=OrderedDict()
        self.cache_lock=threading.RLock()
        self.block_times=OrderedDict()
        self.urgent_until={}
        self.priority_cache={}
        self.urgent_lock=threading.Lock()
        self.stream_delays={lane:deque(maxlen=1024) for lane in ("pump","ordinary")}
        self.delay_lock=threading.Lock()
        self.round_robin={}
        self.address_status={}
        self.lookup_slots=threading.BoundedSemaphore(2)
        self.worker=None
        self.flow_worker=None
        self.flow_wake=threading.Event()
        self.delivery=None
        self.block_orders=OrderedDict()
        self.history_stats={'pages':0,'records':0,'estimated_credits':0,'matched':0,'fallbacks':0}
        self.history_retry={}
        self.transaction_indexes=OrderedDict()
        self.history_round_robin={}
        self.stream_wake=threading.Event()
        self.stream_thread=None
        self.stream_ingest_thread=None
        self.stream_ingest_wake=threading.Event()
        self.yellowstone_feed=None
        self.yellowstone_queue=PriorityInbox(512)
        self.yellowstone_worker=None
        self.yellowstone_stats={'queued':0,'ingested':0,'deferred':0,'overflow':0}
        stream_url=os.environ.get('ARES_STREAM_URL','').strip()
        self.stream=(HeliusStream(stream_url,self.stream_addresses,self.stream_ingest_wake,
                                  self.stop_event,self.log) if stream_url and not offline else None)
        with store.write() as db:
            db.executescript('''
                CREATE TABLE IF NOT EXISTS ingest_scan (
                    master TEXT NOT NULL, address TEXT NOT NULL,
                    checkpoint TEXT, before_sig TEXT, newest TEXT,
                    next_seq INTEGER NOT NULL DEFAULT 0,
                    phase TEXT NOT NULL DEFAULT 'scan',
                    retry_at INTEGER NOT NULL DEFAULT 0,
                    initial_anchor INTEGER NOT NULL DEFAULT 0,
                    anchor_slot INTEGER,
                    anchor_seen INTEGER NOT NULL DEFAULT 0,
                    PRIMARY KEY(master,address));
                CREATE TABLE IF NOT EXISTS ingest_backlog (
                    master TEXT NOT NULL, address TEXT NOT NULL, signature TEXT NOT NULL,
                    slot INTEGER NOT NULL, seq INTEGER NOT NULL, failed INTEGER NOT NULL,
                    block_time INTEGER,
                    PRIMARY KEY(master,address,signature));
                CREATE INDEX IF NOT EXISTS ingest_replay
                    ON ingest_backlog(master,address,slot,seq);
                CREATE TABLE IF NOT EXISTS retired_token_backlog(
                    master TEXT NOT NULL,address TEXT NOT NULL,signature TEXT NOT NULL,slot INTEGER NOT NULL,
                    seq INTEGER NOT NULL,failed INTEGER NOT NULL,block_time INTEGER,retired_at INTEGER NOT NULL,
                    reason TEXT NOT NULL,PRIMARY KEY(master,address,signature));
                CREATE TABLE IF NOT EXISTS retired_token_scans(
                    master TEXT NOT NULL,address TEXT NOT NULL,scan_json TEXT NOT NULL,retired_at INTEGER NOT NULL,
                    reason TEXT NOT NULL,PRIMARY KEY(master,address));
            ''')
            scan_columns={r[1] for r in db.execute('PRAGMA table_info(ingest_scan)')}
            if 'initial_anchor' not in scan_columns:
                db.execute('ALTER TABLE ingest_scan ADD COLUMN initial_anchor INTEGER NOT NULL DEFAULT 0')
            if 'anchor_slot' not in scan_columns:
                db.execute('ALTER TABLE ingest_scan ADD COLUMN anchor_slot INTEGER')
            if 'anchor_seen' not in scan_columns:
                db.execute('ALTER TABLE ingest_scan ADD COLUMN anchor_seen INTEGER NOT NULL DEFAULT 0')
            columns={r[1] for r in db.execute('PRAGMA table_info(ingest_backlog)')}
            if 'block_time' not in columns:
                db.execute('ALTER TABLE ingest_backlog ADD COLUMN block_time INTEGER')
        self.history=HistoryScan(self)
        self.migrations=MigrationControl(self)
        self._retire_token_scans()

    def _wallet_addresses(self,master):
        known=self.store.known_wallets(master)
        # A proven token mint or canonical program PDA is not a wallet, even if a SOL
        # edge to it exists. Preserve that edge and every retained cursor as evidence.
        token_roles={row['address'] for row in self.store.rows("""SELECT mint AS address FROM launches WHERE master=?
            UNION SELECT pool FROM launches WHERE master=? AND pool_verified=1 AND pool IS NOT NULL""",(master,master))}
        return [address for address in known if address==master or address not in token_roles]

    def _token_scope(self,master,address):
        if address==master or address in self._wallet_addresses(master):
            return False
        return bool(self.store.rows("""SELECT 1 FROM launches WHERE master=? AND (mint=? OR pool=?)
            UNION SELECT 1 FROM migrations WHERE master=? AND pool=?""",(master,address,address,master,address)))

    def _retire_token_scans(self):
        rows=self.store.rows("""WITH tokens AS (
            SELECT master,mint AS address FROM launches UNION SELECT master,pool FROM launches WHERE pool IS NOT NULL
            UNION SELECT master,pool FROM migrations)
            SELECT t.master,t.address FROM tokens t WHERE EXISTS(SELECT 1 FROM ingest_scan s
                WHERE s.master=t.master AND s.address=t.address) OR EXISTS(SELECT 1 FROM ingest_backlog b
                WHERE b.master=t.master AND b.address=t.address)""")
        targets=[(row['master'],row['address']) for row in rows
                 if self._token_scope(row['master'],row['address'])]
        if not targets:
            return
        now=int(time.time())
        with self.store.write() as db:
            db.execute("BEGIN IMMEDIATE")
            for master,address in targets:
                scan=db.execute("SELECT * FROM ingest_scan WHERE master=? AND address=?",(master,address)).fetchone()
                if scan:
                    db.execute("INSERT OR REPLACE INTO retired_token_scans VALUES(?,?,?,?,?)",
                               (master,address,json.dumps(dict(scan),separators=(',',':')),now,'wallet_scope_only'))
                db.execute("""INSERT OR IGNORE INTO retired_token_backlog(master,address,signature,slot,seq,failed,
                    block_time,retired_at,reason) SELECT master,address,signature,slot,seq,failed,block_time,?,?
                    FROM ingest_backlog WHERE master=? AND address=?""",(now,'wallet_scope_only',master,address))
                db.execute("DELETE FROM ingest_backlog WHERE master=? AND address=?",(master,address))
                db.execute("DELETE FROM ingest_scan WHERE master=? AND address=?",(master,address))
        for master,address in targets:
            self.address_status.pop((master,address),None)

    def log(self, message, level='info', *, throttle=0):
        with self.log_lock:
            now=int(time.time())
            if now-self.log_times.get(message,0)<throttle:
                return
            self.log_times[message]=now
            self.logs.appendleft(dict(ts=now,level=level,message=message))
        logging.info('%s: %s',level,message)

    def start(self):
        if self.offline:
            self.log('Offline mode: no chain or Telegram requests.')
            return
        if not self.rpc.urls:
            self.log('RPC not configured; no live monitoring.', 'warning')
            return
        self.flow_worker=threading.Thread(target=self._run_flow_alerts,name='ares-flow-alerts',daemon=True)
        self.flow_worker.start()
        self.worker=threading.Thread(target=self.run,name='ares-poll',daemon=True)
        self.worker.start()
        self.history.start()
        self.migrations.start()
        if self.stream:
            self.stream_thread=threading.Thread(target=self.stream.run,name='ares-stream',daemon=True)
            self.stream_thread.start()
            self.stream_ingest_thread=threading.Thread(target=self._run_stream,name="ares-stream-ingest",daemon=True)
            self.stream_ingest_thread.start()
        if self.telegram:
            self.delivery=threading.Thread(target=self.run_telegram,name='ares-telegram',daemon=True)
            self.delivery.start()

    def enable_yellowstone(self, feed):
        if self.offline:
            return
        self.yellowstone_feed=feed
        self.yellowstone_worker=threading.Thread(target=self._run_yellowstone,name='ares-yellowstone-ingest',daemon=True)
        self.yellowstone_worker.start()

    def stream_wallets(self):
        roots=[watch['address'] for watch in self.store.watches() if watch['active']]
        addresses=[]
        for root in roots:
            known=self._wallet_addresses(root)
            ranked=self._ranked_wallets(root)
            addresses.extend(address for address in ranked if address in known)
            addresses.extend(known)
        return tuple(dict.fromkeys(roots+addresses))

    def enqueue_yellowstone(self, signature, tx):
        try:
            if self.yellowstone_queue.put_nowait((signature,tx)):
                self.yellowstone_stats['queued']+=1
        except queue.Full:
            self.yellowstone_stats['overflow']+=1
            self.log('Yellowstone queue full; RPC recovery remains active.','warning',throttle=30)

    def ingest_yellowstone(self, signature, tx):
        keys=transaction_keys(tx)
        masters=[watch['address'] for watch in self.store.watches() if watch['active']
                 and keys.intersection(self._wallet_addresses(watch['address']))]
        controls=self.migrations.matches(keys)
        if not masters and not controls:
            return False
        if is_pump_transaction(tx):
            for master in masters:
                self._mark_urgent(master,keys.intersection(self._wallet_addresses(master)))
        transfers,pump=read_transfers(tx),verified_pump(tx,parse_pump(tx))
        if not masters and not any(ev['kind']=='migration' and any(ev['mint'] in mints for mints in controls.values()) for ev in pump):
            return True
        if not transfers and not pump:
            return True
        stamp=tx.get('blockTime')
        if stamp is None:
            stamp=self._block_time(tx['slot'])
        if type(stamp) is not int or stamp<=0:
            return False
        index=tx['transactionIndex']
        if type(index) is not int or index<0:
            return False
        if index==0 and self._order(tx['slot']).get(signature)!=0:
            return False
        # Stream positions cannot replace authoritative recovery indexes.
        with self.cache_lock:
            cached_order=self.block_orders.get(tx['slot'])
            cached_index=self.transaction_indexes.get(signature)
            if ((cached_order is not None and cached_order.get(signature)!=index) or
                (cached_index is not None and cached_index!=(tx['slot'],index))):
                return False
        record=dict(signature=signature,slot=tx['slot'],tx_index=index,ts=stamp)
        fresh=abs(int(time.time())-stamp)<=180
        for master in masters:
            historical=self.history.is_historical(master,stamp,tx['slot'],index)
            self.store.ingest(master,dict(record,historical=True) if historical else record,transfers,pump,
                              telegram=self.telegram and fresh and not historical)
        for master,mints in controls.items():
            if master in masters:
                continue
            for event in pump:
                if event['kind']=='migration' and event['mint'] in mints:
                    historical=self.history.is_historical(master,stamp,tx['slot'],index)
                    self.store.confirm_migration(master,dict(record,historical=historical),event,telegram=self.telegram)
        if transfers and masters:
            self.flow_wake.set()
        if any(event['kind']=='migration' for event in pump):
            self._retire_token_scans()
        if any(event['kind'] in ('migration','launch','buy','sell') for event in pump):
            self.migrations.wake.set()
        return True

    def _run_yellowstone(self):
        while not self.stop_event.is_set():
            try:
                signature,tx=self.yellowstone_queue.get(timeout=.25)
            except queue.Empty:
                continue
            try:
                if self.ingest_yellowstone(signature,tx):
                    self.yellowstone_stats['ingested']+=1
                    self._record_stream_delay(tx)
                else:
                    self.yellowstone_stats['deferred']+=1
            except Exception:
                self.yellowstone_stats['deferred']+=1
                self.log('Yellowstone transaction deferred to RPC recovery.','warning',throttle=30)

    def close(self):
        self.stop_event.set()
        self.stream_wake.set()
        self.stream_ingest_wake.set()
        self.flow_wake.set()
        self.history.wake.set()
        self.migrations.wake.set()
        for thread in (self.worker,self.flow_worker,self.history.thread,self.migrations.thread,self.stream_thread,self.stream_ingest_thread,self.delivery,self.yellowstone_worker):
            if thread and thread is not threading.current_thread():thread.join(timeout=12)

    def clear_panel(self, action, master=None):
        if action=='logs':
            if master is not None:
                raise ValueError('Unexpected master wallet.')
        else:
            self.store.clear_panel(action,master)
        if action in ('logs','dashboard'):
            with self.log_lock:
                self.logs.clear()
                self.log_times.clear()
        return {'ok':True}

    def state(self, after):
        result=self.store.state(after)
        for watch in result['watches']:
            watch['active']=bool(watch['active'])
            watch['status']=('paused' if not watch['active'] else 'offline' if self.offline else
                             'needs_rpc' if not self.rpc.urls else self.status.get(watch['address'],'starting'))
        with self.log_lock:
            result['logs']=list(self.logs)
        result['stream_status']=self.yellowstone_feed.status if self.yellowstone_feed else self.stream.status if self.stream else 'off'
        result['telegram_enabled']=self.telegram
        now=int(time.time())
        pending=self.store.rows("""SELECT count(*) AS n,MIN(b.block_time) AS oldest FROM ingest_backlog b
            JOIN watches w ON w.address=b.master WHERE w.active=1""")[0]
        all_pending=self.store.rows("SELECT count(*) AS n FROM ingest_backlog")[0]['n']
        retired=self.store.rows("SELECT count(*) AS n FROM retired_token_backlog")[0]['n']
        retired_scans=self.store.rows("SELECT count(*) AS n FROM retired_token_scans")[0]['n']
        result['monitor_health']={'worker_alive':bool(self.worker and self.worker.is_alive()),
                                  'flow_worker_alive':bool(self.flow_worker and self.flow_worker.is_alive()),
                                  'commitment':'confirmed','provisional':True,'backlog_entries':pending['n'],
                                  'paused_backlog_entries':all_pending-pending['n'],'total_backlog_entries':all_pending,
                                  'retired_token_backlog':retired,'retired_token_scans':retired_scans,
                                  'migration_control':self.migrations.state(),
                                  'history_recovery':dict(self.history_stats),
                                  'yellowstone':dict(self.yellowstone_stats),
                                  'stream_processing':self._stream_processing_stats(),
                                  'historical_scan':self.history.state(),
                                  'oldest_pending_age_sec':max(0,now-pending['oldest']) if pending['oldest'] is not None else None,
                                  'address_status':[{'master':master,'address':address,'status':value[0],'last_checked':value[1]}
                                    for (master,address),value in list(self.address_status.items())]}
        return result

    def get_transaction(self, signature, *, history=False, control=False):
        with self.cache_lock:
            if signature in self.cache:
                self.cache.move_to_end(signature)
                return self.cache[signature]
        if getattr(type(self.rpc),'transaction',None):
            tx=self.rpc.transaction(signature,history=history,control=control)
        else:
            tx=self.rpc.call('getTransaction',[signature,{'encoding':'jsonParsed','maxSupportedTransactionVersion':1,
                                                          'commitment':'confirmed'}])
        if tx is not None:
            if tx.get('version','legacy') not in ('legacy',0,1):
                raise RpcFailure('getTransaction: unsupported response version')
            with self.cache_lock:
                self.cache[signature]=tx
                if len(self.cache)>512:
                    self.cache.popitem(last=False)
        return tx

    def stream_controls(self):
        return self.migrations.addresses()

    def stream_addresses(self):
        return tuple(dict.fromkeys(self.stream_wallets()+self.stream_controls()))[:4000]

    def _block_time(self, slot):
        with self.cache_lock:
            if slot in self.block_times:
                self.block_times.move_to_end(slot)
                return self.block_times[slot]
        stamp=self.rpc.call('getBlockTime',[slot])
        if type(stamp) is int and stamp>0:
            with self.cache_lock:
                self.block_times[slot]=stamp
                if len(self.block_times)>512:
                    self.block_times.popitem(last=False)
        return stamp

    def _order(self, slot, *, history=False, control=False):
        with self.cache_lock:
            if slot in self.block_orders:
                self.block_orders.move_to_end(slot)
                return self.block_orders[slot]
        try:
            params=[slot,{'transactionDetails':'signatures','rewards':False,
                          'commitment':'confirmed','maxSupportedTransactionVersion':1}]
            block=(self.rpc.control_request(self.rpc.call,'getBlock',params) if control and getattr(type(self.rpc),'control_request',None) else
                   self.rpc.history_request(self.rpc.call,'getBlock',params) if history and getattr(type(self.rpc),'history_request',None) else self.rpc.call('getBlock',params))
        except RpcFailure as exc:
            self.log(f'Exact block order deferred: {exc}','warning',throttle=30)
            return {}
        if not block or not isinstance(block.get('signatures'),list):
            return {}
        signatures=block['signatures']
        if not signatures or not all(isinstance(sig,str) for sig in signatures) or len(set(signatures))!=len(signatures):
            return {}
        order={sig:index for index,sig in enumerate(signatures)}
        with self.cache_lock:
            self.block_orders[slot]=order
            if len(self.block_orders)>96:
                self.block_orders.popitem(last=False)
        return order

    def _initial_anchor(self, master, address):
        if address==master:
            return None
        # Only wallet funding anchors belong to routine recovery. Migration has its own proof lane.
        candidates=self.store.rows("""SELECT signature,slot,tx_index,ordinal FROM links
            WHERE master=? AND address=? ORDER BY slot,tx_index,ordinal""",(master,address))
        return candidates[0] if candidates else None

    def _checkpoint(self, master, address):
        current=self.store.rows("SELECT * FROM ingest_scan WHERE master=? AND address=?",(master,address))
        if current:
            scan=current[0]
            if scan['checkpoint'] is not None or not self._initial_anchor(master,address):
                return scan
            # Upgrade an interrupted pre-anchor bootstrap: rescan to the link and
            # keep the durable cursor unchanged. Already-ingested evidence is idempotent.
            with self.store.write() as db:
                db.execute("DELETE FROM ingest_backlog WHERE master=? AND address=?",(master,address))
                db.execute("DELETE FROM ingest_scan WHERE master=? AND address=?",(master,address))
        previous=self.store.cursor(master,address)
        anchor=self._initial_anchor(master,address) if not previous else None
        with self.store.write() as db:
            db.execute("INSERT OR IGNORE INTO ingest_scan(master,address,checkpoint,initial_anchor,anchor_slot) "
                       "VALUES(?,?,?,?,?)",(master,address,previous or (anchor['signature'] if anchor else None),
                                            int(bool(anchor)),anchor['slot'] if anchor else None))
        return self._checkpoint(master,address)

    def _scan_page(self, scan):
        master,address=scan['master'],scan['address']
        startup_cutoff=None
        if master==address and not scan['checkpoint']:
            self.history.ensure(master)
            startup_cutoff=self.history.activation(master)
        limit=1000 if startup_cutoff is not None else 50 if scan['checkpoint'] else 8
        options={'limit':limit,'commitment':'confirmed'}
        if scan['before_sig']:
            options['before']=scan['before_sig']
        batch=self.rpc.call('getSignaturesForAddress',[address,options])
        if not isinstance(batch,list):
            raise ValueError('Signature history shape')
        staged=[]
        reached=False
        newest=scan['newest'] or (batch[0]['signature'] if batch else None)
        prev_sig=scan['before_sig']
        seq=scan['next_seq']
        passed_anchor=False
        anchor_seen=bool(scan['anchor_seen'])
        for row in batch:
            signature,slot=row['signature'],row['slot']
            if not isinstance(signature,str) or not signature or type(slot) is not int or signature==prev_sig:
                raise ValueError('Signature pagination did not advance')
            if startup_cutoff is not None and type(row.get('blockTime')) is int and row['blockTime']<startup_cutoff:
                reached=True
                break
            at_checkpoint=signature==scan['checkpoint']
            if at_checkpoint and not scan['initial_anchor']:
                reached=True
                break
            if scan['initial_anchor'] and slot<scan['anchor_slot']:
                # A confirmed linking transaction must appear in this address history.
                # Passing its slot without the signature is a gap, not completeness.
                passed_anchor=True
                reached=anchor_seen
                break
            prev_sig=signature
            seq+=1
            if startup_cutoff is None or row.get('err') is None:
                staged.append((master,address,signature,slot,seq,int(row.get('err') is not None),
                               row.get('blockTime')))
            if at_checkpoint:
                if slot!=scan['anchor_slot']:
                    raise ValueError('Anchor transaction slot conflicts with linking evidence')
                anchor_seen=True
        if scan['initial_anchor'] and anchor_seen and len(batch)<limit:
            reached=True
        missing=bool(scan['checkpoint'] and not reached and (len(batch)<limit or passed_anchor))
        # Keep the old cursor and the staged records. Retry against a restored RPC history.
        if startup_cutoff is not None:
            phase='drain' if reached or len(batch)<limit else 'scan'
        else:
            phase=('drain' if reached or not scan['checkpoint'] else 'gap' if missing else 'scan')
        retry=int(time.time())+30 if missing else 0
        # A partial page is retried using the incoming boundary, not the last newly read signature.
        before=scan['before_sig'] if missing else prev_sig
        # INSERT OR IGNORE makes retrying a partial page idempotent.
        with self.store.write() as db:
            if startup_cutoff is not None:
                self.history.live_boundary(db,master)
            db.executemany("INSERT OR IGNORE INTO ingest_backlog"
                           "(master,address,signature,slot,seq,failed,block_time) VALUES(?,?,?,?,?,?,?)",staged)
            db.execute("UPDATE ingest_scan SET before_sig=?,newest=?,next_seq=?,phase=?,retry_at=?,anchor_seen=? "
                       "WHERE master=? AND address=?",(before,newest,seq,phase,retry,int(anchor_seen),master,address))
        return phase

    def _prefetch_backlog(self, master, address):
        fetch=getattr(self.rpc,'helius_history',None)
        if not fetch or self.history_retry.get((master,address),0)>time.monotonic():
            return
        rows=self.store.rows(
            "SELECT signature,slot,failed,block_time FROM ingest_backlog "
            "WHERE master=? AND address=? ORDER BY slot,seq DESC LIMIT 100",
            (master,address))
        with self.cache_lock:
            wanted={row['signature']:row for row in rows
                    if not row['failed'] and row['signature'] not in self.cache}
        if len(wanted)<10:
            return
        lower=min(row['slot'] for row in wanted.values())
        upper=max(row['slot'] for row in wanted.values())
        page=fetch(address,lower,upper)
        if page is None:
            self.history_retry[(master,address)]=time.monotonic()+30
            self.history_stats['fallbacks']+=1
            return
        self.history_stats['pages']+=1
        records=page.get('data') if isinstance(page,dict) else None
        if not isinstance(records,list) or len(records)>100:
            self.history_retry[(master,address)]=time.monotonic()+30
            self.history_stats['fallbacks']+=1
            return
        self.history_stats['records']+=len(records)
        self.history_stats['estimated_credits']+=max(10,10*((len(records)+99)//100))
        matched={}
        indexes={}
        positions={}
        try:
            for tx in records:
                signature=tx['transaction']['signatures'][0]
                slot,index=tx['slot'],tx['transactionIndex']
                if (not isinstance(signature,str) or not signature
                        or type(slot) is not int or not lower<=slot<=upper
                        or type(index) is not int or index<0
                        or tx.get('version','legacy') not in ('legacy',0,1)
                        or not isinstance(tx.get('meta'),dict)):
                    raise ValueError('History transaction shape')
                position=(slot,index)
                if position in positions and positions[position]!=signature:
                    raise ValueError('History order conflict')
                positions[position]=signature
                if signature not in wanted:
                    continue
                row=wanted[signature]
                if (slot!=row['slot'] or tx['meta'].get('err') is not None
                        or tx.get('blockTime') is None
                        or (row['block_time'] is not None and tx['blockTime']!=row['block_time'])
                        or (signature in indexes and indexes[signature]!=index)):
                    raise ValueError('History conflicts with scanned signature')
                with self.cache_lock:
                    cached_order=self.block_orders.get(slot)
                if cached_order is not None and cached_order.get(signature)!=index:
                    raise ValueError('History conflicts with exact block order')
                matched[signature]=tx
                indexes[signature]=index
        except (KeyError,IndexError,TypeError,ValueError):
            self.history_retry[(master,address)]=time.monotonic()+30
            self.history_stats['fallbacks']+=1
            return
        # A partial page is only a cache hint. It cannot change a scan or cursor.
        # Never resume a Helius continuation token on another provider.
        if set(matched)!=set(wanted):
            self.history_retry[(master,address)]=time.monotonic()+30
            self.history_stats['fallbacks']+=1
        self.history_stats['matched']+=len(matched)
        with self.cache_lock:
            for signature,tx in matched.items():
                self.cache[signature]=dict(tx)
                self.transaction_indexes[signature]=(tx['slot'],indexes[signature])
            while len(self.cache)>512:
                self.cache.popitem(last=False)
            while len(self.transaction_indexes)>512:
                self.transaction_indexes.popitem(last=False)

    def _entry_order(self, entries, checkpoint=None):
        slot=entries[0]['slot']
        signatures={entry['signature'] for entry in entries}
        if checkpoint:
            signatures.add(checkpoint)
        with self.cache_lock:
            indexes={signature:self.transaction_indexes[signature][1]
                     for signature in signatures
                     if signature in self.transaction_indexes and self.transaction_indexes[signature][0]==slot}
        if set(indexes)==signatures and len(set(indexes.values()))==len(indexes):
            return indexes
        return self._order(slot)

    def _ingest_entry(self, master, entry, order):
        signature=entry['signature']
        if entry['failed']:
            return True
        tx=self.stream.hint(signature) if self.stream else None
        if tx and tx.get('slot')==entry['slot'] and tx.get('blockTime') is None and entry['block_time'] is not None:
            tx=dict(tx,blockTime=entry['block_time'])
        if (not tx or tx.get('slot')!=entry['slot'] or tx.get('blockTime') is None or
                (entry['block_time'] is not None and tx.get('blockTime')!=entry['block_time'])):
            tx=self.get_transaction(signature)
        if tx is None:
            return False
        if (tx.get('blockTime') is None or tx.get('slot')!=entry['slot'] or
                (entry['block_time'] is not None and tx.get('blockTime')!=entry['block_time'])):
            self.log('Transaction missing time or with conflicting slot; cursor retained','warning',throttle=60)
            return False
        observed_at=int(tx['blockTime'])
        record=dict(signature=signature,slot=entry['slot'],ts=observed_at)
        transfers, pump=read_transfers(tx),verified_pump(tx,parse_pump(tx))
        if transfers or pump:
            index=(order or self._entry_order([entry])).get(signature)
            if index is not None:
                record['tx_index']=index
            else:
                self.block_orders.pop(entry['slot'],None)
                self.log('Exact transaction order unavailable in slot '+str(entry['slot'])+'; evidence queued for retry.',
                         'warning',throttle=60)
                return False
            fresh=abs(int(time.time())-observed_at)<=180
            if self.history.is_historical(master,observed_at,entry['slot'],index):
                record['historical']=True
                fresh=False
            self.store.ingest(master,record,transfers,pump,telegram=self.telegram and fresh)
            if transfers:
                self.flow_wake.set()
            if any(event['kind']=='migration' for event in pump):
                self._retire_token_scans()
            if pump:
                self.migrations.wake.set()
        return True

    def _drain(self, master, address, budget=8):
        self._prefetch_backlog(master,address)
        for _ in range(budget):
            if self.stop_event.is_set():
                return 'catching_up'
            entries=self.store.rows(
                "SELECT * FROM ingest_backlog WHERE master=? AND address=? AND slot=("
                "SELECT MIN(slot) FROM ingest_backlog WHERE master=? AND address=?) ORDER BY seq DESC",
                (master,address,master,address))
            if not entries:
                scan=self._checkpoint(master,address)
                with self.store.write() as db:
                    if scan['newest']:
                        db.execute("INSERT INTO cursors(master,address,signature) VALUES(?,?,?) "
                                   "ON CONFLICT(master,address) DO UPDATE SET signature=excluded.signature",
                                   (master,address,scan['newest']))
                    db.execute("DELETE FROM ingest_scan WHERE master=? AND address=?",(master,address))
                return 'running'
            scan=self._checkpoint(master,address)
            at_anchor_slot=bool(scan['initial_anchor'] and entries[0]['slot']==scan['anchor_slot'])
            order=self._entry_order(entries,scan['checkpoint'] if at_anchor_slot else None) if len(entries)>1 or at_anchor_slot else None
            if (at_anchor_slot or len(entries)>1) and (not order
                               or (at_anchor_slot and scan['checkpoint'] not in order)
                               or any(row['signature'] not in order for row in entries)):
                self.block_orders.pop(entries[0]['slot'],None)
                return 'missing_transaction'
            if order:
                entries.sort(key=lambda row:order.get(row['signature'],float('inf')))
            entry=entries[0]
            before_anchor=at_anchor_slot and order[entry['signature']]<order[scan['checkpoint']]
            if not before_anchor and not self._ingest_entry(master,entry,order):
                return 'missing_transaction'
            # A crash here only replays this idempotent transaction, never skips it.
            with self.store.write() as db:
                db.execute("DELETE FROM ingest_backlog WHERE master=? AND address=? AND signature=?",
                           (master,address,entry['signature']))
        return 'catching_up'

    def poll_wallet(self, master, address, *, budget=8):
        if master in self.store.excluded or address in self.store.excluded:
            return 'excluded'
        if self._token_scope(master,address):
            self._retire_token_scans()
            return 'token_traffic_isolated'
        scan=self._checkpoint(master,address)
        for _ in range(2):
            if self.stop_event.is_set():
                return 'catching_up'
            if scan['phase']=='drain':
                return self._drain(master,address,budget)
            if scan['phase']=='gap' and scan['retry_at']>int(time.time()):
                return 'history_gap'
            if self._scan_page(scan)=='gap':
                self.log('RPC history does not reach retained checkpoint for '+address[:8]
                         +'; cursor unchanged. Use an archival RPC if this persists.',
                         'warning',throttle=60)
                return 'history_gap'
            scan=self._checkpoint(master,address)
        return self._drain(master,address,budget) if scan['phase']=='drain' else 'catching_up'

    def _record_stream_delay(self, tx):
        received=tx.get('streamReceivedAt')
        if type(received) not in (int,float):
            return
        elapsed=max(0,(time.time()-received)*1000)
        with self.delay_lock:
            self.stream_delays['pump' if is_pump_transaction(tx) else 'ordinary'].append(elapsed)

    def _stream_processing_stats(self):
        with self.delay_lock:
            snapshots={lane:sorted(samples) for lane,samples in self.stream_delays.items()}
        return {lane:{'samples':len(samples),'p95_ms':round(samples[(95*len(samples)-1)//100],1) if samples else None}
                for lane,samples in snapshots.items()}

    def _ranked_wallets(self, master):
        priorities=getattr(self.store,'monitor_priorities',None)
        if priorities is None:
            return ()
        now=time.monotonic()
        with self.urgent_lock:
            cached=self.priority_cache.get(master)
        if cached and cached[0]>now:
            return cached[1]
        ranked=tuple(row['address'] for row in sorted(priorities(master),key=lambda row:(-row['priority'],row['address']))
                     if row['active'] and row['address']!=master)
        with self.urgent_lock:
            self.priority_cache[master]=(now+5,ranked)
        return ranked

    def _mark_urgent(self, master, keys):
        # Only known active addresses are selected by _poll_candidates.
        expiry=time.monotonic()+30
        with self.urgent_lock:
            for address in keys:
                self.urgent_until[(master,address)]=expiry
            if len(self.urgent_until)>8192:
                self.urgent_until={key:until for key,until in self.urgent_until.items() if until>time.monotonic()}

    def _run_stream(self):
        while not self.stop_event.is_set():
            if not self.stream.pending.qsize():
                self.stream_ingest_wake.wait(.25)
            self.stream_ingest_wake.clear()
            try:
                if self._ingest_stream(self.store.watches()):
                    self.stream_wake.set()
            except Exception:
                self.log('Stream ingestion deferred to RPC recovery.','warning',throttle=60)

    def _ingest_stream(self, watched):
        if not self.stream:
            return
        batch=self.stream.take_pending(8)
        if not batch:
            return
        trackers={}
        for watch in watched:
            if watch['active']:
                master=watch['address']
                trackers[master]=set(self._wallet_addresses(master))
        for signature,tx in batch:
            if self.stop_event.is_set():
                return
            try:
                keys=transaction_keys(tx)
                masters=[master for master,addresses in trackers.items() if keys&addresses]
                controls=self.migrations.matches(keys)
                if not masters and not controls:
                    continue
                if is_pump_transaction(tx):
                    for master in masters:
                        self._mark_urgent(master,keys & trackers[master])
                transfers=read_transfers(tx)
                pump=[event for event in verified_pump(tx,parse_pump(tx)) if event['kind'] not in {'buy','sell'}]
                # Buy/sell facts use the checkpoint replay path. Direct publication of a
                # later stream trade could incorrectly win an earlier catch-up trade.
                if not masters and not any(ev['kind']=='migration' and any(ev['mint'] in mints for mints in controls.values()) for ev in pump):
                    continue
                if not transfers and not pump:
                    continue
                if tx.get('blockTime') is None:
                    confirmed=self.get_transaction(signature)
                    if not confirmed or confirmed.get('slot')!=tx['slot']:
                        continue
                    tx=confirmed
                    transfers=read_transfers(tx)
                    pump=[event for event in verified_pump(tx,parse_pump(tx)) if event['kind'] not in {'buy','sell'}]
                if tx.get('blockTime') is None or not (transfers or pump):
                    continue
                record=dict(signature=signature,slot=tx['slot'],ts=int(tx['blockTime']))
                index=self._order(tx['slot']).get(signature)
                if index is None:
                    continue
                record['tx_index']=index
                fresh=abs(int(time.time())-record['ts'])<=180
                for master in masters:
                    historical=self.history.is_historical(master,record['ts'],record['slot'],record['tx_index'])
                    self.store.ingest(master,dict(record,historical=True) if historical else record,transfers,pump,
                                      telegram=self.telegram and fresh and not historical)
                for master,mints in controls.items():
                    if master in masters:
                        continue
                    for event in pump:
                        if event['kind']=='migration' and event['mint'] in mints:
                            historical=self.history.is_historical(master,record['ts'],record['slot'],record['tx_index'])
                            self.store.confirm_migration(master,dict(record,historical=historical),event,telegram=self.telegram)
                self._record_stream_delay(tx)
                if transfers and masters:
                    self.flow_wake.set()
                if any(event['kind']=='migration' for event in pump):
                    self._retire_token_scans()
                if pump:
                    self.migrations.wake.set()
            except (RpcFailure,KeyError,TypeError,ValueError):
                self.log('Stream transaction deferred to RPC recovery.','warning',throttle=60)
        return True

    def _poll_candidates(self, master, addresses):
        scans={row['address']:row['phase'] for row in self.store.rows(
            "SELECT address,phase FROM ingest_scan WHERE master=?",(master,))}
        fresh=[address for address in addresses if address not in scans]
        historical=[address for address in addresses if address in scans]
        selected=[]
        # Reserve at least half the child slots for historical recovery when both
        # lanes are populated. Never reorder transactions within an address.
        for pool,cursors in ((fresh,self.round_robin),(historical,self.history_round_robin)):
            if not pool:
                continue
            count=min(len(pool),2 if fresh and historical else 4)
            offset=cursors.get(master,0)
            rotated=[pool[(offset+i)%len(pool)] for i in range(len(pool))]
            now=time.monotonic()
            with self.urgent_lock:
                urgent=next((address for address in rotated[count-1:]
                             if self.urgent_until.get((master,address),0)>now),None) if count>1 else None
            if urgent is None and count>1:
                remaining=set(rotated[count-1:])
                urgent=next((address for address in self._ranked_wallets(master) if address in remaining),None)
            fair_count=count-1 if urgent else count
            selected.extend(rotated[:fair_count])
            if urgent:
                selected.append(urgent)
            cursors[master]=offset+fair_count
        return [(address,2 if address in scans else 8) for address in selected]

    def _flush_flow_alerts(self):
        try:
            self.store.flush_distributions(telegram=self.telegram)
        except Exception:
            self.log('Pending flow alerts could not be flushed.','warning',throttle=30)

    def _run_flow_alerts(self):
        while not self.stop_event.is_set():
            self.flow_wake.wait(1)
            self.flow_wake.clear()
            if self.stop_event.wait(.15):
                break
            self._flush_flow_alerts()

    def _poll_address(self, master, address, budget):
        try:
            state=self.poll_wallet(master,address,budget=budget)
        except RpcFailure as exc:
            state='rpc_error'
            self.log('RPC error for '+address[:8]+': '+str(exc)+'; retained last processed cursor.','warning',throttle=30)
        except (KeyError,TypeError,ValueError):
            state='data_error'
            self.log('Transaction shape could not be verified for '+address[:8]+'.','error',throttle=30)
        except Exception:
            state='error'
            self.log('Monitor error for '+address[:8]+'; inspect local diagnostics.','error',throttle=30)
        self.address_status[(master,address)]=(state,int(time.time()))

    def run(self):
        self.log('Chain polling started.')
        while not self.stop_event.is_set():
            try:
                watched=self.store.watches()
                if self.stream and not self.stream_ingest_thread:
                    self._ingest_stream(watched)
            except Exception:
                self.log('Monitor iteration could not read local state; retrying.','warning',throttle=30)
                self.stop_event.wait(1);continue
            for watch in watched:
                if not watch['active'] or self.stop_event.is_set():
                    continue
                master=watch['address']
                try:
                    self.history.ensure(master)
                    root_recovering=bool(self.store.rows(
                        'SELECT 1 FROM ingest_scan WHERE master=? AND address=?',(master,master)))
                    self._poll_address(master,master,2 if root_recovering else 8)
                    children=self._wallet_addresses(master)[1:]
                    addresses=list(dict.fromkeys(children))
                    for address,budget in self._poll_candidates(master,addresses):
                        if self.stop_event.is_set():
                            break
                        self._poll_address(master,address,budget)
                    children=self._wallet_addresses(master)[1:]
                    addresses=list(dict.fromkeys(children))
                    current=int(time.time())
                    states=[self.address_status.get((master,a),('catching_up',0)) for a in [master]+addresses]
                    names=[status if current-last<=120 else 'catching_up' for status,last in states]
                    self.status[master]=next((status for status in ('history_gap','missing_transaction','rpc_error','data_error','error','catching_up')
                                              if status in names),'running')
                except Exception:
                    self.status[master]='error'
                    self.log('Monitor could not read local state for '+master[:8]+'.','error',throttle=30)
            if self.flow_worker is None:
                self._flush_flow_alerts()
            self.stream_wake.wait(1.0)
            self.stream_wake.clear()
            self.stop_event.wait(.2)

    def check(self, address, trace):
        matches=self.store.matches(address)
        response={'address':address,'matches':matches,'candidates':[],'trace_status':'not_requested',
                  'exchange':self.store.exchange_labels.get(address),'service':self.store.service_labels.get(address)}
        if address in self.store.excluded:
            response['trace_status']='exchange_boundary' if response['exchange'] else 'service_boundary'
            return response
        if not trace:
            return response
        if self.offline or not self.rpc.urls:
            response['trace_status']='rpc_unavailable'
            return response
        if not self.lookup_slots.acquire(blocking=False):
            response['trace_status']='busy'
            return response
        seen={address}
        frontier=[address]
        budget=16
        try:
            for depth in (1,2):
                new_frontier=[]
                for recipient in frontier[:2]:
                    if budget<=0:
                        break
                    rows=self.rpc.call('getSignaturesForAddress',[recipient,{'limit':8,'commitment':'confirmed'}])
                    for row in rows:
                        if budget<=0:
                            break
                        if row.get('err') is not None:
                            continue
                        budget-=1
                        signature=row['signature']
                        tx=self.rpc.call('getTransaction',[signature,{'encoding':'jsonParsed',
                            'maxSupportedTransactionVersion':1,'commitment':'confirmed'}])
                        if not tx:
                            continue
                        if tx.get('version','legacy') not in ('legacy',0,1):
                            raise RpcFailure('getTransaction: unsupported response version')
                        for transfer in read_transfers(tx):
                            sender=transfer['wallet']
                            if transfer['to']!=recipient or sender in seen:
                                continue
                            seen.add(sender)
                            if sender not in self.store.excluded:
                                new_frontier.append(sender)
                            linked=self.store.matches(sender)
                            response['candidates'].append(dict(address=sender,depth=depth,signature=signature,
                                amount_sol=transfer['amount_sol'],matched_cluster=linked[0]['cluster'] if linked else None,
                                  exchange=self.store.exchange_labels.get(sender)))
                frontier=new_frontier
            response['trace_status']='bounded_scan'
        except RpcFailure as exc:
            response['trace_status']='partial_rpc_error'
            response['trace_error']=str(exc)
            self.log('Wallet trace deferred: '+str(exc),'warning',throttle=30)
        except (KeyError,TypeError,ValueError):
            response['trace_status']='partial_rpc_error'
            response['trace_error']='Transaction response could not be verified'
        finally:
            self.lookup_slots.release()
        return response

    def holdings(self, master, mint):
        if not self.store.rows('SELECT 1 FROM launches WHERE master=? AND mint=?',(master,mint)):
            raise ValueError('This mint was not verified as a pump.fun launch for this cluster.')
        if self.offline or not self.rpc.urls:
            raise ValueError('Live RPC is not available.')
        if not self.lookup_slots.acquire(blocking=False):
            raise ValueError('Another lookup is in progress.')
        addresses=self.store.known_wallets(master)
        raw_total=0
        checked=0
        try:
            supply=int(self.rpc.call('getTokenSupply',[mint,{'commitment':'confirmed'}])['value']['amount'])
            for address in addresses[:32]:
                try:
                    accounts=self.rpc.call('getTokenAccountsByOwner',[address,{'mint':mint},
                        {'encoding':'jsonParsed','commitment':'confirmed'}])['value']
                    subtotal=sum(int(row['account']['data']['parsed']['info']['tokenAmount']['amount'])
                                 for row in accounts)
                except (RpcFailure,KeyError,TypeError,ValueError):
                    continue
                raw_total+=subtotal
                checked+=1
        except (RpcFailure,KeyError,TypeError,ValueError):
            raise ValueError('The verified token supply could not be read.') from None
        finally:
            self.lookup_slots.release()
        pct=(100*raw_total/supply) if supply and checked and raw_total<=supply else None
        return dict(pct=pct,checked=checked,total=len(addresses),complete=checked==len(addresses) and pct is not None)

    def run_telegram(self):
        while not self.stop_event.is_set():
            try:
                row=self.store.claim_telegram()
                if not row:
                    self.stop_event.wait(.7)
                    continue
                self.send_telegram(row)
            except Exception:
                self.log('Telegram queue error; browser signals remain available.','error',throttle=30)
                self.stop_event.wait(2)

    def send_telegram(self,row):
        names={'sol':'SOL transfer','distribution':'SOL distribution','launch':'pump.fun launch',
               'buy':'Linked wallet bought','sell':'Linked wallet sold','accumulation':'SOL accumulation'}
        if row.get('distribution_mode')=='sequential': names['distribution']='Sequential SOL funding'
        lines=['ARES • '+names[row['kind']], 'Cluster: '+row['cluster'],
               'Time: '+time.strftime('%Y-%m-%d %H:%M:%S UTC',time.gmtime(row['ts'])),
               ('Receiver: ' if row['kind']=='accumulation' else 'Sender: ' if row['kind']=='distribution' else 'Wallet: ')+row['wallet']]
        if row['kind']=='distribution':
            lines.append(f"{row['transfer_count']} transfers to {row['recipient_count']} recipients")
            if row.get('distribution_mode')=='sequential':
                lines.append(f"Observed over {row['funding_span_sec']} seconds (5-minute window). Funding links do not establish fraud or common ownership.")
        elif row['kind']=='accumulation':
            lines.append(f"Observed incoming transfers from {row.get('sender_count',0)} distinct senders.")
        elif row['confidence']=='weak':
            lines.append('Weak funding link: common control not established.')
        elif row['confidence']=='corroborated':
            lines.append(f"Repeated funding evidence: {row['evidence_count']} transfer(s); ownership unknown.")
        if row['kind'] in ('distribution','accumulation') and row.get('linked_amount_sol') is not None:
            lines.append(f"Linked: {row.get('linked_amount_sol') or 0:.9g} SOL ({row.get('linked_count') or 0} wallets); unestablished: {row.get('unlinked_amount_sol') or 0:.9g} SOL ({row.get('unknown_count') or 0} wallets).")
        if row['mint']:
            lines.append('Mint: '+row['mint'])
        if row['destination'] and row['kind']!='accumulation':
            lines.append('To: '+row['destination'])
        if row['amount_sol'] is not None:
            lines.append('SOL: '+format(row['amount_sol'],'.9g'))
        if row['quantity'] is not None:
            from decimal import Decimal
            lines.append('Tokens: '+str(Decimal(row['quantity']).scaleb(-(row['decimals'] or 0))))
        lines.append('Venue: '+row['venue'])
        proofs=[row['signature']]+[event['signature'] for event in json.loads(row['evidence_json'])]
        lines.extend('https://explorer.solana.com/tx/'+sig for sig in list(dict.fromkeys(proofs))[:4])
        req=Request('https://api.telegram.org/bot'+self.telegram_token+'/sendMessage',method='POST',
                    headers={'Content-Type':'application/json'},data=json.dumps(
                        {'chat_id':self.telegram_chat,'text':'\n'.join(lines),
                         'link_preview_options':{'is_disabled':True}}).encode())
        try:
            with _opener.open(req,timeout=9) as response:
                sent=json.loads(response.read(65536)).get('ok')
            self.store.mark_telegram(row,'sent' if sent else 'failed')
        except HTTPError as exc:
            if exc.code==429 and row['attempts']<3:
                try:
                    retry=int(json.loads(exc.read(65536)).get('parameters',{}).get('retry_after',10))
                except (ValueError,TypeError):
                    retry=10
                self.store.mark_telegram(row,'pending',max(1,min(300,retry)))
            else:
                self.store.mark_telegram(row,'failed')
        except (URLError,TimeoutError,ValueError,OSError):
            # Unknown delivery must not cause duplicate external messages.
            self.store.mark_telegram(row,'unknown')
