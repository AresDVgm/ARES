
"""Independent bounded wallet history, with durable progress separate from live cursors."""
import json
import re
import threading
import time

from web_chain import read_transfers, parse_pump
from web_stream import transaction_keys
from web_pool import verified_pump

WINDOW=3600
MAX_WINDOW=6*WINDOW
MAX_SIGNATURES=20000
HELIUS_PAGE=100


class HistoryBusy(Exception):
    """The shared background RPC allowance is currently in use."""


class HistoryShape(Exception):
    """The source did not establish the requested history boundary."""


class HistoryScan:
    def __init__(self, monitor):
        self.monitor=monitor
        self.store=monitor.store
        self.rpc=monitor.rpc
        self.wake=threading.Event()
        self.thread=None
        with self.store.write() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS history_scan (
                    master TEXT NOT NULL,address TEXT NOT NULL,
                    from_ts INTEGER NOT NULL,to_ts INTEGER NOT NULL,started_ts INTEGER NOT NULL,live_started_ts INTEGER,
                    anchor_signature TEXT,anchor_slot INTEGER,anchor_index INTEGER,
                    phase TEXT NOT NULL DEFAULT 'queued',paused INTEGER NOT NULL DEFAULT 0,
                    ready INTEGER NOT NULL DEFAULT 0,provider TEXT NOT NULL DEFAULT 'helius',
                    cursor TEXT,last_slot INTEGER,last_index INTEGER,last_ts INTEGER,
                    page_end_ts INTEGER,terminal TEXT,reason TEXT,scanned INTEGER NOT NULL DEFAULT 0,
                    failed_skipped INTEGER NOT NULL DEFAULT 0,processed INTEGER NOT NULL DEFAULT 0,
                    covered_from INTEGER,covered_to INTEGER,retry_at INTEGER NOT NULL DEFAULT 0,
                    last_step REAL NOT NULL DEFAULT 0,PRIMARY KEY(master,address));
                CREATE TABLE IF NOT EXISTS history_backlog(
                    master TEXT NOT NULL,address TEXT NOT NULL,signature TEXT NOT NULL,
                    slot INTEGER NOT NULL,tx_index INTEGER,block_time INTEGER,body TEXT,
                    PRIMARY KEY(master,address,signature));
                CREATE INDEX IF NOT EXISTS history_backlog_order
                    ON history_backlog(master,address,slot,tx_index);
            """)
            columns={row['name'] for row in db.execute('PRAGMA table_info(history_scan)')}
            for name,kind in [('live_started_ts','INTEGER'),('anchor_signature','TEXT'),('anchor_slot','INTEGER'),('anchor_index','INTEGER')]:
                if name not in columns:
                    db.execute('ALTER TABLE history_scan ADD COLUMN '+name+' '+kind)

    def start(self):
        self.thread=threading.Thread(target=self.run,name='ares-history',daemon=True)
        self.thread.start()

    def ensure(self, master, now=None):
        now=int(time.time()) if now is None else int(now)
        if master in self.store.excluded:
            return
        if self.store.rows('SELECT 1 FROM history_scan WHERE master=? AND address=?',(master,master)):
            return
        anchor=self.store.cursor(master,master)
        with self.store.write() as db:
            db.execute("""INSERT OR IGNORE INTO history_scan(master,address,from_ts,to_ts,started_ts,ready,live_started_ts,anchor_signature)
                SELECT ?,?,?,?,?,?,?,? WHERE EXISTS(SELECT 1 FROM watches WHERE address=?)""",
                (master,master,now-WINDOW,now if anchor else now-1,now,int(anchor is None),None if anchor else now,anchor,master))
        self.wake.set()

    def live_boundary(self, db, master):
        # New watches use a disjoint second boundary; live scans fetch every signature at/after activation.
        db.execute("""UPDATE history_scan SET ready=1
            WHERE master=? AND address=? AND ready=0 AND anchor_signature IS NULL AND phase='queued'""",(master,master))
        self.wake.set()

    def activation(self, master):
        rows=self.store.rows("SELECT live_started_ts FROM history_scan WHERE master=? AND address=?",(master,master))
        return rows[0]['live_started_ts'] if rows else None

    def is_historical(self,master,stamp,slot,index):
        rows=self.store.rows("""SELECT live_started_ts,anchor_slot,anchor_index FROM history_scan
            WHERE master=? AND address=?""",(master,master))
        if not rows:
            return False
        root=rows[0]
        if root['live_started_ts'] is not None:
            return stamp<root['live_started_ts']
        return root['anchor_slot'] is not None and (slot,index)<=(root['anchor_slot'],root['anchor_index'])

    def control(self,master,action):
        if action not in ('pause','resume','extend'):
            raise ValueError('Choose pause, resume or extend history.')
        if not any(w['address']==master for w in self.store.watches()):
            raise ValueError('Wallet not on the watchlist.')
        self.ensure(master)
        with self.store.write() as db:
            if action=='extend':
                root=db.execute("SELECT * FROM history_scan WHERE master=? AND address=?",(master,master)).fetchone()
                if not root or db.execute("SELECT 1 FROM history_scan WHERE master=? AND phase NOT IN ('complete','partial')",(master,)).fetchone():
                    raise ValueError('Wait for the current history scan to finish.')
                if root['started_ts']-root['from_ts']>=MAX_WINDOW:
                    raise ValueError('History extension limit: six hours.')
                lower=max(root['started_ts']-MAX_WINDOW,root['from_ts']-WINDOW)
                db.execute("DELETE FROM history_backlog WHERE master=?",(master,))
                # Revisit the wider window; store evidence and logical alerts remain idempotent.
                db.execute("DELETE FROM history_scan WHERE master=? AND address<>?",(master,master))
                empty=lower>root['to_ts']
                db.execute("""UPDATE history_scan SET from_ts=?,phase=?,paused=0,provider='helius',
                    cursor=NULL,last_slot=NULL,last_index=NULL,last_ts=NULL,page_end_ts=NULL,terminal=NULL,
                    reason=?,scanned=0,failed_skipped=0,processed=0,covered_from=NULL,covered_to=NULL,retry_at=0,
                    last_step=0 WHERE master=? AND address=?""",(lower,'partial' if empty else 'queued',
                        'live_recovery_owns_window' if empty else None,master,master))
            else:
                db.execute("UPDATE history_scan SET paused=?,retry_at=0 WHERE master=?",
                           (int(action=='pause'),master))
        self.wake.set()
        return {'ok':True}

    def sync(self):
        for watch in self.store.watches():
            master=watch['address']
            if not watch['active'] or master in self.store.excluded:
                continue
            self.ensure(master)
            roots=self.store.rows("SELECT * FROM history_scan WHERE master=? AND address=?",(master,master))
            if not roots or not roots[0]['ready']:
                continue
            root=roots[0]
            if root['reason']=='live_recovery_owns_window':
                continue
            known=set(self.monitor._wallet_addresses(master))
            if len(known)<=1:
                continue
            links=self.store.rows("""SELECT l.address,f.ts FROM links l JOIN flow_evidence f ON f.master=l.master
               AND f.signature=l.signature AND f.ordinal=l.ordinal WHERE l.master=?""",(master,))
            existing={row['address'] for row in self.store.rows('SELECT address FROM history_scan WHERE master=?',(master,))}
            children=[(master,row['address'],max(root['from_ts'],row['ts']),root['to_ts'],root['started_ts'],root['paused'],root['anchor_slot'],root['anchor_index'])
                      for row in links if row['address'] in known and row['address'] not in existing and row['ts']<=root['to_ts']]
            if not children:
                continue
            with self.store.write() as db:
                db.executemany("""INSERT OR IGNORE INTO history_scan(master,address,from_ts,to_ts,started_ts,paused,ready,anchor_slot,anchor_index)
                    VALUES(?,?,?,?,?,?,1,?,?)""",children)

    def state(self):
        now=int(time.time())
        active={w['address'] for w in self.store.watches() if w['active']}
        jobs=[]
        for row in self.store.rows("""SELECT h.*,count(b.signature) AS pending FROM history_scan h
             LEFT JOIN history_backlog b ON b.master=h.master AND b.address=h.address GROUP BY h.master,h.address
             ORDER BY h.master,h.address<>h.master,h.address"""):
            status=row['phase']
            if status not in ('complete','partial') and (row['paused'] or row['master'] not in active):
                status='paused'
            elif status not in ('complete','partial') and row['retry_at']>now:
                status='rpc_error'
            jobs.append({**{k:row[k] for k in ('master','address','from_ts','to_ts','provider','scanned',
                            'failed_skipped','processed','pending','covered_from','covered_to','retry_at','reason','anchor_slot','anchor_index')},
                         'status':status,'status_filter':'succeeded' if row['provider']=='helius' else 'any'})
        return {'window_sec':WINDOW,'max_window_sec':MAX_WINDOW,'jobs':jobs,
                'active_jobs':sum(row['status'] in ('queued','scanning','draining','rpc_error') for row in jobs),
                'completed_jobs':sum(row['status']=='complete' for row in jobs),
                'pending_entries':sum(row['pending'] for row in jobs)}

    def run(self):
        next_sync=0.0
        while not self.monitor.stop_event.is_set():
            try:
                if time.monotonic()>=next_sync:
                    self.sync()
                    next_sync=time.monotonic()+2
                if not self.step():
                    self.wake.wait(.5)
                    self.wake.clear()
                self.monitor.stop_event.wait(.1)
            except HistoryBusy:
                self.monitor.stop_event.wait(.2)
            except Exception:
                self.monitor.log('History scan could not read local state; retrying.','warning',throttle=60)
                self.monitor.stop_event.wait(1)

    def _rpc(self,method,params):
        handler=getattr(type(self.rpc),'history_request',None)
        return self.rpc.history_request(self.rpc.call,method,params) if handler else self.rpc.call(method,params)

    def step(self):
        rows=self.store.rows("""SELECT h.* FROM history_scan h JOIN watches w ON w.address=h.master
            WHERE w.active=1 AND h.paused=0 AND (h.ready=1 OR h.anchor_signature IS NOT NULL) AND h.retry_at<=?
            AND h.phase IN ('queued','scanning','draining') ORDER BY h.last_step,h.address<>h.master LIMIT 1""",(int(time.time()),))
        if not rows:
            return False
        job=rows[0]
        if job['master'] in self.store.excluded or job['address'] not in self.monitor._wallet_addresses(job['master']):
            self._terminal(job,'partial','path_not_active')
            return True
        key=(job['master'],job['address'])
        with self.store.write() as db:
            db.execute("UPDATE history_scan SET last_step=? WHERE master=? AND address=?",(time.time(),*key))
        try:
            if not job['ready']:
                self._resolve_anchor(job)
            elif job['phase']=='draining':
                self._drain(job)
            elif job['provider']=='helius':
                self._helius(job)
            else:
                self._standard(job)
        except HistoryBusy:
            raise
        except HistoryShape:
            if job['provider']=='helius' and job['phase']!='draining':
                self._fallback(job,'invalid_filtered_history')
            else:
                self._retry(job,'unverified_history_response')
        except Exception as exc:
            # RPC errors may carry providers' URLs; expose only a fixed diagnostic.
            from web_runtime import RpcFailure
            if isinstance(exc,(RpcFailure,KeyError,ValueError,TypeError)):
                self._retry(job,'history_rpc_unavailable')
            else:
                raise
        return True

    def _resolve_anchor(self,job):
        # The retained live cursor is the ownership boundary for an upgraded watch.
        # Newer events stay on the live recovery path; exact same-slot ordering is required.
        signature=job['anchor_signature']
        tx=self.monitor.get_transaction(signature,history=True)
        if (not tx or (tx.get('transaction') or {}).get('signatures',[None])[0]!=signature or
            type(tx.get('slot')) is not int or type(tx.get('blockTime')) is not int):
            self._retry(job,'live_anchor_unverified')
            return
        slot,stamp=tx['slot'],tx['blockTime']
        order=self.monitor._order(slot,history=True)
        if signature not in order:
            self._retry(job,'live_anchor_order_unverified')
            return
        upper=min(job['to_ts'],stamp)
        with self.store.write() as db:
            if upper<job['from_ts']:
                db.execute("""UPDATE history_scan SET ready=1,phase='partial',reason='live_recovery_owns_window',
                    to_ts=?,anchor_slot=?,anchor_index=?,retry_at=0 WHERE master=? AND address=?""",
                    (upper,slot,order[signature],job['master'],job['address']))
            else:
                db.execute("""UPDATE history_scan SET ready=1,to_ts=?,anchor_slot=?,anchor_index=?,
                    retry_at=0 WHERE master=? AND address=?""",
                    (upper,slot,order[signature],job['master'],job['address']))

    @staticmethod
    def _within_anchor(job,slot,index):
        return job['anchor_slot'] is None or (slot,index)<=(job['anchor_slot'],job['anchor_index'])

    def _retry(self,job,reason):
        with self.store.write() as db:
            db.execute("UPDATE history_scan SET retry_at=?,reason=? WHERE master=? AND address=?",
                       (int(time.time())+10,reason,job['master'],job['address']))

    def _terminal(self,job,status,reason=None):
        with self.store.write() as db:
            db.execute("UPDATE history_scan SET phase=?,reason=?,retry_at=0 WHERE master=? AND address=?",
                       (status,reason,job['master'],job['address']))

    def _fallback(self,job,reason):
        with self.store.write() as db:
            db.execute("""UPDATE history_scan SET provider='standard',phase='scanning',cursor=NULL,last_slot=NULL,
                last_index=NULL,last_ts=NULL,terminal=NULL,page_end_ts=NULL,reason=?,retry_at=0
                WHERE master=? AND address=?""",(reason,job['master'],job['address']))

    @staticmethod
    def _body_position(tx,address,lower,upper):
        sig=tx['transaction']['signatures'][0]
        slot,index,stamp=tx['slot'],tx['transactionIndex'],tx['blockTime']
        if (not isinstance(sig,str) or not 1<=len(sig)<=128 or type(slot) is not int or slot<0 or
            type(index) is not int or index<0 or type(stamp) is not int or not lower<=stamp<=upper or
            tx.get('version','legacy') not in ('legacy',0,1) or tx['meta'].get('err') is not None or
            address not in transaction_keys(tx)):
            raise HistoryShape
        return sig,slot,index,stamp

    def _helius(self,job):
        fetch=getattr(type(self.rpc),'history_window',None)
        if fetch is None:
            self._fallback(job,'filtered_history_unavailable')
            return
        page=self.rpc.history_window(job['address'],job['from_ts'],job['to_ts'],job['cursor'],HELIUS_PAGE)
        if page is None:
            self._fallback(job,'filtered_history_unavailable')
            return
        rows=page.get('data') if isinstance(page,dict) else None
        token=page.get('paginationToken') if isinstance(page,dict) else None
        if not isinstance(rows,list) or len(rows)>HELIUS_PAGE or (token is not None and
            (not isinstance(token,str) or not re.fullmatch(r'\d+:\d+',token) or token==job['cursor'] or not rows)):
            raise HistoryShape
        previous=(job['last_slot'],job['last_index']) if job['last_slot'] is not None else None
        staged=[]
        beyond_anchor=False
        for tx in rows:
            try:
                sig,slot,index,stamp=self._body_position(tx,job['address'],job['from_ts'],job['to_ts'])
            except (KeyError,TypeError,IndexError):
                raise HistoryShape from None
            if previous is not None and (slot,index)<=previous:
                raise HistoryShape
            previous=(slot,index)
            if not self._within_anchor(job,slot,index):
                beyond_anchor=True
                continue
            staged.append((job['master'],job['address'],sig,slot,index,stamp,json.dumps(tx,separators=(',',':'))))
        terminal='complete' if token is None or beyond_anchor else None
        if job['scanned']+len(rows)>=MAX_SIGNATURES and token is not None:
            terminal='partial'
        with self.store.write() as db:
            db.executemany("INSERT OR IGNORE INTO history_backlog VALUES(?,?,?,?,?,?,?)",staged)
            db.execute("""UPDATE history_scan SET phase='draining',cursor=?,last_slot=?,last_index=?,last_ts=?,
                page_end_ts=?,terminal=?,reason=?,scanned=scanned+?,retry_at=0 WHERE master=? AND address=?""",
                (token,previous[0] if previous else None,previous[1] if previous else None,
                 staged[-1][5] if staged else job['last_ts'],staged[-1][5] if staged else job['last_ts'],
                 terminal,'signature_limit' if terminal=='partial' else None,len(rows),job['master'],job['address']))
        remember=getattr(type(self.rpc),'remember_transaction',None)
        if remember:
            for tx in rows:
                self.rpc.remember_transaction(tx['transaction']['signatures'][0],tx)

    def _standard(self,job):
        options={'limit':1000,'commitment':'confirmed'}
        if job['cursor']:
            options['before']=job['cursor']
        rows=self._rpc('getSignaturesForAddress',[job['address'],options])
        if not isinstance(rows,list) or len(rows)>1000:
            raise HistoryShape
        staged=[]; failed=0; scanned=0
        reached=False; previous=job['cursor']; previous_slot=job['last_slot']; last_ts=job['last_ts']
        seen=set()
        for row in rows:
            try:
                sig,slot,stamp=row['signature'],row['slot'],row.get('blockTime')
            except (TypeError,KeyError):
                raise HistoryShape from None
            if (not isinstance(sig,str) or not 1<=len(sig)<=128 or sig==previous or sig in seen or
                type(slot) is not int or slot<0 or (previous_slot is not None and slot>previous_slot) or
                (stamp is not None and type(stamp) is not int) or 'err' not in row):
                raise HistoryShape
            seen.add(sig); scanned+=1
            previous,previous_slot=sig,slot
            if stamp is not None:
                last_ts=stamp
                if stamp<job['from_ts']:
                    reached=True;break
                if stamp>job['to_ts']:
                    continue
            if job['anchor_slot'] is not None and slot>job['anchor_slot']:
                continue
            if row['err'] is not None:
                failed+=1
                continue
            staged.append((job['master'],job['address'],sig,slot,None,stamp,None))
        terminal='complete' if reached else None
        reason=None
        if not terminal and (len(rows)<1000 or job['scanned']+scanned>=MAX_SIGNATURES):
            terminal='partial'
            reason='archive_boundary_unverified' if len(rows)<1000 else 'signature_limit'
        with self.store.write() as db:
            db.executemany("INSERT OR IGNORE INTO history_backlog VALUES(?,?,?,?,?,?,?)",staged)
            db.execute("""UPDATE history_scan SET phase=?,cursor=?,last_slot=?,last_ts=?,terminal=?,reason=?,
                scanned=scanned+?,failed_skipped=failed_skipped+?,retry_at=0 WHERE master=? AND address=?""",
                ('draining' if terminal else 'scanning',previous,previous_slot,last_ts,terminal,reason,
                 scanned,failed,job['master'],job['address']))

    def _drain(self,job):
        key=(job['master'],job['address'])
        for _ in range(8):
            if self.monitor.stop_event.is_set():
                return
            rows=self.store.rows("""SELECT * FROM history_backlog WHERE master=? AND address=? AND slot=(
                SELECT MIN(slot) FROM history_backlog WHERE master=? AND address=?)
                ORDER BY tx_index,signature""",(*key,*key))
            if not rows:
                complete=job['terminal']=='complete'
                covered_from=job['from_ts'] if complete else job['covered_from']
                covered_to=(job['to_ts']-1 if job['anchor_slot'] is not None else job['to_ts']) if complete else job['covered_to']
                if covered_to is not None and covered_from is not None and covered_to<covered_from:
                    covered_from=covered_to=None
                # The provider sorts by slot, not strictly by block timestamp. Until the full
                # range is drained, do not claim a continuous time interval from observed times.
                with self.store.write() as db:
                    db.execute("""UPDATE history_scan SET phase=?,covered_from=?,covered_to=?,retry_at=0
                        WHERE master=? AND address=?""",(job['terminal'] or 'scanning',covered_from,covered_to,*key))
                return
            if any(row['tx_index'] is None for row in rows):
                order=self.monitor._order(rows[0]['slot'],history=True)
                if not order or any(row['signature'] not in order for row in rows):
                    self._retry(job,'exact_block_order_unavailable');return
                rows.sort(key=lambda row:order[row['signature']])
                row=rows[0]; index=order[row['signature']]
            else:
                row=rows[0];index=row['tx_index']
            tx=json.loads(row['body']) if row['body'] else self.monitor.get_transaction(row['signature'],history=True)
            stamp=tx.get('blockTime') if tx else None
            if (not tx or tx.get('slot')!=row['slot'] or type(stamp) is not int or
                (row['block_time'] is not None and row['block_time']!=stamp) or
                (tx.get('transaction') or {}).get('signatures',[None])[0]!=row['signature'] or
                (tx.get('meta') or {}).get('err') is not None or
                job['address'] not in transaction_keys(tx)):
                self._retry(job,'transaction_body_unverified');return
            if job['from_ts']<=stamp<=job['to_ts'] and self._within_anchor(job,row['slot'],index):
                transfers,pump=read_transfers(tx),verified_pump(tx,parse_pump(tx))
                if transfers or pump:
                    self.store.ingest(job['master'],dict(signature=row['signature'],slot=row['slot'],
                        tx_index=index,ts=stamp,historical=True),transfers,pump,telegram=False)
                    if transfers:
                        self.monitor.flow_wake.set()
                    if pump:
                        self.monitor.migrations.wake.set()
            # Recheck pause before accepting another body. A crash only replays idempotent evidence.
            with self.store.write() as db:
                db.execute("DELETE FROM history_backlog WHERE master=? AND address=? AND signature=?",(*key,row['signature']))
                db.execute("UPDATE history_scan SET processed=processed+1,retry_at=0 WHERE master=? AND address=?",key)
                current=db.execute("""SELECT h.paused,w.active FROM history_scan h JOIN watches w ON w.address=h.master
                    WHERE h.master=? AND h.address=?""",key).fetchone()
            if not current or current['paused'] or not current['active']:
                return
