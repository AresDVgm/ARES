
"""Bounded migration discovery through the Pump pool-authority, never a token's trade history."""
import threading
import time

from web_history import HistoryBusy
from web_pool import pool_authority,verified_pump

PAGE=32
CAP=128
ACTIVE_LIMIT=32


class MigrationControl:
    def __init__(self,monitor):
        self.monitor=monitor
        self.store=monitor.store
        self.rpc=monitor.rpc
        self.wake=threading.Event()
        self.thread=None
        with self.store.write() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS migration_control (
                    master TEXT NOT NULL,mint TEXT NOT NULL,authority TEXT NOT NULL,
                    phase TEXT NOT NULL DEFAULT 'scan',selected INTEGER NOT NULL DEFAULT 1,
                    legacy_signature TEXT,last_trade TEXT,before_sig TEXT,scanned INTEGER NOT NULL DEFAULT 0,
                    failed_skipped INTEGER NOT NULL DEFAULT 0,bodies INTEGER NOT NULL DEFAULT 0,
                    next_poll INTEGER NOT NULL DEFAULT 0,last_step REAL NOT NULL DEFAULT 0,reason TEXT,
                    PRIMARY KEY(master,mint));
                CREATE TABLE IF NOT EXISTS migration_control_pending (
                    master TEXT NOT NULL,mint TEXT NOT NULL,signature TEXT NOT NULL,
                    slot INTEGER NOT NULL,block_time INTEGER,PRIMARY KEY(master,mint,signature));
                CREATE TABLE IF NOT EXISTS migration_control_seen(
                    master TEXT NOT NULL,mint TEXT NOT NULL,signature TEXT NOT NULL,seen_at INTEGER NOT NULL,
                    PRIMARY KEY(master,mint,signature));
                CREATE INDEX IF NOT EXISTS migration_control_due ON migration_control(selected,next_poll,last_step);
                CREATE INDEX IF NOT EXISTS candidates_migration_lookup ON candidates(master,mint,venue,slot DESC);
            """)

    def start(self):
        self.thread=threading.Thread(target=self.run,name='ares-migration-control',daemon=True)
        self.thread.start()

    def sync(self):
        for watch in self.store.watches():
            master=watch['address']
            if not watch['active']:
                continue
            rows=self.store.rows("""SELECT l.mint,l.pool_signature,(SELECT c.signature FROM candidates c
                WHERE c.master=l.master AND c.mint=l.mint AND c.venue='PumpSwap'
                ORDER BY c.slot DESC,coalesce(c.tx_index,-1) DESC LIMIT 1) AS recent_trade
                FROM launches l WHERE l.master=? AND l.pool_verified=0
                ORDER BY recent_trade IS NULL,l.ts DESC LIMIT ?""",(master,ACTIVE_LIMIT))
            selected=[]
            for row in rows:
                try:
                    authority=pool_authority(row['mint'])
                except ValueError:
                    continue
                selected.append((row,authority))
            with self.store.write() as db:
                db.execute("UPDATE migration_control SET selected=0 WHERE master=? AND selected=1",(master,))
                for row,authority in selected:
                    db.execute("""INSERT INTO migration_control(master,mint,authority,phase,legacy_signature,last_trade)
                        VALUES(?,?,?,?,?,?) ON CONFLICT(master,mint) DO UPDATE SET selected=1,
                        next_poll=CASE WHEN excluded.last_trade IS NOT NULL AND
                            excluded.last_trade IS NOT migration_control.last_trade THEN 0 ELSE migration_control.next_poll END,
                        last_trade=excluded.last_trade""",
                        (master,row['mint'],authority,'legacy' if row['pool_signature'] else 'scan',
                         row['pool_signature'],row['recent_trade']))
                db.execute("""UPDATE migration_control SET phase='verified',selected=0 WHERE master=?
                    AND EXISTS(SELECT 1 FROM launches l WHERE l.master=migration_control.master
                        AND l.mint=migration_control.mint AND l.pool_verified=1)""",(master,))

    def addresses(self):
        return tuple(dict.fromkeys(row['authority'] for row in self.store.rows("""SELECT c.authority
            FROM migration_control c JOIN watches w ON w.address=c.master JOIN launches l
            ON l.master=c.master AND l.mint=c.mint WHERE w.active=1 AND c.selected=1 AND l.pool_verified=0
            ORDER BY c.last_trade IS NULL,c.last_step,c.authority""")))

    def matches(self,keys):
        result={}
        for row in self.store.rows("""SELECT c.master,c.mint,c.authority FROM migration_control c
            JOIN watches w ON w.address=c.master JOIN launches l ON l.master=c.master AND l.mint=c.mint
            WHERE w.active=1 AND c.selected=1 AND l.pool_verified=0"""):
            if row['authority'] in keys:
                result.setdefault(row['master'],set()).add(row['mint'])
        return result

    def state(self):
        row=self.store.rows("""SELECT count(*) AS unresolved FROM launches l JOIN watches w ON w.address=l.master
            WHERE w.active=1 AND l.pool_verified=0""")[0]
        counts=self.store.rows("""SELECT count(*) AS selected,coalesce(sum(c.scanned),0) AS signatures_scanned,
                coalesce(sum(c.bodies),0) AS bodies_examined,coalesce(sum(c.failed_skipped),0) AS failed_skipped,
                coalesce(sum(c.phase='partial'),0) AS partial FROM migration_control c JOIN watches w
                ON w.address=c.master WHERE w.active=1 AND c.selected=1""")[0]
        pending=self.store.rows("""SELECT count(*) AS n FROM migration_control_pending p
            JOIN migration_control c ON c.master=p.master AND c.mint=p.mint
            JOIN watches w ON w.address=p.master WHERE w.active=1 AND c.selected=1""")[0]['n']
        verified=self.store.rows("""SELECT count(*) AS n FROM launches l JOIN watches w ON w.address=l.master
            WHERE w.active=1 AND l.pool_verified=1""")[0]['n']
        return {**row,**counts,'pending_entries':pending,'verified':verified,
                'query_address':'pool_authority','page_limit':PAGE,'signature_cap':CAP,'wallet_only':True}

    def run(self):
        next_sync=0.0
        while not self.monitor.stop_event.is_set():
            try:
                if time.monotonic()>=next_sync:
                    self.sync()
                    next_sync=time.monotonic()+3
                if not self.step():
                    self.wake.wait(.5)
                    self.wake.clear()
                self.monitor.stop_event.wait(.1)
            except HistoryBusy:
                self.monitor.stop_event.wait(.2)
            except Exception:
                self.monitor.log('Migration control deferred; wallet monitoring continues.','warning',throttle=60)
                self.monitor.stop_event.wait(1)

    def _rpc(self,method,params):
        if getattr(type(self.rpc),'control_request',None):
            return self.rpc.control_request(self.rpc.call,method,params)
        return self.rpc.call(method,params)

    def step(self):
        jobs=self.store.rows("""SELECT c.*,l.slot AS launch_slot,l.ts AS launch_ts FROM migration_control c
            JOIN watches w ON w.address=c.master JOIN launches l ON l.master=c.master AND l.mint=c.mint
            WHERE c.selected=1 AND l.pool_verified=0 AND w.active=1 AND c.next_poll<=?
            ORDER BY c.last_step,c.last_trade IS NULL LIMIT 1""",(int(time.time()),))
        if not jobs:
            return False
        job=jobs[0]
        with self.store.write() as db:
            db.execute("UPDATE migration_control SET last_step=? WHERE master=? AND mint=?",
                       (time.time(),job['master'],job['mint']))
        try:
            if job['phase']=='legacy':
                self._legacy(job)
            elif job['phase']=='drain':
                self._drain(job)
            else:
                self._scan(job)
        except HistoryBusy:
            raise
        except (ValueError,TypeError,KeyError,IndexError):
            self._retry(job,'unverified_response')
        except Exception as exc:
            from web_runtime import RpcFailure
            if isinstance(exc,RpcFailure):
                self._retry(job,'rpc_error')
            else:
                raise
        return True

    def _retry(self,job,reason,seconds=15):
        with self.store.write() as db:
            db.execute("UPDATE migration_control SET reason=?,next_poll=? WHERE master=? AND mint=?",
                       (reason,int(time.time())+seconds,job['master'],job['mint']))

    def _read_proof(self,job,signature,slot=None,stamp=None):
        tx=self.monitor.get_transaction(signature,history=True,control=True)
        if (not tx or (tx.get('transaction') or {}).get('signatures',[None])[0]!=signature or
                type(tx.get('slot')) is not int or type(tx.get('blockTime')) is not int or
                (slot is not None and tx['slot']!=slot) or (stamp is not None and tx['blockTime']!=stamp)):
            return None,None
        events=[event for event in verified_pump(tx) if event['kind']=='migration' and event['mint']==job['mint']]
        if not events:
            return False,tx
        order=self.monitor._order(tx['slot'],history=True,control=True)
        if signature not in order:
            return None,None
        index=order[signature]
        event=events[0]
        historical=self.monitor.history.is_historical(job['master'],tx['blockTime'],tx['slot'],index)
        stamp={'signature':signature,'slot':tx['slot'],'tx_index':index,'ts':tx['blockTime'],'historical':historical}
        self.store.confirm_migration(job['master'],stamp,event,telegram=self.monitor.telegram)
        verified=self.store.rows("SELECT pool_verified FROM launches WHERE master=? AND mint=?",(job['master'],job['mint']))
        return bool(verified and verified[0]['pool_verified']),tx

    def _finish_verified(self,job):
        with self.store.write() as db:
            db.execute("UPDATE migration_control SET phase='verified',selected=0,reason=NULL WHERE master=? AND mint=?",
                       (job['master'],job['mint']))
            db.execute("DELETE FROM migration_control_pending WHERE master=? AND mint=?",(job['master'],job['mint']))
        self.monitor._retire_token_scans()

    def _legacy(self,job):
        verified,tx=self._read_proof(job,job['legacy_signature'])
        if verified:
            self._finish_verified(job)
        else:
            # Missing/old no-op legacy evidence is preserved, but never authorizes fresh pool trades.
            with self.store.write() as db:
                db.execute("""UPDATE migration_control SET phase='scan',legacy_signature=NULL,reason='legacy_proof_unverified'
                    WHERE master=? AND mint=?""",(job['master'],job['mint']))

    def _scan(self,job):
        fresh=job['phase'] in ('waiting','partial')
        before=None if fresh else job['before_sig']
        scanned=0 if fresh else job['scanned']
        options={'limit':PAGE,'commitment':'confirmed'}
        if before:
            options['before']=before
        rows=self._rpc('getSignaturesForAddress',[job['authority'],options])
        if not isinstance(rows,list) or len(rows)>PAGE:
            raise ValueError('Migration signature page')
        staged=[]; failed=0; reached=False; seen=set(); previous=before; previous_slot=None
        for row in rows:
            signature,slot,stamp=row['signature'],row['slot'],row.get('blockTime')
            if (not isinstance(signature,str) or not signature or signature==previous or signature in seen or
                type(slot) is not int or (previous_slot is not None and slot>previous_slot) or
                (stamp is not None and type(stamp) is not int) or 'err' not in row):
                raise ValueError('Migration signature order')
            previous,previous_slot=signature,slot
            seen.add(signature)
            if slot<job['launch_slot']:
                reached=True
                break
            if row['err'] is not None:
                failed+=1
                continue
            staged.append((job['master'],job['mint'],signature,slot,stamp))
        scanned+=len(seen)
        done=reached or len(rows)<PAGE or scanned>=CAP
        capped=scanned>=CAP and not reached and len(rows)==PAGE
        with self.store.write() as db:
            db.executemany("""INSERT OR IGNORE INTO migration_control_pending
                SELECT ?,?,?,?,? WHERE NOT EXISTS(SELECT 1 FROM migration_control_seen
                    WHERE master=? AND mint=? AND signature=?)""",
                [(*row,*row[:3]) for row in staged])
            db.execute("""UPDATE migration_control SET phase=?,before_sig=?,scanned=?,failed_skipped=failed_skipped+?,
                reason=?,next_poll=0 WHERE master=? AND mint=?""",('drain' if done else 'scan',previous,scanned,failed,
                'signature_cap' if capped else None,job['master'],job['mint']))

    def _drain(self,job):
        rows=self.store.rows("""SELECT * FROM migration_control_pending WHERE master=? AND mint=?
            ORDER BY slot,signature LIMIT 1""",(job['master'],job['mint']))
        if not rows:
            partial=job['reason']=='signature_cap'
            seconds=300 if partial or int(time.time())-job['launch_ts']>3600 else 30
            with self.store.write() as db:
                db.execute("""UPDATE migration_control SET phase=?,before_sig=NULL,next_poll=?,reason=?
                    WHERE master=? AND mint=?""",('partial' if partial else 'waiting',int(time.time())+seconds,
                    'signature_cap' if partial else 'migration_not_observed',job['master'],job['mint']))
            return
        row=rows[0]
        verified,tx=self._read_proof(job,row['signature'],row['slot'],row['block_time'])
        if tx is None:
            self._retry(job,'proof_body_or_order_unavailable')
            return
        with self.store.write() as db:
            db.execute("INSERT OR IGNORE INTO migration_control_seen VALUES(?,?,?,?)",
                       (job['master'],job['mint'],row['signature'],int(time.time())))
            db.execute("DELETE FROM migration_control_pending WHERE master=? AND mint=? AND signature=?",
                       (job['master'],job['mint'],row['signature']))
            db.execute("UPDATE migration_control SET bodies=bodies+1 WHERE master=? AND mint=?",
                       (job['master'],job['mint']))
        if verified:
            self._finish_verified(job)
