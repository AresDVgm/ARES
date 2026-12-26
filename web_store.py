"""Persistent web watchlist, chain evidence, and Telegram delivery state."""
from __future__ import annotations

import json
import os
import sqlite3
import time
from contextlib import contextmanager, closing
from pathlib import Path
from exchange_registry import load_exchange_labels, load_service_labels
from web_chain import valid_symbol


class WatchStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.exchange_labels=load_exchange_labels()
        self.service_labels=load_service_labels()
        self.excluded = {part.strip() for part in os.environ.get('ARES_EXCLUDED_WALLETS','').split(',')
                         if part.strip()}
        self.excluded.update(self.exchange_labels)
        self.excluded.update(self.service_labels)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.write() as db:
            db.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE IF NOT EXISTS watches (
                address TEXT PRIMARY KEY, label TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS links (
                master TEXT NOT NULL, address TEXT NOT NULL, parent TEXT NOT NULL, depth INTEGER NOT NULL,
                signature TEXT NOT NULL, slot INTEGER NOT NULL,
                PRIMARY KEY(master,address));
            CREATE TABLE IF NOT EXISTS cursors (
                master TEXT NOT NULL, address TEXT NOT NULL, signature TEXT NOT NULL,
                PRIMARY KEY(master,address));
            CREATE TABLE IF NOT EXISTS launches (
                master TEXT NOT NULL, mint TEXT NOT NULL, creator TEXT NOT NULL, signature TEXT NOT NULL,
                ts INTEGER NOT NULL, slot INTEGER NOT NULL, ordinal INTEGER NOT NULL, pool TEXT,
                pool_slot INTEGER, pool_signature TEXT,
                PRIMARY KEY(master,mint));
            CREATE TABLE IF NOT EXISTS migrations (
              master TEXT NOT NULL, mint TEXT NOT NULL, pool TEXT NOT NULL,
              signature TEXT NOT NULL, slot INTEGER NOT NULL,
              PRIMARY KEY(master,mint,pool));
            CREATE TABLE IF NOT EXISTS candidates (
                master TEXT NOT NULL, mint TEXT NOT NULL, kind TEXT NOT NULL, wallet TEXT NOT NULL,
                signature TEXT NOT NULL, ts INTEGER NOT NULL, slot INTEGER NOT NULL, ordinal INTEGER NOT NULL,
                venue TEXT NOT NULL, pool TEXT, amount_sol REAL, quantity TEXT, decimals INTEGER,
                PRIMARY KEY(master,signature,ordinal));
            CREATE INDEX IF NOT EXISTS candidates_token ON candidates(master,mint,kind,slot);
            CREATE TABLE IF NOT EXISTS signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT, event_key TEXT NOT NULL UNIQUE,
                kind TEXT NOT NULL, ts INTEGER NOT NULL, master TEXT NOT NULL, wallet TEXT NOT NULL,
                destination TEXT, mint TEXT, signature TEXT NOT NULL, amount_sol REAL,
                quantity TEXT, decimals INTEGER, venue TEXT NOT NULL,
                telegram TEXT NOT NULL DEFAULT 'off', live INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS funding_evidence (
                master TEXT NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL,
                signature TEXT NOT NULL, slot INTEGER NOT NULL, tx_index INTEGER,
                ordinal INTEGER NOT NULL, amount_sol REAL NOT NULL, ts INTEGER NOT NULL,
                PRIMARY KEY(master,recipient,signature));
            CREATE INDEX IF NOT EXISTS funding_sender_time ON funding_evidence(master,sender,ts);
            CREATE TABLE IF NOT EXISTS distribution_queue (
                master TEXT NOT NULL, signature TEXT NOT NULL, ordinal INTEGER NOT NULL,
                ts INTEGER NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL, amount_sol REAL NOT NULL,
                PRIMARY KEY(master,signature,ordinal));
            CREATE INDEX IF NOT EXISTS distribution_time ON distribution_queue(master,ts);

            CREATE TABLE IF NOT EXISTS sequential_legs (
                master TEXT NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL,
                signature TEXT NOT NULL, ordinal INTEGER NOT NULL, ts INTEGER NOT NULL,
                slot INTEGER NOT NULL, tx_index INTEGER, amount_sol REAL NOT NULL,
                processed INTEGER NOT NULL DEFAULT 0, covered INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(master,signature,ordinal));
            CREATE INDEX IF NOT EXISTS sequential_pending ON sequential_legs(processed,ts);
            CREATE INDEX IF NOT EXISTS sequential_sender_time ON sequential_legs(master,sender,ts);
            CREATE TABLE IF NOT EXISTS sequential_alerts (
                master TEXT NOT NULL, sender TEXT NOT NULL, last_alert_ts INTEGER NOT NULL,
                PRIMARY KEY(master,sender));
            CREATE INDEX IF NOT EXISTS signals_time ON signals(ts);
            """)
        # A previous send interrupted between request and response is not replayed automatically.
        with self.write() as db:
            if 'live' not in {row['name'] for row in db.execute('PRAGMA table_info(signals)')}:
                db.execute('ALTER TABLE signals ADD COLUMN live INTEGER NOT NULL DEFAULT 0')
            for table, columns in {
                'signals': [('confidence', "TEXT NOT NULL DEFAULT 'unknown'"),('evidence_count','INTEGER NOT NULL DEFAULT 0'),
                            ('evidence_json',"TEXT NOT NULL DEFAULT '[]'"),('transfer_count','INTEGER'),
                            ('recipient_count','INTEGER'),('distribution_mode','TEXT'),('distribution_window_sec','INTEGER'),
                            ('funding_span_sec','INTEGER'),('detected_at','INTEGER')],
                'launches': [('symbol','TEXT'),('tx_index','INTEGER'),('pool_tx_index','INTEGER'),('pool_ordinal','INTEGER')],
                'links': [('tx_index','INTEGER'),('ordinal','INTEGER')],
                'candidates': [('tx_index','INTEGER')],
                'migrations': [('tx_index','INTEGER'),('ordinal','INTEGER')],
            }.items():
                existing={row['name'] for row in db.execute(f'PRAGMA table_info({table})')}
                for field,field_type in columns:
                    if field not in existing:
                        db.execute(f'ALTER TABLE {table} ADD COLUMN {field} {field_type}')
            db.execute("UPDATE signals SET telegram='unknown' WHERE telegram='sending'")

    def connect(self):
        db = sqlite3.connect(self.path, timeout=8)
        db.row_factory = sqlite3.Row
        return db

    @contextmanager
    def write(self):
        with closing(self.connect()) as db, db:
            yield db

    def rows(self, query, values=()):
        with closing(self.connect()) as db:
            return [dict(row) for row in db.execute(query, values).fetchall()]

    def import_watches(self, path, validator):
        if not Path(path).is_file():
            raise ValueError("Original database was not found.")
        uri = Path(path).resolve().as_uri() + '?mode=ro'
        with closing(sqlite3.connect(uri, uri=True)) as original:
            watches = original.execute(
                "SELECT master_wallet,label FROM operators WHERE active=1 ORDER BY id"
            ).fetchall()
        imported = 0
        with self.write() as db:
            for address, label in watches:
                if validator(address) and address not in self.excluded:
                    label = (str(label or address[:12])).strip()[:48] or address[:12]
                    imported += db.execute(
                        "INSERT OR IGNORE INTO watches(address,label) VALUES(?,?)", (address,label)
                    ).rowcount
        return imported

    def add_watch(self, address, label, *, saved_limit=30):
        if address in self.excluded:
            raise ValueError('Service/exchange wallet is a monitoring boundary.')
        with self.write() as db:
            db.execute("BEGIN IMMEDIATE")
            if db.execute("SELECT 1 FROM watches WHERE address=?",(address,)).fetchone(): return False
            if db.execute("SELECT COUNT(*) FROM watches").fetchone()[0]>=saved_limit:
                raise ValueError(f'Saved watchlist limit: {saved_limit}.')
            return bool(db.execute("INSERT INTO watches(address,label) VALUES(?,?)",(address,label)).rowcount)

    def toggle(self, address, active, *, active_limit=30):
        if active and address in self.excluded:
            raise ValueError('Service/exchange wallet is a monitoring boundary.')
        with self.write() as db:
            db.execute("BEGIN IMMEDIATE")
            row=db.execute("SELECT active FROM watches WHERE address=?",(address,)).fetchone()
            if not row:return False
            if active and not row['active']:
                active_rows=db.execute("SELECT address FROM watches WHERE active=1")
                if sum(r['address'] not in self.excluded for r in active_rows)>=active_limit:
                    raise ValueError(f'Active watch limit: {active_limit}. Pause an existing wallet first.')
            return bool(db.execute("UPDATE watches SET active=? WHERE address=?", (active,address)).rowcount)

    def watches(self):
        return [{**row, "active":0,"exchange":self.exchange_labels.get(row["address"])} if row["address"] in self.excluded else row for row in self.rows("SELECT * FROM watches ORDER BY rowid")]

    @staticmethod
    def before(left, right, *, inclusive=False):
        # getBlock provides block-wide transaction order. Never guess an unknown position.
        if left['slot'] != right['slot']:
            return left['slot'] < right['slot']
        a=left.get('ordinal')
        b=right.get('ordinal')
        if a is None:
            a=-1
        if b is None:
            b=-1
        if left['signature']==right['signature']:
            return a<=b if inclusive else a<b
        i,j=left.get('tx_index'),right.get('tx_index')
        return i is not None and j is not None and i<j

    def _allowed_path(self, db, master, address):
        seen=set()
        while address != master:
            if address in seen or address in self.excluded:
                return False
            seen.add(address)
            row=db.execute("SELECT parent FROM links WHERE master=? AND address=?",(master,address)).fetchone()
            if not row: return False
            address=row['parent']
        return master not in self.excluded

    def known(self, db, master, address, point, *, inclusive=True):
        if not self._allowed_path(db,master,address):
            return None
        if address == master:
            return 0
        row=db.execute("SELECT depth,slot,signature,tx_index,ordinal FROM links WHERE master=? AND address=?",
                       (master,address)).fetchone()
        if not row or not self.before(dict(row),point,inclusive=inclusive):
            return None
        return row['depth']

    def confidence(self, db, master, address, point=None):
        if not self._allowed_path(db,master,address):
            return {'confidence':'unknown','evidence_count':0,'evidence':[]}
        if address==master:
            return {'confidence':'master','evidence_count':0,'evidence':[]}
        if address in self.excluded:
            return {'confidence':'unknown','evidence_count':0,'evidence':[]}
        linked=db.execute("SELECT signature,parent FROM links WHERE master=? AND address=?",(master,address)).fetchone()
        rows=db.execute("""
            SELECT signature,sender,recipient,slot,tx_index,ordinal,amount_sol,ts FROM funding_evidence
             WHERE master=? AND recipient=? ORDER BY slot DESC,ts DESC LIMIT 50
        """,(master,address)).fetchall()
        evidence=[dict(r) for r in rows if point is None or self.before(dict(r),point)]
        if linked is None:
            label='unknown'
        elif len({r['signature'] for r in evidence if r['sender']==master and r['amount_sol']>=.005})>=2:
            # Repeat direct funding corroborates the path, not who controls the recipient.
            label='corroborated'
        else:
            label='weak'
        return {'confidence':label,'evidence_count':len(evidence),'evidence':evidence[:5]}

    def known_wallets(self, master):
        if master in self.excluded: return []
        with closing(self.connect()) as db:
            return [master]+[r['address'] for r in db.execute(
                "SELECT address FROM links WHERE master=? ORDER BY depth,rowid",(master,))
                if self._allowed_path(db,master,r['address'])]

    def matches(self, address):
        if address in self.excluded:
            return []
        rows=self.rows("""
        SELECT w.address AS master,w.label AS cluster,0 AS depth,'master' AS role,
               NULL AS parent,NULL AS signature,
               1+(SELECT COUNT(*) FROM links WHERE master=w.address) AS wallet_count
          FROM watches w WHERE w.address=?
        UNION ALL
        SELECT w.address,w.label,l.depth,'linked',l.parent,l.signature,
               1+(SELECT COUNT(*) FROM links WHERE master=w.address)
          FROM links l JOIN watches w ON w.address=l.master WHERE l.address=?
        ORDER BY depth
        """, (address,address))
        with closing(self.connect()) as db:
            return [{**row,'wallet_count':len(self.known_wallets(row['master'])),**self.confidence(db,row['master'],address)} for row in rows if self._allowed_path(db,row['master'],address)]

    def cursor(self, master, address):
        rows = self.rows("SELECT signature FROM cursors WHERE master=? AND address=?", (master,address))
        return rows[0]['signature'] if rows else None

    def advance(self, master, address, signature):
        with self.write() as db:
            db.execute("INSERT INTO cursors VALUES(?,?,?) ON CONFLICT(master,address) "
                       "DO UPDATE SET signature=excluded.signature", (master,address,signature))

    def _emit(self, db, key, kind, tx, master, event, telegram):
        fresh=(abs(int(time.time()) - tx['ts']) <= 180)
        confidence=event.get('confidence','unknown')
        suppressed=kind in ('buy','sell') and confidence in ('weak','unknown')
        delivery='filtered' if telegram and suppressed else 'pending' if telegram else 'off'
        result = db.execute("""
        INSERT OR IGNORE INTO signals(event_key,kind,ts,master,wallet,destination,mint,signature,
          amount_sol,quantity,decimals,venue,telegram,live,confidence,evidence_count,evidence_json,
            transfer_count,recipient_count,distribution_mode,distribution_window_sec,funding_span_sec,detected_at)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,(key,kind,tx['ts'],master,event['wallet'],event.get('to'),event.get('mint'),tx['signature'],
              event.get('amount_sol'),qtext(event.get('quantity')),event.get('decimals'),
              event.get('venue') or 'Solana',delivery,int(fresh and kind!='sol'),confidence,
              event.get('evidence_count',0),json.dumps(event.get('evidence',[]),separators=(',',':')),
              event.get('transfer_count'),event.get('recipient_count'),event.get('distribution_mode'),
                event.get('distribution_window_sec'),event.get('funding_span_sec'),event.get('detected_at')))
        return bool(result.rowcount)

    def ingest(self, master, tx, transfers, pump, *, telegram=False, max_depth=4, max_wallets=120):
        if master in self.excluded: return 0
        slot = tx['slot']
        count = 0
        with self.write() as db:
            db.execute("BEGIN IMMEDIATE")
            candidate_mints = set()
            for transfer in sorted(transfers,key=lambda row:row['ordinal']):
                sender,target = transfer['wallet'],transfer['to']
                point={**tx,'ordinal':transfer['ordinal']}
                if sender==target or transfer['amount_sol'] < 0.00001:
                    continue
                if sender in self.exchange_labels or target in self.exchange_labels:
                    # Only record transfers at an already-known cluster boundary; never traverse the exchange.
                    if sender in self.exchange_labels:
                        linked=self.known(db,master,target,point,inclusive=False)
                        evidence=self.confidence(db,master,target,point)
                    else:
                        linked=self.known(db,master,sender,point,inclusive=False)
                        evidence=self.confidence(db,master,sender,point)
                    if linked is not None:
                        count+=self._emit(db,f"sol:{master}:{tx['signature']}:{transfer['ordinal']}",
                                         'sol',tx,master,{**transfer,**evidence},False)
                    continue
                if sender in self.excluded or target in self.excluded:
                    continue
                depth=self.known(db,master,sender,point,inclusive=False)
                if depth is None:
                    continue
                if target != master and db.execute("SELECT 1 FROM watches WHERE address=?", (target,)).fetchone():
                    continue
                wide_fanout=sender!=master and db.execute("""
                    SELECT COUNT(DISTINCT recipient) FROM funding_evidence
                     WHERE master=? AND sender=? AND ts BETWEEN ? AND ?
                """,(master,sender,tx['ts']-600,tx['ts'])).fetchone()[0]>=20
                if target!=master:
                    db.execute("""
                        INSERT OR IGNORE INTO funding_evidence
                        (master,sender,recipient,signature,slot,tx_index,ordinal,amount_sol,ts)
                        VALUES(?,?,?,?,?,?,?,?,?)
                    """,(master,sender,target,tx['signature'],slot,tx.get('tx_index'),transfer['ordinal'],
                          transfer['amount_sol'],tx['ts']))
                    if depth<max_depth and not wide_fanout:
                        reparent=not self._allowed_path(db,master,target)
                        connected_count=sum(self._allowed_path(db,master,row['address']) for row in
                                            db.execute("SELECT address FROM links WHERE master=?",(master,))) if reparent else 0
                        db.execute("""
                        INSERT INTO links(master,address,parent,depth,signature,slot,tx_index,ordinal)
                        SELECT ?,?,?,?,?,?,?,? WHERE ? < ?
                        ON CONFLICT(master,address) DO UPDATE SET parent=excluded.parent,depth=excluded.depth,
                            signature=excluded.signature,slot=excluded.slot,tx_index=excluded.tx_index,ordinal=excluded.ordinal
                        WHERE excluded.slot<links.slot OR (excluded.slot=links.slot AND
                         ((excluded.signature=links.signature AND excluded.ordinal<links.ordinal) OR
                          (excluded.tx_index IS NOT NULL AND links.tx_index IS NOT NULL AND excluded.tx_index<links.tx_index))) OR ?
                        """,(master,target,sender,depth+1,tx['signature'],slot,tx.get('tx_index'),
                              transfer['ordinal'],connected_count,max_wallets,int(reparent)))
                if self.known(db,master,target,point) is None:
                    continue
                evidence=self.confidence(db,master,sender,point)
                updated=self._emit(db,f"sol:{master}:{tx['signature']}:{transfer['ordinal']}",
                                   'sol',tx,master,{**transfer,**evidence},False)
                count+=updated
                if updated and target!=master and transfer['amount_sol']>=.005 and not wide_fanout:
                    db.execute("INSERT OR IGNORE INTO distribution_queue VALUES(?,?,?,?,?,?,?)",
                               (master,tx['signature'],transfer['ordinal'],tx['ts'],sender,target,transfer['amount_sol']))
                    # The slow detector keeps exact order and runs only on plausible cluster funding.
                    if evidence['confidence'] in ('master','corroborated'):
                        db.execute("INSERT OR IGNORE INTO sequential_legs(master,sender,recipient,signature,ordinal,ts,slot,tx_index,amount_sol) VALUES(?,?,?,?,?,?,?,?,?)",
                                   (master,sender,target,tx['signature'],transfer['ordinal'],tx['ts'],slot,tx.get('tx_index'),transfer['amount_sol']))
                for row in db.execute("SELECT DISTINCT mint FROM candidates WHERE master=? AND wallet=?",(master,target)):
                    candidate_mints.add(row['mint'])
            for event in pump:
                mint,kind=event['mint'],event['kind']
                point={**tx,'ordinal':event['ordinal']}
                if kind=='launch':
                    if self.known(db,master,event['wallet'],point,inclusive=False) is None:
                        continue
                    inserted=db.execute("""
                    INSERT OR IGNORE INTO launches(master,mint,creator,signature,ts,slot,ordinal,tx_index,symbol)
                        VALUES(?,?,?,?,?,?,?,?,?)
                    """,(master,mint,event['wallet'],tx['signature'],tx['ts'],slot,event['ordinal'],tx.get('tx_index'), event.get('symbol') if valid_symbol(event.get('symbol')) else None)).rowcount
                    if inserted:
                        enriched={**event,**self.confidence(db,master,event['wallet'],point)}
                        count+=self._emit(db,f"launch:{master}:{mint}",'launch',tx,master,enriched,telegram)
                elif kind=='migration' and event.get('pool'):
                    db.execute("""
                        INSERT INTO migrations(master,mint,pool,signature,slot,tx_index,ordinal) VALUES(?,?,?,?,?,?,?)
                        ON CONFLICT(master,mint,pool) DO UPDATE SET tx_index=coalesce(migrations.tx_index,excluded.tx_index),
                        ordinal=coalesce(migrations.ordinal,excluded.ordinal)
                        WHERE migrations.signature=excluded.signature
                    """,(master,mint,event['pool'],tx['signature'],slot,tx.get('tx_index'),event['ordinal']))
                elif kind in ('buy','sell'):
                    if (self.known(db,master,event['wallet'],point,inclusive=False) is None
                        and not db.execute("SELECT 1 FROM launches WHERE master=? AND mint=?",(master,mint)).fetchone()):
                        continue
                    db.execute("""
                    INSERT INTO candidates(master,mint,kind,wallet,signature,ts,slot,ordinal,
                        venue,pool,amount_sol,quantity,decimals,tx_index) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(master,signature,ordinal) DO UPDATE SET tx_index=coalesce(candidates.tx_index,excluded.tx_index)
                    """,(master,mint,kind,event['wallet'],tx['signature'],tx['ts'],slot,event['ordinal'],
                          event['venue'],event.get('pool'),event.get('amount_sol'),qtext(event.get('quantity')),
                          event.get('decimals'),tx.get('tx_index')))
                if kind=='launch' and valid_symbol(event.get('symbol')):
                    # Only replay of the exact recognized creation instruction can fill a missing symbol.
                    db.execute("UPDATE launches SET symbol=coalesce(symbol,?) WHERE master=? AND mint=? AND signature=? AND ordinal=?",
                               (event['symbol'],master,mint,tx['signature'],event['ordinal']))
                if kind=='launch' and tx.get('tx_index') is not None:
                    db.execute("UPDATE launches SET tx_index=coalesce(tx_index,?) WHERE master=? AND mint=? AND signature=?",
                               (tx['tx_index'],master,mint,tx['signature']))
                candidate_mints.add(mint)
            for mint in candidate_mints:
                launch=db.execute("SELECT * FROM launches WHERE master=? AND mint=?", (master,mint)).fetchone()
                if launch:
                    migrations=db.execute("SELECT * FROM migrations WHERE master=? AND mint=? AND slot>=? "
                                          "ORDER BY slot,coalesce(tx_index,2147483647),ordinal", (master,mint,launch['slot']))
                    for row in migrations:
                        move=dict(row)
                        if self.before(dict(launch),move):
                            db.execute("UPDATE launches SET pool=?,pool_slot=?,pool_signature=?,pool_tx_index=?,pool_ordinal=? "
                                       "WHERE master=? AND mint=?",
                                       (move['pool'],move['slot'],move['signature'],move['tx_index'],move['ordinal'],master,mint))
                            break
                count+=self._promote(db,master,mint,telegram)
            db.execute("DELETE FROM candidates WHERE ts < ? AND master=?", (int(time.time())-7*86400,master))
        return count

    def _promote(self, db, master, mint, telegram):
        raw=db.execute("SELECT * FROM launches WHERE master=? AND mint=?", (master,mint)).fetchone()
        if not raw:
            return 0
        launch=dict(raw)
        count=0
        for kind in ('buy','sell'):
            key=f"{kind}:{master}:{mint}"
            if db.execute("SELECT 1 FROM signals WHERE event_key=?",(key,)).fetchone():
                continue
            candidates=db.execute("""
              SELECT * FROM candidates WHERE master=? AND mint=? AND kind=? AND slot>=?
              ORDER BY slot,coalesce(tx_index,2147483647),ordinal,signature
            """,(master,mint,kind,launch['slot']))
            for row in candidates:
                trade=dict(row)
                if kind=='buy' and trade['wallet']==launch['creator']:
                    continue
                if not self.before(launch,trade) or self.known(db,master,trade['wallet'],trade,inclusive=False) is None:
                    continue
                if trade['venue']=='PumpSwap':
                    if not launch['pool'] or trade['pool']!=launch['pool']:
                        continue
                    move={'slot':launch['pool_slot'],'signature':launch['pool_signature'],
                          'tx_index':launch['pool_tx_index'],'ordinal':launch['pool_ordinal']}
                    if not self.before(move,trade):
                        continue
                elif trade['venue']!='pump.fun':
                    continue
                evidence=self.confidence(db,master,trade['wallet'],trade)
                fresh=abs(int(time.time())-trade['ts'])<=180
                count+=self._emit(db,key,kind,trade,master,{**trade,**evidence},telegram and fresh)
                break
        return count

    def flush_distributions(self, *, telegram=False, now=None):
        # An anchored 15-second window can cross clock boundaries.
        now=int(time.time()) if now is None else int(now)
        count=0
        with self.write() as db:
            db.execute("BEGIN IMMEDIATE")
            masters=db.execute("SELECT DISTINCT master FROM distribution_queue WHERE ts<=?",(now-15,)).fetchall()
            for row in masters:
                master=row['master']
                for _ in range(50):
                    first=db.execute("SELECT MIN(ts) FROM distribution_queue WHERE master=?",(master,)).fetchone()[0]
                    if first is None or first+15>now:
                        break
                    legs=[dict(row) for row in db.execute("""
                        SELECT * FROM distribution_queue WHERE master=? AND ts BETWEEN ? AND ?
                        ORDER BY ts,signature,ordinal
                    """,(master,first,first+15))]
                    legs=[leg for leg in legs if self._allowed_path(db,master,leg['sender']) and self._allowed_path(db,master,leg['recipient'])]
                    recipients=len({leg['recipient'] for leg in legs})
                    if recipients>=3:
                        first_leg,last_leg=legs[0],legs[-1]
                        event=dict(wallet=master,amount_sol=round(sum(leg['amount_sol'] for leg in legs),9),
                                   confidence='master',evidence_count=len(legs),evidence=legs[:5],
                                   transfer_count=len(legs),recipient_count=recipients,
                                   distribution_mode='burst',distribution_window_sec=15,
                                   funding_span_sec=last_leg['ts']-first_leg['ts'],detected_at=now)
                        stamp={'signature':first_leg['signature'],'ts':last_leg['ts']}
                        count+=self._emit(db,f"distribution:{master}:{first_leg['signature']}:{first_leg['ordinal']}",
                                          'distribution',stamp,master,event,telegram and abs(now-stamp['ts'])<=180)
                        db.executemany("UPDATE sequential_legs SET covered=1 WHERE master=? AND signature=? AND ordinal=?",
                                       [(master,leg['signature'],leg['ordinal']) for leg in legs])
                    db.execute("DELETE FROM distribution_queue WHERE master=? AND ts BETWEEN ? AND ?",
                               (master,first,first+15))
            count+=self._flush_sequential(db,now,telegram)
        return count

    def _flush_sequential(self, db, now, telegram):
        # Wait for the burst queue before using a funding leg; the same evidence cannot alert twice.
        pending=db.execute("""
            SELECT l.* FROM sequential_legs l WHERE l.processed=0 AND l.ts<=?
              AND NOT EXISTS (SELECT 1 FROM distribution_queue q
                WHERE q.master=l.master AND q.signature=l.signature AND q.ordinal=l.ordinal)
            ORDER BY slot,coalesce(tx_index,2147483647),ordinal,signature LIMIT 500
        """,(now-15,)).fetchall()
        count=0
        for raw in pending:
            leg=dict(raw); master,sender,stamp=leg['master'],leg['sender'],leg['ts']
            db.execute("UPDATE sequential_legs SET processed=1 WHERE master=? AND signature=? AND ordinal=?",
                       (master,leg['signature'],leg['ordinal']))
            if leg['covered'] or not self._allowed_path(db,master,sender) or not self._allowed_path(db,master,leg['recipient']):
                continue
            if self.confidence(db,master,sender,leg)['confidence'] not in ('master','corroborated'):
                continue
            prev=db.execute("SELECT last_alert_ts FROM sequential_alerts WHERE master=? AND sender=?",(master,sender)).fetchone()
            if prev and stamp<=prev[0]+300:
                continue
            rows=db.execute("""
                SELECT * FROM sequential_legs WHERE master=? AND sender=? AND processed=1 AND covered=0
                  AND ts BETWEEN ? AND ?
                ORDER BY slot,coalesce(tx_index,2147483647),ordinal,signature
            """,(master,sender,stamp-300,stamp))
            legs=[dict(row) for row in rows if self.before(dict(row),leg,inclusive=True) and self._allowed_path(db,master,row['recipient'])]
            recipients=len({row['recipient'] for row in legs})
            if recipients<3 or not legs:
                continue
            first=legs[0]
            span=stamp-first['ts']
            if span<=15:
                continue
            event={**self.confidence(db,master,sender,leg),
                   'wallet':sender,'amount_sol':round(sum(item['amount_sol'] for item in legs),9),
                   'distribution_mode':'sequential','distribution_window_sec':300,'funding_span_sec':span,
                   'detected_at':now,'transfer_count':len(legs),'recipient_count':recipients,
                   'evidence_count':len(legs),'evidence':legs[:5]}
            emitted=self._emit(db,f"sequential:{master}:{sender}:{leg['signature']}:{leg['ordinal']}",
                               'distribution',leg,master,event,telegram and abs(now-stamp)<=180)
            if emitted:
                count+=1
                db.execute("INSERT INTO sequential_alerts VALUES(?,?,?) ON CONFLICT(master,sender) DO UPDATE SET last_alert_ts=max(last_alert_ts,excluded.last_alert_ts)",
                           (master,sender,stamp))
                db.executemany("UPDATE sequential_legs SET covered=1 WHERE master=? AND signature=? AND ordinal=?",
                               [(master,item['signature'],item['ordinal']) for item in legs])
        # Preserve evidence needed by unfinished historical batches and keep a bounded live window.
        oldest=db.execute("SELECT MIN(ts) FROM sequential_legs WHERE processed=0").fetchone()[0]
        cutoff=min(now-1800,oldest-300) if oldest is not None else now-1800
        db.execute("DELETE FROM sequential_legs WHERE processed=1 AND ts<?",(cutoff,))
        return count

    def state(self, after):
        # If a tab falls far behind, deliver the next page, not the newest page.
        events = self.rows("""
          SELECT * FROM (
            SELECT s.id,s.kind,s.ts,s.master,w.label AS cluster,s.wallet,s.destination AS "to",
                   s.mint,s.signature,s.amount_sol,s.quantity,s.decimals,s.venue,s.telegram,s.live,
                   s.confidence,s.evidence_count,s.evidence_json,s.transfer_count,s.recipient_count,
                     s.distribution_mode,s.distribution_window_sec,s.funding_span_sec,s.detected_at
              FROM signals s JOIN watches w ON w.address=s.master
              WHERE s.id>?
              ORDER BY CASE WHEN ?>0 THEN s.id ELSE -s.id END LIMIT 150
          ) ORDER BY id DESC
        """, (after,after))
        for event in events:
            event['evidence']=json.loads(event.pop('evidence_json'))
            event['wallet_exchange']=self.exchange_labels.get(event['wallet'])
            event['destination_exchange']=self.exchange_labels.get(event.get('to'))
        tokens = self.rows("""
          SELECT l.mint,l.master,l.creator,l.signature,l.ts,l.symbol,w.label AS cluster,
            CASE WHEN l.pool IS NULL THEN 'pump.fun' ELSE 'PumpSwap' END AS venue,l.pool
          FROM launches l JOIN watches w ON w.address=l.master ORDER BY l.ts DESC LIMIT 200
        """)
        for token in tokens:
            if not valid_symbol(token.get("symbol")):
                token["symbol"] = None
        cursor = max((x['id'] for x in events),default=after)
        counts = self.rows("""
            SELECT (SELECT COUNT(*) FROM links)+(SELECT COUNT(*) FROM watches) AS wallets,
                   (SELECT COUNT(*) FROM watches) AS clusters,
                   (SELECT COUNT(*) FROM launches) AS tokens,
                   (SELECT COUNT(*) FROM signals) AS signals
        """)[0]
        clusters = []
        watches = self.watches()
        for row in watches:
            master = row['address']
            if master in self.excluded: continue
            links = self.rows("SELECT address,parent,depth,signature FROM links WHERE master=? ORDER BY depth,rowid",
                              (master,))
            with closing(self.connect()) as db:
                links=[{**link,**self.confidence(db,master,link['address'])} for link in links
                       if self._allowed_path(db,master,link['address'])]
            clusters.append({'master':master,'cluster':row['label'],
                             'wallets':[{'address':master,'depth':0,'parent':None,'signature':None,
                                         'confidence':'master','evidence_count':0,'evidence':[]}]+links})
        counts['wallets']=sum(len(cluster['wallets']) for cluster in clusters)
        counts['clusters']=len(clusters)
        delivery = {str(r['id']):r['telegram'] for r in self.rows(
            "SELECT id,telegram FROM signals ORDER BY id DESC LIMIT 160")}
        return dict(watches=watches,events=events,tokens=tokens,clusters=clusters,metrics=counts,
                    last_id=cursor,delivery=delivery)

    def claim_telegram(self):
        now = int(time.time())
        with self.write() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("""
                SELECT s.*,w.label AS cluster FROM signals s JOIN watches w ON w.address=s.master
                WHERE s.telegram='pending' AND s.next_attempt<=? ORDER BY s.id LIMIT 1
            """,(now,)).fetchone()
            if not row:
                return None
            db.execute("UPDATE signals SET telegram='sending',attempts=attempts+1 WHERE id=?", (row['id'],))
            return dict(row)

    def mark_telegram(self, row, state, retry=0):
        with self.write() as db:
            db.execute("UPDATE signals SET telegram=?,next_attempt=? WHERE id=?",
                       (state,int(time.time())+retry,row['id']))


def qtext(quantity):
    return str(quantity) if quantity is not None else None
