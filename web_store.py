"""Persistent web watchlist, chain evidence, and Telegram delivery state."""
from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import sqlite3
import time
from contextlib import contextmanager, closing
from pathlib import Path
from exchange_registry import load_exchange_labels, load_service_labels
from web_pool import canonical_pool
from web_chain import valid_symbol, valid_address


class HistoryChanged(ValueError):
    pass


class InvestigationNotFound(LookupError):
    pass


_EVENT_COLUMNS="""SELECT s.id,s.kind,s.ts,s.master,w.label AS cluster,s.wallet,s.destination AS "to",
                   s.mint,s.signature,s.amount_sol,s.quantity,s.decimals,s.venue,s.telegram,s.live,s.historical,
                   s.confidence,s.evidence_count,s.evidence_json,s.transfer_count,s.recipient_count,
                   s.distribution_mode,s.distribution_window_sec,s.funding_span_sec,s.detected_at,s.flow_role,
                   s.corrected_at,s.chain_slot,s.chain_tx_index,s.chain_ordinal,
                   s.linked_amount_sol,s.unlinked_amount_sol,s.linked_count,s.unknown_count,s.sender_count,s.net_amount_sol,s.amount_semantics,s.flow_window_start_ts,s.flow_window_end_ts
              FROM signals s JOIN watches w ON w.address=s.master"""
_HISTORY_ORDER="s.ts,coalesce(s.chain_slot,-1),coalesce(s.chain_tx_index,-1),coalesce(s.chain_ordinal,-1),s.id"
_VISIBLE_SIGNAL="""s.id>coalesce((SELECT cutoff FROM panel_reset WHERE scope='dashboard' AND master=''),0)
 AND s.id>coalesce((SELECT cutoff FROM panel_reset WHERE scope='wallet' AND master=s.master),0)
 AND (s.kind='sol' OR s.id>coalesce((SELECT cutoff FROM panel_reset WHERE scope='alerts' AND master=''),0))"""
_VISIBLE_TOKEN="NOT EXISTS (SELECT 1 FROM panel_hidden_tokens h WHERE h.master=l.master AND h.mint=l.mint)"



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
            CREATE TABLE IF NOT EXISTS deferred_events (
                master TEXT NOT NULL, signature TEXT NOT NULL, ordinal INTEGER NOT NULL,
                category TEXT NOT NULL, actor TEXT NOT NULL, slot INTEGER NOT NULL, tx_index INTEGER,
                stamp TEXT NOT NULL, payload TEXT NOT NULL, seen_at INTEGER NOT NULL,
                max_depth INTEGER NOT NULL, max_wallets INTEGER NOT NULL,
                recipient TEXT, inbound_recorded INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(master,signature,ordinal,category));
            CREATE INDEX IF NOT EXISTS deferred_actor ON deferred_events(master,actor,slot);
            CREATE INDEX IF NOT EXISTS deferred_seen ON deferred_events(master,seen_at);
            CREATE TABLE IF NOT EXISTS deferred_stats(master TEXT PRIMARY KEY, expired INTEGER NOT NULL DEFAULT 0,
                dropped INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS signals (
                id INTEGER PRIMARY KEY AUTOINCREMENT, event_key TEXT NOT NULL UNIQUE,
                kind TEXT NOT NULL, ts INTEGER NOT NULL, master TEXT NOT NULL, wallet TEXT NOT NULL,
                destination TEXT, mint TEXT, signature TEXT NOT NULL, amount_sol REAL,
                quantity TEXT, decimals INTEGER, venue TEXT NOT NULL,
                telegram TEXT NOT NULL DEFAULT 'off', live INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS transaction_observations (
                master TEXT NOT NULL,signature TEXT NOT NULL,historical INTEGER NOT NULL,
                PRIMARY KEY(master,signature));
            CREATE TABLE IF NOT EXISTS funding_evidence (
                master TEXT NOT NULL, sender TEXT NOT NULL, recipient TEXT NOT NULL,
                signature TEXT NOT NULL, slot INTEGER NOT NULL, tx_index INTEGER,
                ordinal INTEGER NOT NULL, amount_sol REAL NOT NULL, ts INTEGER NOT NULL,
                PRIMARY KEY(master,signature,ordinal));
            CREATE INDEX IF NOT EXISTS funding_sender_time ON funding_evidence(master,sender,ts);
            CREATE INDEX IF NOT EXISTS funding_recipient_time ON funding_evidence(master,recipient,slot);
            CREATE TABLE IF NOT EXISTS flow_evidence (
                master TEXT NOT NULL, signature TEXT NOT NULL, ordinal INTEGER NOT NULL,
                sender TEXT NOT NULL, recipient TEXT NOT NULL, slot INTEGER NOT NULL, tx_index INTEGER,
                ts INTEGER NOT NULL, lamports INTEGER NOT NULL CHECK(lamports>0),
                sender_linked INTEGER NOT NULL, recipient_linked INTEGER NOT NULL,
                boundary TEXT, distribution_status INTEGER NOT NULL DEFAULT 0,
                accumulation_status INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(master,signature,ordinal));
            CREATE INDEX IF NOT EXISTS flow_sender ON flow_evidence(master,sender,ts);
            CREATE INDEX IF NOT EXISTS flow_recipient ON flow_evidence(master,recipient,ts);
            CREATE INDEX IF NOT EXISTS flow_recent ON flow_evidence(master,slot DESC,tx_index DESC,ordinal DESC);
            CREATE INDEX IF NOT EXISTS flow_distribution ON flow_evidence(distribution_status,ts,master,sender);
            CREATE INDEX IF NOT EXISTS flow_accumulation ON flow_evidence(accumulation_status,ts,master,recipient);
            CREATE TABLE IF NOT EXISTS flow_signal_members (
                master TEXT NOT NULL, signature TEXT NOT NULL, ordinal INTEGER NOT NULL,
                kind TEXT NOT NULL, event_key TEXT NOT NULL,
                PRIMARY KEY(master,signature,ordinal,kind));
            CREATE INDEX IF NOT EXISTS flow_signal_key ON flow_signal_members(event_key);
            CREATE TABLE IF NOT EXISTS distribution_episodes (
                master TEXT NOT NULL, sender TEXT NOT NULL, first_ts INTEGER NOT NULL, event_key TEXT NOT NULL,
                PRIMARY KEY(master,sender,event_key));
            CREATE TABLE IF NOT EXISTS accumulation_episodes (
                master TEXT NOT NULL, recipient TEXT NOT NULL, first_ts INTEGER NOT NULL, event_key TEXT NOT NULL,
                PRIMARY KEY(master,recipient));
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
            CREATE TABLE IF NOT EXISTS investigation_collections (
                id TEXT PRIMARY KEY, name TEXT NOT NULL, notes TEXT NOT NULL DEFAULT '',
                created_at INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS investigation_entries (
                collection_id TEXT NOT NULL, address TEXT NOT NULL, label TEXT NOT NULL DEFAULT '',
                note TEXT NOT NULL DEFAULT '', created_at INTEGER NOT NULL,
                PRIMARY KEY(collection_id,address));
            CREATE TABLE IF NOT EXISTS history_revision (
                singleton INTEGER PRIMARY KEY CHECK(singleton=1), revision INTEGER NOT NULL);
            INSERT OR IGNORE INTO history_revision VALUES(1,0);
            CREATE TABLE IF NOT EXISTS panel_reset (
                scope TEXT NOT NULL, master TEXT NOT NULL DEFAULT '', cutoff INTEGER NOT NULL,
                PRIMARY KEY(scope,master));
            CREATE TABLE IF NOT EXISTS panel_hidden_tokens (
                master TEXT NOT NULL, mint TEXT NOT NULL, PRIMARY KEY(master,mint));
            """)
        # A previous send interrupted between request and response is not replayed automatically.
        with self.write() as db:
            if 'live' not in {row['name'] for row in db.execute('PRAGMA table_info(signals)')}:
                db.execute('ALTER TABLE signals ADD COLUMN live INTEGER NOT NULL DEFAULT 0')
            for table, columns in {
                'signals': [('confidence', "TEXT NOT NULL DEFAULT 'unknown'"),('evidence_count','INTEGER NOT NULL DEFAULT 0'),
                            ('evidence_json',"TEXT NOT NULL DEFAULT '[]'"),('transfer_count','INTEGER'),
                            ('recipient_count','INTEGER'),('distribution_mode','TEXT'),('distribution_window_sec','INTEGER'),
                            ('funding_span_sec','INTEGER'),('detected_at','INTEGER'),('flow_role','TEXT'),('chain_slot','INTEGER'),('chain_tx_index','INTEGER'),('chain_ordinal','INTEGER'),('corrected_at','INTEGER'),('linked_amount_sol','REAL'),('unlinked_amount_sol','REAL'),
                            ('linked_count','INTEGER'),('unknown_count','INTEGER'),('sender_count','INTEGER'),
                            ('net_amount_sol','REAL'),('amount_semantics','TEXT'),('flow_window_start_ts','INTEGER'),('flow_window_end_ts','INTEGER'),('historical','INTEGER NOT NULL DEFAULT 0')],
                'flow_evidence': [('historical','INTEGER NOT NULL DEFAULT 0')],
                'sequential_alerts': [('event_key','TEXT')],
                'launches': [('symbol','TEXT'),('tx_index','INTEGER'),('pool_tx_index','INTEGER'),('pool_ordinal','INTEGER'),('pool_verified','INTEGER NOT NULL DEFAULT 0')],
                'links': [('tx_index','INTEGER'),('ordinal','INTEGER')],
                'candidates': [('tx_index','INTEGER'),('seen_at','INTEGER')],
                'migrations': [('tx_index','INTEGER'),('ordinal','INTEGER'),('verified','INTEGER NOT NULL DEFAULT 0'),('quote_mint','TEXT')],
                'deferred_events': [('recipient','TEXT'),('inbound_recorded','INTEGER NOT NULL DEFAULT 0')],
            }.items():
                existing={row['name'] for row in db.execute(f'PRAGMA table_info({table})')}
                for field,field_type in columns:
                    if field not in existing:
                        db.execute(f'ALTER TABLE {table} ADD COLUMN {field} {field_type}')
            self._migrate_flow(db)
            db.execute("CREATE INDEX IF NOT EXISTS deferred_recipient ON deferred_events(master,recipient,slot)")
            for row in db.execute("SELECT rowid,master,signature,ordinal,payload FROM deferred_events WHERE category='transfer' AND recipient IS NULL").fetchall():
                recipient=json.loads(row['payload']).get('to')
                raw=db.execute("SELECT 1 FROM signals WHERE event_key=?",(f"sol:{row['master']}:{row['signature']}:{row['ordinal']}",)).fetchone()
                db.execute("UPDATE deferred_events SET recipient=?,inbound_recorded=? WHERE rowid=?",(recipient,int(bool(raw)),row['rowid']))
            db.execute("UPDATE candidates SET seen_at=? WHERE seen_at IS NULL",(int(time.time()),))
            db.execute("UPDATE signals SET telegram='unknown' WHERE telegram='sending'")
            db.executescript("""
                CREATE INDEX IF NOT EXISTS activity_detection_time
                  ON signals(detected_at) WHERE historical=0;
                CREATE INDEX IF NOT EXISTS history_master_order
                  ON signals(master,ts DESC,chain_slot DESC,chain_tx_index DESC,chain_ordinal DESC,id DESC);
                CREATE INDEX IF NOT EXISTS history_kind_order
                  ON signals(master,kind,ts DESC,chain_slot DESC,chain_tx_index DESC,chain_ordinal DESC,id DESC);
                CREATE TRIGGER IF NOT EXISTS history_order_change AFTER UPDATE OF
                    ts,chain_slot,chain_tx_index,chain_ordinal,master,kind ON signals
                    WHEN OLD.ts IS NOT NEW.ts OR OLD.chain_slot IS NOT NEW.chain_slot
                      OR OLD.chain_tx_index IS NOT NEW.chain_tx_index
                      OR OLD.chain_ordinal IS NOT NEW.chain_ordinal OR OLD.master IS NOT NEW.master
                      OR OLD.kind IS NOT NEW.kind
                    BEGIN UPDATE history_revision SET revision=revision+1 WHERE singleton=1; END;
                CREATE TRIGGER IF NOT EXISTS history_delete AFTER DELETE ON signals
                    BEGIN UPDATE history_revision SET revision=revision+1 WHERE singleton=1; END;
            """)

    def _migrate_flow(self, db):
        db.execute("CREATE TABLE IF NOT EXISTS flow_migrations (version INTEGER PRIMARY KEY)")
        if db.execute("SELECT 1 FROM flow_migrations WHERE version=1").fetchone():
            return
        # Old evidence keyed by recipient/signature discarded multiple instructions in one transaction.
        keys=[row['name'] for row in sorted(db.execute('PRAGMA table_info(funding_evidence)'),key=lambda r:r['pk']) if row['pk']]
        if keys!=['master','signature','ordinal']:
            db.execute("ALTER TABLE funding_evidence RENAME TO funding_evidence_legacy")
            db.execute("""CREATE TABLE funding_evidence(master TEXT NOT NULL,sender TEXT NOT NULL,
                recipient TEXT NOT NULL,signature TEXT NOT NULL,slot INTEGER NOT NULL,tx_index INTEGER,
                ordinal INTEGER NOT NULL,amount_sol REAL NOT NULL,ts INTEGER NOT NULL,
                PRIMARY KEY(master,signature,ordinal))""")
            db.execute("INSERT OR IGNORE INTO funding_evidence SELECT * FROM funding_evidence_legacy")
            db.execute("DROP TABLE funding_evidence_legacy")
            db.execute("CREATE INDEX funding_sender_time ON funding_evidence(master,sender,ts)")
            db.execute("CREATE INDEX funding_recipient_time ON funding_evidence(master,recipient,slot)")
        # Preserve existing evidence and the old pending detector, without replaying historical alerts.
        db.execute("""INSERT OR IGNORE INTO flow_evidence(master,signature,ordinal,sender,recipient,slot,tx_index,ts,lamports,
            sender_linked,recipient_linked,distribution_status,accumulation_status)
            SELECT f.master,f.signature,f.ordinal,f.sender,f.recipient,f.slot,f.tx_index,f.ts,
                CAST(round(f.amount_sol*1000000000) AS INTEGER),1,
                EXISTS(SELECT 1 FROM links l WHERE l.master=f.master AND l.address=f.recipient),3,2
            FROM funding_evidence f WHERE round(f.amount_sol*1000000000)>0""")
        db.execute("""INSERT OR IGNORE INTO flow_evidence(master,signature,ordinal,sender,recipient,slot,tx_index,ts,lamports,
            sender_linked,recipient_linked,boundary,distribution_status,accumulation_status)
            SELECT master,signature,chain_ordinal,wallet,destination,chain_slot,chain_tx_index,ts,
                CAST(round(amount_sol*1000000000) AS INTEGER),
                flow_role IN ('transfer','return','outbound_unlinked'),flow_role IN ('transfer','return','inbound'),
                CASE WHEN flow_role='exchange_boundary' THEN 'exchange' END,3,2
            FROM signals WHERE kind='sol' AND destination IS NOT NULL AND chain_slot IS NOT NULL
                AND chain_ordinal IS NOT NULL AND round(amount_sol*1000000000)>0""")
        db.execute("""UPDATE flow_evidence SET distribution_status=1 WHERE EXISTS
            (SELECT 1 FROM distribution_queue q WHERE q.master=flow_evidence.master
             AND q.signature=flow_evidence.signature AND q.ordinal=flow_evidence.ordinal)""")
        db.execute("DELETE FROM distribution_queue")
        db.execute("INSERT INTO flow_migrations VALUES(1)")

    @staticmethod
    def _lamports(transfer):
        exact=transfer.get('lamports')
        if type(exact) is int:
            return exact if 0<exact<=2**63-1 else 0
        amount=transfer.get('amount_sol')
        try:
            value=round(amount*1000000000)
        except (OverflowError,TypeError,ValueError):
            return 0
        return value if 0<value<=2**63-1 else 0

    def _record_flow(self, db, master, tx, transfer, sender_linked, recipient_linked, boundary=None):
        sender,target=transfer['wallet'],transfer['to']
        lamports=self._lamports(transfer)
        if not lamports or sender==target:
            return False
        key=(master,tx['signature'],transfer['ordinal'])
        previous=db.execute("SELECT * FROM flow_evidence WHERE master=? AND signature=? AND ordinal=?",key).fetchone()
        if previous and (previous['sender'],previous['recipient'],previous['lamports'],previous['slot'])!=(sender,target,lamports,tx['slot']):
            # A repeated observation must describe the same instruction; never merge conflicting evidence.
            return False
        distribution=int(sender_linked and target!=master and not boundary)
        accumulation=int((sender_linked or recipient_linked) and not boundary)
        db.execute("""INSERT INTO flow_evidence(master,signature,ordinal,sender,recipient,slot,tx_index,ts,lamports,
                sender_linked,recipient_linked,boundary,distribution_status,accumulation_status,historical)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(master,signature,ordinal) DO UPDATE SET
                tx_index=coalesce(flow_evidence.tx_index,excluded.tx_index),
                sender_linked=max(flow_evidence.sender_linked,excluded.sender_linked),
                recipient_linked=max(flow_evidence.recipient_linked,excluded.recipient_linked),
                boundary=coalesce(excluded.boundary,flow_evidence.boundary),
                distribution_status=max(flow_evidence.distribution_status,excluded.distribution_status),
                accumulation_status=max(flow_evidence.accumulation_status,excluded.accumulation_status)""",
            (*key,sender,target,tx['slot'],tx.get('tx_index'),tx['ts'],lamports,int(sender_linked),int(recipient_linked),
             boundary,distribution,accumulation,int(bool(tx.get('historical')) or self._historical_signature(db,master,tx['signature']))))
        if previous is None:
            # Late-arriving debits/credits may change the observed net of an already emitted accumulation.
            for row in db.execute("""SELECT event_key,wallet,flow_window_start_ts,flow_window_end_ts FROM signals
                    WHERE master=? AND kind='accumulation' AND wallet IN (?,?) AND ? BETWEEN flow_window_start_ts AND flow_window_end_ts""",
                    (master,sender,target,tx['ts'])).fetchall():
                net=self._net_ingress(db,master,row['wallet'],row['flow_window_start_ts'],row['flow_window_end_ts'])
                db.execute("UPDATE signals SET net_amount_sol=?,corrected_at=? WHERE event_key=?",(net,int(time.time()),row['event_key']))
        return bool(distribution and (previous is None or previous['distribution_status']==0))

    def _prior_observed_recipient(self, db, master, address, point):
        # A capped recipient is factual graph evidence, not an admitted path; keep its observed movements separately.
        return any(self.before(dict(row),point) for row in db.execute("""
            SELECT slot,tx_index,signature,ordinal FROM flow_evidence WHERE master=? AND recipient=?
                AND sender_linked=1 AND boundary IS NULL AND slot<=?""",(master,address,point['slot'])))

    def _eligible_flow(self, db, master, leg, direction):
        if leg.get('boundary') or leg['sender'] in self.excluded or leg['recipient'] in self.excluded:
            return False
        if direction=='distribution':
            return self.known(db,master,leg['sender'],leg,inclusive=False) is not None
        return (self.known(db,master,leg['sender'],leg,inclusive=False) is not None or
                self.known(db,master,leg['recipient'],leg,inclusive=False) is not None)

    def _flow_totals(self, db, master, legs, direction):
        # Count unique endpoints and exact lamports, never sum a path of relayed funds as a single transfer.
        address_field='recipient' if direction=='distribution' else 'sender'
        linked,unknown=set(),set()
        known_lamports=unknown_lamports=0
        for leg in legs:
            address=leg[address_field]
            amount=leg.get('lamports')
            if amount is None:
                amount=round(leg['amount_sol']*1000000000)
            if self.known(db,master,address,leg,inclusive=direction=='distribution') is not None:
                linked.add(address); known_lamports+=amount
            else:
                unknown.add(address); unknown_lamports+=amount
        # Endpoint counts do not overlap; volume classifications still reflect each transfer's point in time.
        unknown-=linked
        return {'amount_sol':(known_lamports+unknown_lamports)/1000000000,
                'linked_amount_sol':known_lamports/1000000000,'unlinked_amount_sol':unknown_lamports/1000000000,
                'linked_count':len(linked),'unknown_count':len(unknown),
                ('recipient_count' if direction=='distribution' else 'sender_count'):len(linked|unknown)}

    @staticmethod
    def _flow_leg(row):
        return {**dict(row),'amount_sol':row['lamports']/1000000000}

    def _save_members(self, db, master, kind, event_key, legs):
        db.executemany("INSERT OR IGNORE INTO flow_signal_members VALUES(?,?,?,?,?)",
                       [(master,leg['signature'],leg['ordinal'],kind,event_key) for leg in legs])

    def _members(self, db, event_key):
        return [self._flow_leg(row) for row in db.execute("""SELECT f.* FROM flow_evidence f JOIN flow_signal_members m
            ON m.master=f.master AND m.signature=f.signature AND m.ordinal=f.ordinal WHERE m.event_key=?
            ORDER BY f.ts,f.slot,coalesce(f.tx_index,2147483647),f.ordinal,f.signature""",(event_key,))]

    def _net_ingress(self, db, master, recipient, first_ts, last_ts):
        # Observed direct receipts minus observed direct outflows in this block-time interval.
        # Fees, unobserved transactions, and the origin of fungible lamports are not inferred.
        return sum(row['lamports'] if row['recipient']==recipient else -row['lamports'] for row in db.execute("""
            SELECT sender,recipient,lamports FROM flow_evidence WHERE master=?
                AND (sender=? OR recipient=?) AND ts BETWEEN ? AND ?""",
            (master,recipient,recipient,first_ts,last_ts)))/1000000000
    def _refresh_flow_signal(self, db, master, kind, event_key, now):
        legs=self._members(db,event_key)
        if not legs:
            return
        totals=self._flow_totals(db,master,legs,kind)
        first_ts,last_ts=legs[0]['ts'],legs[-1]['ts']
        net=self._net_ingress(db,master,legs[0]['recipient'],first_ts,last_ts) if kind=='accumulation' else None
        db.execute("""UPDATE signals SET amount_sol=?,linked_amount_sol=?,unlinked_amount_sol=?,linked_count=?,unknown_count=?,
                transfer_count=?,recipient_count=?,sender_count=?,evidence_count=?,evidence_json=?,funding_span_sec=?,corrected_at=?,net_amount_sol=?,flow_window_start_ts=?,flow_window_end_ts=?
            WHERE event_key=?""",(totals['amount_sol'],totals['linked_amount_sol'],totals['unlinked_amount_sol'],
            totals['linked_count'],totals['unknown_count'],len(legs),totals.get('recipient_count'),totals.get('sender_count'),
            len(legs),json.dumps(legs[:5],separators=(',',':')),last_ts-first_ts,now,net,first_ts,last_ts,event_key))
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

    def _path_depth(self, db, master, address):
        seen=set()
        point=None
        while address != master:
            if address in seen or address in self.excluded:
                return None
            seen.add(address)
            row=db.execute("SELECT parent,slot,signature,tx_index,ordinal FROM links WHERE master=? AND address=?",
                           (master,address)).fetchone()
            if not row or (point is not None and not self.before(dict(row),point)):
                return None
            point=dict(row)
            address=row['parent']
        return len(seen) if master not in self.excluded else None

    def _allowed_path(self, db, master, address):
        return self._path_depth(db,master,address) is not None

    def known(self, db, master, address, point, *, inclusive=True):
        seen=set()
        depth=0
        while address != master:
            if address in seen or address in self.excluded:
                return None
            seen.add(address)
            row=db.execute("SELECT parent,slot,signature,tx_index,ordinal FROM links WHERE master=? AND address=?",
                           (master,address)).fetchone()
            if not row or not self.before(dict(row),point,inclusive=inclusive):
                return None
            point=dict(row)
            inclusive=False
            address=row['parent']
            depth+=1
        return depth if master not in self.excluded else None

    def confidence(self, db, master, address, point=None):
        if not self._allowed_path(db,master,address) or (point is not None and self.known(db,master,address,point) is None):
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

    def monitor_priorities(self, master):
        """Prioritize observation work; the score is not a probability of common ownership."""
        if master in self.excluded:
            return []
        now=int(time.time())
        with closing(self.connect()) as db:
            active={master:0}
            active.update((row['address'],depth) for row in db.execute("SELECT address FROM links WHERE master=?",(master,))
                          if (depth:=self._path_depth(db,master,row['address'])) is not None)
            observed={}
            def entry(address):
                return observed.setdefault(address,{'last_seen':0,'transfer_count':0,'volume_lamports':0})
            for row in db.execute("""SELECT sender,recipient,last_seen,transfer_count,volume_lamports FROM (
                    SELECT sender,recipient,max(ts) AS last_seen,count(*) AS transfer_count,total(lamports) AS volume_lamports
                    FROM flow_evidence WHERE master=? AND ts>=? AND boundary IS NULL AND (sender_linked=1 OR recipient_linked=1)
                    GROUP BY sender,recipient)""",(master,now-1800)):
                sender,recipient=row['sender'],row['recipient']
                if sender in self.excluded or recipient in self.excluded:
                    continue
                for address in (sender,recipient):
                    if address in active or (address==recipient and sender in active):
                        target=entry(address)
                        target['last_seen']=max(target['last_seen'],row['last_seen'])
                        target['transfer_count']+=row['transfer_count']
                        target['volume_lamports']+=int(row['volume_lamports'])
            launches={row['creator']:row['last_launch'] for row in db.execute("SELECT creator,max(ts) AS last_launch FROM launches WHERE master=? GROUP BY creator",(master,))}
        ranked=[]
        for address in set(active)|set(observed):
            row=entry(address)
            recently=max(0,600-max(0,now-row['last_seen']))
            launch_bonus=3000 if address in launches and abs(now-launches[address])<=600 else 0
            depth=active.get(address)
            priority=1000000 if address==master else recently+launch_bonus+min(300,row['transfer_count']*5)+min(300,row['volume_lamports']//10000000)-(depth or 0)*10
            ranked.append(dict(address=address,depth=depth,active=address in active,priority=priority,**row))
        ranked.sort(key=lambda row:(-row['priority'],row['address']))
        return [row for row in ranked if row['active']]+[row for row in ranked if not row['active']][:120]

    def _flow_summary(self, db, master):
        counts=db.execute("""SELECT count(*) AS observed_edge_count,
                    coalesce(sum(CASE WHEN boundary IS NOT NULL THEN 1 ELSE 0 END),0) AS boundary_edge_count
            FROM flow_evidence WHERE master=?""",(master,)).fetchone()
        addresses=db.execute("""SELECT count(*) FROM (SELECT sender AS address FROM flow_evidence WHERE master=?
            UNION SELECT recipient FROM flow_evidence WHERE master=?)""",(master,master)).fetchone()[0]
        return {**dict(counts),'observed_address_count':addresses}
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
            return [{**row,'depth':self._path_depth(db,row['master'],address),'wallet_count':len(self.known_wallets(row['master'])),**self.confidence(db,row['master'],address)} for row in rows if self._allowed_path(db,row['master'],address)]

    def cursor(self, master, address):
        rows = self.rows("SELECT signature FROM cursors WHERE master=? AND address=?", (master,address))
        return rows[0]['signature'] if rows else None

    def advance(self, master, address, signature):
        with self.write() as db:
            db.execute("INSERT INTO cursors VALUES(?,?,?) ON CONFLICT(master,address) "
                       "DO UPDATE SET signature=excluded.signature", (master,address,signature))

    @staticmethod
    def _historical_signature(db,master,signature):
        row=db.execute('SELECT historical FROM transaction_observations WHERE master=? AND signature=?',(master,signature)).fetchone()
        return bool(row and row['historical'])

    def _emit(self, db, key, kind, tx, master, event, telegram):
        historical=bool(tx.get('historical')) or self._historical_signature(db,master,tx['signature'])
        fresh=(not historical and abs(int(time.time())-tx['ts'])<=180)
        telegram=telegram and not historical
        confidence=event.get('confidence','unknown')
        suppressed=kind in ('buy','sell') and confidence in ('weak','unknown')
        delivery='filtered' if telegram and suppressed else 'pending' if telegram else 'off'
        result = db.execute("""
        INSERT OR IGNORE INTO signals(event_key,kind,ts,master,wallet,destination,mint,signature,
          amount_sol,quantity,decimals,venue,telegram,live,confidence,evidence_count,evidence_json,
            transfer_count,recipient_count,distribution_mode,distribution_window_sec,funding_span_sec,detected_at,flow_role,chain_slot,chain_tx_index,chain_ordinal,linked_amount_sol,unlinked_amount_sol,linked_count,unknown_count,sender_count,net_amount_sol,amount_semantics,flow_window_start_ts,flow_window_end_ts,historical)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
        """,(key,kind,tx['ts'],master,event['wallet'],event.get('to'),event.get('mint'),tx['signature'],
              event.get('amount_sol'),qtext(event.get('quantity')),event.get('decimals'),
              event.get('venue') or 'Solana',delivery,int(fresh and kind!='sol'),confidence,
              event.get('evidence_count',0),json.dumps(event.get('evidence',[]),separators=(',',':')),
              event.get('transfer_count'),event.get('recipient_count'),event.get('distribution_mode'),
                event.get('distribution_window_sec'),event.get('funding_span_sec'),
                event.get('detected_at',int(time.time())),event.get('flow_role'),tx.get('slot'),tx.get('tx_index'),event.get('ordinal',tx.get('ordinal')),
                 event.get('linked_amount_sol'),event.get('unlinked_amount_sol'),event.get('linked_count'),event.get('unknown_count'),event.get('sender_count'),
                 event.get('net_amount_sol'),event.get('amount_semantics'),event.get('flow_window_start_ts'),event.get('flow_window_end_ts'),int(historical)))
        return bool(result.rowcount)

    DEFERRED_LIMIT=10000
    DEFERRED_REPLAY_BUDGET=128
    DEFERRED_TTL=7*86400

    def _defer(self, db, master, tx, event, category, max_depth, max_wallets, *, inbound_recorded=False):
        actor=event['wallet']
        if actor in self.excluded or actor==master or not db.execute('SELECT 1 FROM watches WHERE address=?',(master,)).fetchone():
            return
        db.execute("""INSERT INTO deferred_events(master,signature,ordinal,category,actor,slot,tx_index,stamp,payload,seen_at,max_depth,max_wallets,recipient,inbound_recorded)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(master,signature,ordinal,category) DO UPDATE SET
                tx_index=coalesce(deferred_events.tx_index,excluded.tx_index),
                stamp=CASE WHEN deferred_events.tx_index IS NULL AND excluded.tx_index IS NOT NULL THEN excluded.stamp ELSE deferred_events.stamp END,
                recipient=coalesce(deferred_events.recipient,excluded.recipient),
                inbound_recorded=max(deferred_events.inbound_recorded,excluded.inbound_recorded)""",
            (master,tx['signature'],event['ordinal'],category,actor,tx['slot'],tx.get('tx_index'),
             json.dumps(tx,separators=(',',':')),json.dumps(event,separators=(',',':')),int(time.time()),max_depth,max_wallets,
             event.get('to') if category=='transfer' else None,int(inbound_recorded)))

    def _prune_deferred(self, db, master):
        expired=db.execute("DELETE FROM deferred_events WHERE master=? AND seen_at<?",
                           (master,int(time.time())-self.DEFERRED_TTL)).rowcount
        excess=max(0,db.execute("SELECT COUNT(*) FROM deferred_events WHERE master=?",(master,)).fetchone()[0]-self.DEFERRED_LIMIT)
        dropped=db.execute("DELETE FROM deferred_events WHERE rowid IN (SELECT rowid FROM deferred_events WHERE master=? ORDER BY seen_at,rowid LIMIT ?)",
                           (master,excess)).rowcount if excess else 0
        if expired or dropped:
            db.execute("""INSERT INTO deferred_stats(master,expired,dropped) VALUES(?,?,?)
                ON CONFLICT(master) DO UPDATE SET expired=expired+excluded.expired,dropped=dropped+excluded.dropped""",
                (master,expired,dropped))

    def _replay_deferred(self, db, master, candidate_mints, graph_changed, max_depth=4, max_wallets=120, *, historical=False):
        count=0
        budget=self.DEFERRED_REPLAY_BUDGET
        while budget:
            # Unrelated actors never become graph members from their own trades or incoming transfers.
            pending=db.execute("""SELECT d.rowid AS pending_id,d.* FROM deferred_events d
                LEFT JOIN links sender ON sender.master=d.master AND sender.address=d.actor
                LEFT JOIN links receiver ON receiver.master=d.master AND receiver.address=d.recipient
                WHERE d.master=? AND (d.slot>=sender.slot OR
                    (d.category='transfer' AND d.inbound_recorded=0 AND d.slot>=receiver.slot))
                ORDER BY d.slot,coalesce(d.tx_index,2147483647),d.ordinal,d.rowid""",(master,)).fetchall()
            processed=0
            for row in pending:
                stamp=json.loads(row['stamp']);event=json.loads(row['payload'])
                actor_link=db.execute('SELECT signature FROM links WHERE master=? AND address=?',(master,row['actor'])).fetchone()
                if historical or (actor_link and self._historical_signature(db,master,actor_link['signature'])):
                    stamp['historical']=True
                point={**stamp,'ordinal':event['ordinal']}
                if self.known(db,master,row['actor'],point,inclusive=False) is None:
                    if (row['category']!='transfer' or row['inbound_recorded'] or
                        row['recipient'] is None or row['actor'] in self.excluded or row['recipient'] in self.excluded or
                        self.known(db,master,row['recipient'],point,inclusive=False) is None):
                        continue
                    # The receiver has a prior path. Preserve the observed ingress, while the sender remains unknown.
                    self._record_flow(db,master,stamp,event,False,True)
                    count+=self._emit(db,f"sol:{master}:{stamp['signature']}:{event['ordinal']}",
                                      'sol',stamp,master,{**event,'confidence':'unknown','flow_role':'inbound'},False)
                    db.execute("UPDATE deferred_events SET inbound_recorded=1 WHERE rowid=?",(row['pending_id'],))
                else:
                    db.execute("DELETE FROM deferred_events WHERE rowid=?",(row['pending_id'],))
                    transfers=[event] if row['category']=='transfer' else []
                    pump=[event] if row['category']=='pump' else []
                    count+=self._ingest_locked(db,master,stamp,transfers,pump,False,candidate_mints,graph_changed,
                                               min(max_depth,row['max_depth']),min(max_wallets,row['max_wallets']))
                processed+=1
                budget-=1
                if not budget:
                    break
            if not processed:
                break
        return count

    def _reconsider(self,db,master,candidate_mints,graph_changed):
        if graph_changed:
            # A repaired ancestor may make a descendant's older candidate eligible too.
            candidate_mints.update(r['mint'] for r in db.execute("SELECT DISTINCT c.mint FROM candidates c JOIN links l ON l.master=c.master AND l.address=c.wallet WHERE c.master=?",(master,)))

    def ingest(self, master, tx, transfers, pump, *, telegram=False, max_depth=4, max_wallets=120):
        if master in self.excluded: return 0
        with self.write() as db:
            db.execute("BEGIN IMMEDIATE")
            historical=bool(tx.get('historical'))
            db.execute('INSERT OR IGNORE INTO transaction_observations VALUES(?,?,?)',(master,tx['signature'],int(historical)))
            telegram=telegram and not historical
            self._prune_deferred(db,master)
            candidate_mints=set()
            graph_changed=set()
            count=self._ingest_locked(db,master,tx,transfers,pump,telegram,candidate_mints,graph_changed,max_depth,max_wallets)
            if graph_changed:
                count+=self._replay_deferred(db,master,candidate_mints,graph_changed,max_depth,max_wallets,historical=historical)
            self._reconsider(db,master,candidate_mints,graph_changed)
            count+=self._promote_mints(db,master,candidate_mints,telegram,
                                        historical=historical and (bool(transfers) or any(ev['kind']!='migration' for ev in pump)))
            self._prune_deferred(db,master)
            db.execute("DELETE FROM candidates WHERE seen_at < ? AND master=?", (int(time.time())-7*86400,master))
            return count

    def confirm_migration(self,master,tx,event,*,telegram=False):
        if master in self.excluded or event.get('kind')!='migration':
            return 0
        with self.write() as db:
            db.execute("BEGIN IMMEDIATE")
            if not db.execute("SELECT 1 FROM launches WHERE master=? AND mint=?",(master,event.get('mint'))).fetchone():
                return 0
            db.execute('INSERT OR IGNORE INTO transaction_observations VALUES(?,?,?)',
                       (master,tx['signature'],int(bool(tx.get('historical')))))
            candidate_mints=set()
            count=self._ingest_locked(db,master,tx,[],[event],False,candidate_mints,set(),4,120)
            # Migration is a prerequisite, not a trade alert. A pending trade keeps its own
            # observed historical/live provenance regardless of when its pool proof arrives.
            return count+self._promote_mints(db,master,candidate_mints,telegram)

    def _ingest_locked(self,db,master,tx,transfers,pump,telegram,candidate_mints,graph_changed,max_depth,max_wallets):
        slot=tx['slot']
        count=0
        for transfer in sorted(transfers,key=lambda row:row['ordinal']):
            sender,target=transfer['wallet'],transfer['to']
            point={**tx,'ordinal':transfer['ordinal']}
            lamports=self._lamports(transfer)
            if sender==target or not lamports:
                continue
            prior=db.execute("SELECT sender,recipient,lamports,slot FROM flow_evidence WHERE master=? AND signature=? AND ordinal=?",
                             (master,tx['signature'],transfer['ordinal'])).fetchone()
            if prior and tuple(prior)!=(sender,target,lamports,slot):
                continue
            transfer={**transfer,'amount_sol':lamports/1000000000}
            depth=self.known(db,master,sender,point,inclusive=False)
            receiver_depth=self.known(db,master,target,point,inclusive=False)
            if sender in self.excluded or target in self.excluded:
                # Record only the observed boundary, never extend the cluster through common services.
                if depth is not None or receiver_depth is not None:
                    exchange=sender in self.exchange_labels or target in self.exchange_labels
                    self._record_flow(db,master,tx,transfer,depth is not None,receiver_depth is not None,
                                      'exchange' if exchange else 'service')
                    if exchange and lamports>=10000:
                        evidence=self.confidence(db,master,target if depth is None else sender,point)
                        count+=self._emit(db,f"sol:{master}:{tx['signature']}:{transfer['ordinal']}",
                            'sol',tx,master,{**transfer,**evidence,'flow_role':'exchange_boundary'},False)
                continue
            if depth is None:
                is_inbound=receiver_depth is not None
                if is_inbound or self._prior_observed_recipient(db,master,sender,point) or self._prior_observed_recipient(db,master,target,point):
                    self._record_flow(db,master,tx,transfer,False,is_inbound)
                if lamports<10000:
                    continue
                self._defer(db,master,tx,transfer,"transfer",max_depth,max_wallets,inbound_recorded=is_inbound)
                # Incoming funds are chain evidence, not proof the sender belongs to the cluster.
                if is_inbound:
                    count+=self._emit(db,f"sol:{master}:{tx['signature']}:{transfer['ordinal']}",
                                     'sol',tx,master,{**transfer,'confidence':'unknown','flow_role':'inbound'},False)
                continue
            db.execute("DELETE FROM deferred_events WHERE master=? AND signature=? AND ordinal=? AND category='transfer'",(master,tx['signature'],transfer['ordinal']))
            if target != master and db.execute("SELECT 1 FROM watches WHERE address=?", (target,)).fetchone():
                self._record_flow(db,master,tx,transfer,True,receiver_depth is not None,'other_watch')
                continue
            if lamports<10000:
                self._record_flow(db,master,tx,transfer,True,receiver_depth is not None)
                continue
            wide_fanout=sender!=master and db.execute("""
                SELECT COUNT(DISTINCT recipient) FROM funding_evidence
                 WHERE master=? AND sender=? AND ts BETWEEN ? AND ?
            """,(master,sender,tx['ts']-600,tx['ts'])).fetchone()[0]>=20
            if target!=master:
                repaired=db.execute("UPDATE links SET tx_index=? WHERE master=? AND address=? AND parent=? AND signature=? AND ordinal=? AND tx_index IS NULL AND ? IS NOT NULL",
                           (tx.get('tx_index'),master,target,sender,tx['signature'],transfer['ordinal'],tx.get('tx_index'))).rowcount
                if repaired:
                    graph_changed.add(target)
                db.execute("""
                    INSERT INTO funding_evidence(master,sender,recipient,signature,slot,tx_index,ordinal,amount_sol,ts)
                    VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(master,signature,ordinal) DO UPDATE SET
                    tx_index=coalesce(funding_evidence.tx_index,excluded.tx_index)
                    WHERE funding_evidence.sender=excluded.sender AND funding_evidence.recipient=excluded.recipient
                      AND funding_evidence.slot=excluded.slot AND funding_evidence.amount_sol=excluded.amount_sol
                """,(master,sender,target,tx['signature'],slot,tx.get('tx_index'),transfer['ordinal'],
                      transfer['amount_sol'],tx['ts']))
                if depth<max_depth and not wide_fanout and self.known(db,master,target,point,inclusive=False) is None:
                    reparent=not self._allowed_path(db,master,target)
                    connected_count=sum(self._allowed_path(db,master,row['address']) for row in
                                        db.execute("SELECT address FROM links WHERE master=?",(master,))) if reparent else 0
                    linked=db.execute("""
                    INSERT INTO links(master,address,parent,depth,signature,slot,tx_index,ordinal)
                    SELECT ?,?,?,?,?,?,?,? WHERE ? < ?
                    ON CONFLICT(master,address) DO UPDATE SET parent=excluded.parent,depth=excluded.depth,
                        signature=excluded.signature,slot=excluded.slot,tx_index=excluded.tx_index,ordinal=excluded.ordinal
                    WHERE excluded.slot<links.slot OR (excluded.slot=links.slot AND
                     ((excluded.signature=links.signature AND excluded.ordinal<links.ordinal) OR
                      (excluded.tx_index IS NOT NULL AND links.tx_index IS NOT NULL AND excluded.tx_index<links.tx_index))) OR ?
                    """,(master,target,sender,depth+1,tx['signature'],slot,tx.get('tx_index'),
                          transfer['ordinal'],connected_count,max_wallets,int(reparent))).rowcount
                    if linked:
                        graph_changed.add(target)
            linked_target=self.known(db,master,target,point) is not None
            evidence=self.confidence(db,master,sender,point)
            queued=self._record_flow(db,master,tx,transfer,True,linked_target)
            if queued and evidence['confidence'] in ('master','corroborated'):
                db.execute("INSERT OR IGNORE INTO sequential_legs(master,sender,recipient,signature,ordinal,ts,slot,tx_index,amount_sol) VALUES(?,?,?,?,?,?,?,?,?)",
                           (master,sender,target,tx['signature'],transfer['ordinal'],tx['ts'],slot,tx.get('tx_index'),transfer['amount_sol']))
            role='return' if target==master else 'transfer' if linked_target else 'outbound_unlinked'
            updated=self._emit(db,f"sol:{master}:{tx['signature']}:{transfer['ordinal']}",
                               'sol',tx,master,{**transfer,**evidence,'flow_role':role},False)
            count+=updated
            if not updated:
                db.execute("""UPDATE signals SET confidence=?,evidence_count=?,evidence_json=?,flow_role=?
                    WHERE event_key=? AND flow_role='inbound'""",
                    (evidence['confidence'],evidence['evidence_count'],json.dumps(evidence['evidence'],separators=(',',':')),
                     role,f"sol:{master}:{tx['signature']}:{transfer['ordinal']}"))
            for row in db.execute("SELECT DISTINCT mint FROM candidates WHERE master=? AND wallet=?",(master,target)):
                candidate_mints.add(row['mint'])
        for event in pump:
            mint,kind=event['mint'],event['kind']
            if event['wallet'] in self.excluded or mint in self.excluded:
                continue
            point={**tx,'ordinal':event['ordinal']}
            if kind=='launch':
                if self.known(db,master,event['wallet'],point,inclusive=False) is None:
                    self._defer(db,master,tx,event,"pump",max_depth,max_wallets)
                    continue
                db.execute("DELETE FROM deferred_events WHERE master=? AND signature=? AND ordinal=? AND category='pump'",(master,tx['signature'],event['ordinal']))
                inserted=db.execute("""
                INSERT OR IGNORE INTO launches(master,mint,creator,signature,ts,slot,ordinal,tx_index,symbol)
                    VALUES(?,?,?,?,?,?,?,?,?)
                """,(master,mint,event['wallet'],tx['signature'],tx['ts'],slot,event['ordinal'],tx.get('tx_index'), event.get('symbol') if valid_symbol(event.get('symbol')) else None)).rowcount
                if inserted:
                    enriched={**event,**self.confidence(db,master,event['wallet'],point)}
                    count+=self._emit(db,f"launch:{master}:{mint}",'launch',tx,master,enriched,telegram)
            elif kind=='migration' and event.get('pool'):
                if event.get('pool_verified') is not True:
                    continue
                try:
                    if canonical_pool(mint,event.get('quote_mint'))!=event['pool']:
                        continue
                except (TypeError,ValueError):
                    continue
                db.execute("""
                    INSERT INTO migrations(master,mint,pool,signature,slot,tx_index,ordinal,verified,quote_mint)
                    VALUES(?,?,?,?,?,?,?,1,?)
                    ON CONFLICT(master,mint,pool) DO UPDATE SET signature=excluded.signature,slot=excluded.slot,
                        tx_index=coalesce(excluded.tx_index,migrations.tx_index),
                        ordinal=coalesce(excluded.ordinal,migrations.ordinal),verified=1,quote_mint=excluded.quote_mint
                    WHERE migrations.verified=0 OR migrations.signature=excluded.signature OR
                        excluded.slot<migrations.slot OR (excluded.slot=migrations.slot AND
                        excluded.tx_index IS NOT NULL AND migrations.tx_index IS NOT NULL AND excluded.tx_index<migrations.tx_index)
                """,(master,mint,event['pool'],tx['signature'],slot,tx.get('tx_index'),event['ordinal'],event['quote_mint']))
            elif kind in ('buy','sell'):
                if self.known(db,master,event['wallet'],point,inclusive=False) is None:
                    self._defer(db,master,tx,event,"pump",max_depth,max_wallets)
                    continue
                db.execute("DELETE FROM deferred_events WHERE master=? AND signature=? AND ordinal=? AND category='pump'",(master,tx['signature'],event['ordinal']))
                db.execute("""
                INSERT INTO candidates(master,mint,kind,wallet,signature,ts,slot,ordinal,
                    venue,pool,amount_sol,quantity,decimals,tx_index,seen_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                ON CONFLICT(master,signature,ordinal) DO UPDATE SET tx_index=coalesce(candidates.tx_index,excluded.tx_index)
                """,(master,mint,kind,event['wallet'],tx['signature'],tx['ts'],slot,event['ordinal'],
                      event['venue'],event.get('pool'),event.get('amount_sol'),qtext(event.get('quantity')),
                      event.get('decimals'),tx.get('tx_index'),int(time.time())))
            if kind=='launch' and valid_symbol(event.get('symbol')):
                # Only replay of the exact recognized creation instruction can fill a missing symbol.
                db.execute("UPDATE launches SET symbol=coalesce(symbol,?) WHERE master=? AND mint=? AND signature=? AND ordinal=?",
                           (event['symbol'],master,mint,tx['signature'],event['ordinal']))
            if kind=='launch' and tx.get('tx_index') is not None:
                db.execute("UPDATE launches SET tx_index=coalesce(tx_index,?) WHERE master=? AND mint=? AND signature=?",
                           (tx['tx_index'],master,mint,tx['signature']))
            candidate_mints.add(mint)
        return count

    def _promote_mints(self,db,master,candidate_mints,telegram,*,historical=False):
        count=0
        for mint in candidate_mints:
            launch=db.execute("SELECT * FROM launches WHERE master=? AND mint=?", (master,mint)).fetchone()
            if launch:
                migrations=db.execute("SELECT * FROM migrations WHERE master=? AND mint=? AND slot>=? AND verified=1 "
                                      "ORDER BY slot,coalesce(tx_index,2147483647),ordinal", (master,mint,launch['slot']))
                for row in migrations:
                    move=dict(row)
                    if self.before(dict(launch),move):
                        db.execute("UPDATE launches SET pool=?,pool_slot=?,pool_signature=?,pool_tx_index=?,pool_ordinal=?,pool_verified=1 "
                                   "WHERE master=? AND mint=?",
                                   (move['pool'],move['slot'],move['signature'],move['tx_index'],move['ordinal'],master,mint))
                        break
            count+=self._promote(db,master,mint,telegram,historical=historical)
        return count

    def _promote(self, db, master, mint, telegram, *, historical=False):
        raw=db.execute("SELECT * FROM launches WHERE master=? AND mint=?", (master,mint)).fetchone()
        if not raw:
            return 0
        launch=dict(raw)
        count=0
        for kind in ('buy','sell'):
            key=f"{kind}:{master}:{mint}"
            previous=db.execute("SELECT * FROM signals WHERE event_key=?",(key,)).fetchone()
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
                    if not launch['pool_verified'] or not launch['pool'] or trade['pool']!=launch['pool']:
                        continue
                    move={'slot':launch['pool_slot'],'signature':launch['pool_signature'],
                          'tx_index':launch['pool_tx_index'],'ordinal':launch['pool_ordinal']}
                    if not self.before(move,trade):
                        continue
                elif trade['venue']!='pump.fun':
                    continue
                evidence=self.confidence(db,master,trade['wallet'],trade)
                trade_historical=historical or self._historical_signature(db,master,trade['signature'])
                trade['historical']=trade_historical
                fresh=not trade_historical and abs(int(time.time())-trade['ts'])<=180
                if previous:
                    prior=dict(slot=previous['chain_slot'],tx_index=previous['chain_tx_index'],ordinal=previous['chain_ordinal'],
                               signature=previous['signature'])
                    if prior['slot'] is None or prior['ordinal'] is None:
                        old=db.execute("SELECT * FROM candidates WHERE master=? AND mint=? AND kind=? AND signature=? AND wallet=? ORDER BY ordinal LIMIT 1",
                                       (master,mint,kind,previous['signature'],previous['wallet'])).fetchone()
                        prior=dict(old) if old else None
                    if prior and self.before(trade,prior):
                        db.execute("""UPDATE signals SET ts=?,wallet=?,signature=?,amount_sol=?,quantity=?,decimals=?,
                                      venue=?,confidence=?,evidence_count=?,evidence_json=?,detected_at=?,live=?,historical=?,telegram=CASE WHEN ?=1 AND telegram='pending' THEN 'off' ELSE telegram END,chain_slot=?,chain_tx_index=?,chain_ordinal=?,corrected_at=?
                                      WHERE event_key=?""",
                                   (trade['ts'],trade['wallet'],trade['signature'],trade.get('amount_sol'),
                                    qtext(trade.get('quantity')),trade.get('decimals'),trade['venue'],
                                    evidence['confidence'],evidence.get('evidence_count',0),
                                    json.dumps(evidence.get('evidence',[]),separators=(',',':')),int(time.time()),int(fresh),int(trade_historical),int(trade_historical),
                                    trade['slot'],trade.get('tx_index'),trade['ordinal'],int(time.time()),key))
                else:
                    count+=self._emit(db,key,kind,trade,master,{**trade,**evidence},telegram and fresh)
                break
        return count

    def flush_distributions(self, *, telegram=False, now=None):
        # An anchored 15-second window can cross clock boundaries.
        now=int(time.time()) if now is None else int(now)
        count=0
        with self.write() as db:
            db.execute("BEGIN IMMEDIATE")
            for row in db.execute("SELECT DISTINCT d.master FROM deferred_events d JOIN watches w ON w.address=d.master WHERE w.active=1").fetchall():
                master=row['master']
                if master in self.excluded:
                    continue
                self._prune_deferred(db,master)
                candidate_mints=set(); graph_changed=set()
                count+=self._replay_deferred(db,master,candidate_mints,graph_changed)
                self._reconsider(db,master,candidate_mints,graph_changed)
                count+=self._promote_mints(db,master,candidate_mints,False)
                self._prune_deferred(db,master)
            count+=self._extend_distributions(db,now)
            senders=db.execute("SELECT DISTINCT master,sender FROM flow_evidence WHERE distribution_status=1 AND ts<=?",(now,)).fetchall()
            for row in senders:
                master,sender=row['master'],row['sender']
                for _ in range(50):
                    first=db.execute("SELECT MIN(ts) FROM flow_evidence WHERE master=? AND sender=? AND distribution_status=1",(master,sender)).fetchone()[0]
                    if first is None or first>now:
                        break
                    observed=[self._flow_leg(row) for row in db.execute("""SELECT f.* FROM flow_evidence f
                        WHERE f.master=? AND f.sender=? AND f.distribution_status IN (1,2) AND f.ts BETWEEN ? AND ?
                          AND NOT EXISTS(SELECT 1 FROM flow_signal_members m WHERE m.master=f.master AND m.signature=f.signature
                            AND m.ordinal=f.ordinal AND m.kind='distribution')
                        ORDER BY f.ts,f.slot,coalesce(f.tx_index,2147483647),f.ordinal,f.signature
                    """,(master,sender,first-15,min(now,first+15)))]
                    observed=[leg for leg in observed if self._eligible_flow(db,master,leg,'distribution')]
                    legs=[]; meaningful=set()
                    # Late observations can complete an earlier, previously insufficient window.
                    for anchor in sorted({leg['ts'] for leg in observed if leg['ts']<=first}):
                        candidates=[leg for leg in observed if anchor<=leg['ts']<=anchor+15]
                        recipients={leg['recipient'] for leg in candidates if leg['lamports']>=5000000}
                        if len(recipients)>=3:
                            legs,meaningful=candidates,recipients
                            break
                    if len(meaningful)>=3:
                        first_leg,last_leg=legs[0],legs[-1]
                        totals=self._flow_totals(db,master,legs,'distribution')
                        confidence=self.confidence(db,master,sender,first_leg)['confidence']
                        event=dict(wallet=sender,**totals,confidence=confidence,evidence_count=len(legs),evidence=legs[:5],
                                   transfer_count=len(legs),distribution_mode='burst',distribution_window_sec=15,amount_semantics='direct_outflow_gross',
                                   flow_window_start_ts=first_leg['ts'],flow_window_end_ts=last_leg['ts'],
                                   funding_span_sec=last_leg['ts']-first_leg['ts'],detected_at=now)
                        stamp={**last_leg,'signature':first_leg['signature']}
                        # The signal is anchored to the first evidence signature, with the last observed block time.
                        stamp.update(slot=first_leg['slot'],tx_index=first_leg['tx_index'],ordinal=first_leg['ordinal'],
                                     historical=any(leg.get('historical') for leg in legs))
                        key=f"distribution:{master}:{first_leg['signature']}:{first_leg['ordinal']}"
                        count+=self._emit(db,key,'distribution',stamp,master,event,telegram and abs(now-stamp['ts'])<=180)
                        self._save_members(db,master,'distribution',key,legs)
                        db.execute("INSERT OR IGNORE INTO distribution_episodes VALUES(?,?,?,?)",(master,sender,first_leg['ts'],key))
                        db.executemany("UPDATE flow_evidence SET distribution_status=2 WHERE master=? AND signature=? AND ordinal=?",
                                       [(master,leg['signature'],leg['ordinal']) for leg in legs])
                        db.executemany("UPDATE sequential_legs SET covered=1 WHERE master=? AND signature=? AND ordinal=?",
                                       [(master,leg['signature'],leg['ordinal']) for leg in legs])
                        continue
                    elif first+15>now:
                        break
                    db.execute("UPDATE flow_evidence SET distribution_status=2 WHERE master=? AND sender=? AND distribution_status=1 AND ts BETWEEN ? AND ?",
                               (master,sender,first,min(now,first+15)))
            count+=self._flush_sequential(db,now,telegram)
            count+=self._flush_accumulations(db,now,telegram)
        return count

    def _extend_distributions(self, db, now):
        # Emit once at the confirmed recipient threshold, then incorporate additional direct legs in the same window.
        episodes=db.execute("""SELECT DISTINCT ep.*,s.flow_window_end_ts FROM distribution_episodes ep JOIN signals s
                ON s.event_key=ep.event_key JOIN flow_evidence f ON f.master=ep.master AND f.sender=ep.sender
            WHERE f.distribution_status=1 AND f.ts<=? AND f.ts BETWEEN s.flow_window_end_ts-15 AND ep.first_ts+15
            ORDER BY ep.first_ts""",(now,)).fetchall()
        for ep in episodes:
            master,sender=ep['master'],ep['sender']
            rows=[self._flow_leg(row) for row in db.execute("""SELECT * FROM flow_evidence
                WHERE master=? AND sender=? AND distribution_status=1 AND ts BETWEEN ? AND ?
                ORDER BY ts,slot,coalesce(tx_index,2147483647),ordinal,signature""",
                (master,sender,ep['flow_window_end_ts']-15,min(now,ep['first_ts']+15)))]
            legs=[leg for leg in rows if self._eligible_flow(db,master,leg,'distribution')]
            if legs:
                anchor=min(ep['first_ts'],legs[0]['ts'])
                legs=[leg for leg in legs if anchor<=leg['ts']<=anchor+15]
                self._save_members(db,master,'distribution',ep['event_key'],legs)
                self._refresh_flow_signal(db,master,'distribution',ep['event_key'],now)
                db.execute("UPDATE distribution_episodes SET first_ts=? WHERE master=? AND sender=? AND event_key=?",(anchor,master,sender,ep['event_key']))
                db.executemany("UPDATE sequential_legs SET covered=1 WHERE master=? AND signature=? AND ordinal=?",
                               [(master,leg['signature'],leg['ordinal']) for leg in legs])
                db.executemany("UPDATE flow_evidence SET distribution_status=2 WHERE master=? AND signature=? AND ordinal=?",
                               [(master,leg['signature'],leg['ordinal']) for leg in legs])
        return 0
    def _flush_sequential(self, db, now, telegram):
        # A burst takes precedence; each direct edge can belong to at most one distribution signal.
        pending=db.execute("""
            SELECT l.*,f.lamports,f.boundary,f.historical FROM sequential_legs l JOIN flow_evidence f
              ON f.master=l.master AND f.signature=l.signature AND f.ordinal=l.ordinal
            WHERE l.processed=0 AND l.ts<=? AND f.distribution_status=2
            ORDER BY l.slot,coalesce(l.tx_index,2147483647),l.ordinal,l.signature LIMIT 500
        """,(now-15,)).fetchall()
        count=0
        for raw in pending:
            leg=dict(raw); master,sender,stamp=leg['master'],leg['sender'],leg['ts']
            db.execute("UPDATE sequential_legs SET processed=1 WHERE master=? AND signature=? AND ordinal=?",
                       (master,leg['signature'],leg['ordinal']))
            if leg['covered'] or not self._eligible_flow(db,master,leg,'distribution'):
                continue
            if self.confidence(db,master,sender,leg)['confidence'] not in ('master','corroborated'):
                continue
            prev=db.execute("SELECT last_alert_ts,event_key FROM sequential_alerts WHERE master=? AND sender=?",(master,sender)).fetchone()
            if prev and stamp<=prev['last_alert_ts']+300:
                if prev['event_key'] and stamp>=prev['last_alert_ts']:
                    old=self._members(db,prev['event_key'])
                    if old and self.before(old[-1],leg):
                        self._save_members(db,master,'distribution',prev['event_key'],[leg])
                        self._refresh_flow_signal(db,master,'distribution',prev['event_key'],now)
                        db.execute("UPDATE sequential_legs SET covered=1 WHERE master=? AND signature=? AND ordinal=?",
                                   (master,leg['signature'],leg['ordinal']))
                continue
            rows=db.execute("""SELECT l.*,f.lamports,f.boundary,f.historical FROM sequential_legs l JOIN flow_evidence f
                ON f.master=l.master AND f.signature=l.signature AND f.ordinal=l.ordinal
                WHERE l.master=? AND l.sender=? AND l.processed=1 AND l.covered=0 AND l.ts BETWEEN ? AND ?
                ORDER BY l.slot,coalesce(l.tx_index,2147483647),l.ordinal,l.signature
            """,(master,sender,stamp-300,stamp))
            legs=[dict(row) for row in rows if self.before(dict(row),leg,inclusive=True) and self._eligible_flow(db,master,dict(row),'distribution')]
            recipients={row['recipient'] for row in legs if row['lamports']>=5000000}
            if len(recipients)<3 or not legs:
                continue
            first=legs[0]
            span=stamp-first['ts']
            if span<=15:
                continue
            totals=self._flow_totals(db,master,legs,'distribution')
            event={**self.confidence(db,master,sender,leg),**totals,
                   'wallet':sender,'distribution_mode':'sequential','distribution_window_sec':300,'funding_span_sec':span,
                   'amount_semantics':'direct_outflow_gross','flow_window_start_ts':first['ts'],'flow_window_end_ts':stamp,
                   'detected_at':now,'transfer_count':len(legs),'evidence_count':len(legs),'evidence':legs[:5]}
            key=f"sequential:{master}:{sender}:{leg['signature']}:{leg['ordinal']}"
            emitted=self._emit(db,key,'distribution',{**leg,'historical':any(item.get('historical') for item in legs)},master,event,telegram and abs(now-stamp)<=180)
            if emitted:
                count+=1
                self._save_members(db,master,'distribution',key,legs)
                db.execute("""INSERT INTO sequential_alerts(master,sender,last_alert_ts,event_key) VALUES(?,?,?,?)
                    ON CONFLICT(master,sender) DO UPDATE SET last_alert_ts=excluded.last_alert_ts,event_key=excluded.event_key""",
                           (master,sender,stamp,key))
                db.executemany("UPDATE sequential_legs SET covered=1 WHERE master=? AND signature=? AND ordinal=?",
                               [(master,item['signature'],item['ordinal']) for item in legs])
        oldest=db.execute("SELECT MIN(ts) FROM sequential_legs WHERE processed=0").fetchone()[0]
        cutoff=min(now-1800,oldest-300) if oldest is not None else now-1800
        db.execute("DELETE FROM sequential_legs WHERE processed=1 AND ts<?",(cutoff,))
        return count

    def _flush_accumulations(self, db, now, telegram):
        # Group only direct credits to a single receiver; relay hops and service boundaries cannot inflate this amount.
        maturity=now-15
        receivers=db.execute("""SELECT master,recipient FROM flow_evidence WHERE accumulation_status=1 AND ts<=?
            GROUP BY master,recipient HAVING count(DISTINCT CASE WHEN lamports>=5000000 THEN sender END)>=3
            UNION SELECT f.master,f.recipient FROM flow_evidence f JOIN accumulation_episodes ep
                ON ep.master=f.master AND ep.recipient=f.recipient
                WHERE f.accumulation_status=1 AND f.ts BETWEEN ep.first_ts AND ep.first_ts+300 AND f.ts<=?""",
            (maturity,maturity)).fetchall()
        count=0
        for item in receivers:
            master,recipient=item['master'],item['recipient']
            def pending(first,last):
                return [self._flow_leg(row) for row in db.execute("""SELECT * FROM flow_evidence
                    WHERE master=? AND recipient=? AND accumulation_status=1 AND ts BETWEEN ? AND ?
                    ORDER BY ts,slot,coalesce(tx_index,2147483647),ordinal,signature""",(master,recipient,first,last))]
            def done(legs):
                db.executemany("UPDATE flow_evidence SET accumulation_status=2 WHERE master=? AND signature=? AND ordinal=?",
                               [(master,leg['signature'],leg['ordinal']) for leg in legs])
            episode=db.execute("SELECT * FROM accumulation_episodes WHERE master=? AND recipient=?",(master,recipient)).fetchone()
            if episode:
                observed=pending(episode['first_ts'],min(maturity,episode['first_ts']+300))
                legs=[leg for leg in observed if self._eligible_flow(db,master,leg,'accumulation')]
                if legs:
                    self._save_members(db,master,'accumulation',episode['event_key'],legs)
                    self._refresh_flow_signal(db,master,'accumulation',episode['event_key'],now)
                done(observed)
            for _ in range(50):
                first=db.execute("SELECT MIN(ts) FROM flow_evidence WHERE master=? AND recipient=? AND accumulation_status=1 AND ts<=?",
                                 (master,recipient,maturity)).fetchone()[0]
                if first is None:
                    break
                observed=pending(first,min(maturity,first+300))
                legs=[leg for leg in observed if self._eligible_flow(db,master,leg,'accumulation')]
                senders={leg['sender'] for leg in legs if leg['lamports']>=5000000}
                if len(senders)<3:
                    if first+300>=maturity:
                        break
                    done([leg for leg in observed if leg['ts']==first])
                    continue
                first_leg,last_leg=legs[0],legs[-1]
                totals=self._flow_totals(db,master,legs,'accumulation')
                confidence=self.confidence(db,master,recipient,last_leg)['confidence']
                event=dict(wallet=recipient,to=recipient,**totals,confidence=confidence,evidence_count=len(legs),evidence=legs[:5],
                           transfer_count=len(legs),recipient_count=1,flow_role='accumulation',distribution_mode='direct_ingress',
                           amount_semantics='direct_ingress_gross',flow_window_start_ts=first_leg['ts'],flow_window_end_ts=last_leg['ts'],
                           net_amount_sol=self._net_ingress(db,master,recipient,first_leg['ts'],last_leg['ts']),
                           distribution_window_sec=300,funding_span_sec=last_leg['ts']-first_leg['ts'],detected_at=now)
                key=f"accumulation:{master}:{recipient}:{first_leg['signature']}:{first_leg['ordinal']}"
                count+=self._emit(db,key,'accumulation',{**last_leg,'historical':any(leg.get('historical') for leg in legs)},master,event,telegram and abs(now-last_leg['ts'])<=180)
                self._save_members(db,master,'accumulation',key,legs)
                db.execute("""INSERT INTO accumulation_episodes VALUES(?,?,?,?) ON CONFLICT(master,recipient)
                    DO UPDATE SET first_ts=excluded.first_ts,event_key=excluded.event_key""",(master,recipient,first,key))
                done(observed)
        # Old sparse incoming legs remain in the evidence graph; only their aggregation work expires.
        db.execute("UPDATE flow_evidence SET accumulation_status=2 WHERE accumulation_status=1 AND ts<?",(maturity-300,))
        return count
    def _decode_event(self,event):
        event['evidence']=json.loads(event.pop('evidence_json'))
        event['wallet_exchange']=self.exchange_labels.get(event['wallet'])
        event['destination_exchange']=self.exchange_labels.get(event.get('to'))
        return event

    def investigation(self,address):
        if not valid_address(address):
            raise ValueError('Enter a valid Solana public address.')
        answer={'address':address,'matches':[],'exchange':self.exchange_labels.get(address),
                'service':self.service_labels.get(address),'excluded':address in self.excluded,
                'local_only':True,'truncated':False,'observed_edges':[],'observed_edges_truncated':False}
        if address in self.excluded:
            return answer
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            candidates=db.execute("""
                SELECT address,label FROM watches w WHERE w.address=? OR EXISTS
                (SELECT 1 FROM links WHERE master=w.address AND address=?)
                ORDER BY CASE WHEN w.address=? THEN 0 ELSE 1 END,w.address LIMIT 31
            """,(address,address,address)).fetchall()
            observed=db.execute("""SELECT f.*,w.label AS cluster FROM flow_evidence f JOIN watches w ON w.address=f.master
                WHERE f.sender=? OR f.recipient=? ORDER BY f.slot DESC,coalesce(f.tx_index,-1) DESC,f.ordinal DESC LIMIT 101""",
                (address,address)).fetchall()
            answer['observed_edges_truncated']=len(observed)>100
            answer['observed_edges']=[self._flow_leg(row) for row in observed[:100]]
            answer['truncated']=len(candidates)>30
            for watch in candidates[:30]:
                master=watch['address']
                depth=self._path_depth(db,master,address)
                if depth is None:
                    continue
                path=[]
                cursor=address
                while cursor!=master:
                    link=db.execute("SELECT * FROM links WHERE master=? AND address=?",
                                    (master,cursor)).fetchone()
                    evidence=db.execute("""
                        SELECT sender,recipient,signature,slot,tx_index,ordinal,amount_sol,ts
                        FROM funding_evidence
                        WHERE master=? AND sender=? AND recipient=? AND signature=? AND slot=?
                          AND ordinal=? AND (tx_index IS ? OR tx_index=?)
                    """,(master,link['parent'],cursor,link['signature'],link['slot'],link['ordinal'],
                         link['tx_index'],link['tx_index'])).fetchone()
                    item={'sender':link['parent'],'recipient':cursor,'signature':link['signature'],
                          'slot':link['slot'],'tx_index':link['tx_index'],'ordinal':link['ordinal'],
                          'amount_sol':None,'ts':None,'evidence_missing':evidence is None,
                          'confidence':'unknown','evidence':[]}
                    if evidence is not None:
                        item.update(amount_sol=evidence['amount_sol'],ts=evidence['ts'],
                                    evidence=[dict(evidence)],
                                    confidence=self.confidence(db,master,cursor)['confidence'])
                    path.append(item)
                    cursor=link['parent']
                path.reverse()
                truncated=len(path)>16
                missing=any(item['evidence_missing'] for item in path)
                confidence=self.confidence(db,master,address)
                if missing:
                    confidence['confidence']='unknown'
                answer['matches'].append({'master':master,'cluster':watch['label'],'depth':depth,
                    **confidence,'path':path[:16],'truncated':truncated,'evidence_missing':missing})
        return answer

    def launch_profile(self, master, mint):
        if not valid_address(master) or not valid_address(mint):
            raise ValueError('Enter valid Solana addresses.')
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            row=db.execute("SELECT l.* FROM launches l JOIN watches w ON w.address=l.master "
                           "WHERE l.master=? AND l.mint=? AND "+_VISIBLE_TOKEN,(master,mint)).fetchone()
            if row is None:
                raise InvestigationNotFound('Launch not found in this watch.')
            launch=dict(row)
            if self.known(db,master,launch['creator'],launch,inclusive=False) is None:
                raise InvestigationNotFound('Launch funding path is no longer established.')
            creator_path=self._launch_path(db,master,launch['creator'],launch)
            buyers,trades_truncated,unordered,missing_paths=self._launch_buyers(db,master,launch)
            participants={launch['creator'],*(buyer['wallet'] for buyer in buyers)}
            sources,funding_truncated=self._launch_sources(db,master,launch,participants)
            prior_rows=db.execute("SELECT l.mint,l.symbol,l.signature,l.ts,l.slot,l.tx_index,l.ordinal "
                                  "FROM launches l WHERE l.master=? AND l.creator=? AND l.mint<>? "
                                  "AND l.slot<=? AND "+_VISIBLE_TOKEN+
                                  " ORDER BY l.slot DESC,coalesce(l.tx_index,-1) DESC,l.ordinal DESC LIMIT 101",
                                  (master,launch['creator'],mint,launch['slot'])).fetchall()
            previous=[dict(row) for row in prior_rows if self.before(dict(row),launch)]
            related,related_truncated=self._launch_related(db,master,launch,creator_path)
            return dict(master=master,mint=mint,creator=launch['creator'],signature=launch['signature'],
                        creator_path=creator_path,related_branch_launches=related,related_truncated=related_truncated,
                        ts=launch['ts'],purchase_window_sec=300,funding_window_sec=3600,
                        scope='observed_watch_only',network_coverage_complete=False,
                        buyers=buyers,shared_sources=sources,previous_creator_launches=previous[:50],
                        trades_truncated=trades_truncated,funding_truncated=funding_truncated,
                        previous_truncated=len(prior_rows)>100 or len(previous)>50,
                        unordered_trades=unordered,unverified_buyer_paths=missing_paths)

    def _launch_path(self, db, master, wallet, point):
        if self.known(db,master,wallet,point,inclusive=False) is None:
            return None
        edges=[]
        while wallet!=master:
            link=db.execute("SELECT parent,signature,slot,tx_index,ordinal FROM links WHERE master=? AND address=?",
                            (master,wallet)).fetchone()
            proof=db.execute("SELECT sender,recipient,signature,slot,tx_index,ordinal,ts,amount_sol "
                             "FROM funding_evidence WHERE master=? AND sender=? AND recipient=? "
                             "AND signature=? AND ordinal=? AND slot=? AND tx_index IS ?",
                             (master,link['parent'],wallet,link['signature'],link['ordinal'],link['slot'],link['tx_index'])).fetchone()
            if proof is None:
                return None
            edges.append(dict(proof))
            wallet=link['parent']
        return list(reversed(edges))

    def _launch_related(self, db, master, launch, creator_path):
        if not creator_path:
            return [],False
        upstream={edge['sender'] for edge in creator_path}
        branch=upstream-{master}
        rows=db.execute("SELECT l.* FROM launches l WHERE l.master=? AND l.creator<>? AND l.slot<=? AND "+
                        _VISIBLE_TOKEN+" ORDER BY l.slot DESC,coalesce(l.tx_index,-1) DESC,l.ordinal DESC LIMIT 201",
                        (master,launch['creator'],launch['slot'])).fetchall()
        related=[]
        for row in rows[:200]:
            prior=dict(row)
            if not self.before(prior,launch):
                continue
            path=self._launch_path(db,master,prior['creator'],prior)
            if path is None:
                continue
            shared=sorted(branch.intersection(edge['sender'] for edge in path))
            previous_creator_on_path=prior['creator'] in upstream
            if shared or previous_creator_on_path:
                record={key:prior[key] for key in ('mint','creator','signature','symbol','ts')}
                related.append({**record,'shared_intermediaries':shared,'funding_path':path,
                                'previous_creator_on_path':previous_creator_on_path})
        return related[:20],len(rows)>200 or len(related)>20

    def _launch_buyers(self, db, master, launch):
        rows=db.execute("""SELECT * FROM candidates WHERE master=? AND mint=? AND kind='buy'
                         AND slot>=? AND ts>=? AND ts<=?
                         ORDER BY slot,coalesce(tx_index,2147483647),ordinal,signature LIMIT 1001""",
                        (master,launch['mint'],launch['slot'],launch['ts'],launch['ts']+300)).fetchall()
        buyers={}
        unordered=0
        missing_paths=0
        for raw in rows[:1000]:
            trade=dict(raw)
            wallet=trade['wallet']
            if wallet==launch['creator'] or wallet in buyers or wallet in self.excluded:
                continue
            if not self.before(launch,trade):
                if launch['slot']==trade['slot'] and launch['signature']!=trade['signature'] and (
                        launch['tx_index'] is None or trade['tx_index'] is None):
                    unordered+=1
                continue
            if self.known(db,master,wallet,trade,inclusive=False) is None:
                continue
            if trade['venue']=='PumpSwap':
                move=dict(slot=launch['pool_slot'],signature=launch['pool_signature'],
                          tx_index=launch['pool_tx_index'],ordinal=launch['pool_ordinal'])
                if not launch['pool_verified'] or not launch['pool'] or trade['pool']!=launch['pool'] or not self.before(move,trade):
                    continue
            elif trade['venue']!='pump.fun':
                continue
            path=self._launch_path(db,master,wallet,trade)
            if path is None:
                missing_paths+=1
                continue
            buyers[wallet]={**{key:trade[key] for key in ('wallet','signature','ts','slot','tx_index','ordinal','venue')},
                            'funding_path':path}
        return list(buyers.values()),len(rows)>1000,unordered,missing_paths

    def _launch_sources(self, db, master, launch, participants):
        # Count direct, observed pre-launch transfers, never infer ownership from a shared payer.
        recipients=sorted(participants)
        placeholders=','.join('?' for _ in recipients)
        rows=db.execute(f"""SELECT sender,recipient,signature,slot,tx_index,ordinal,ts,lamports,boundary
                            FROM flow_evidence WHERE master=? AND recipient IN ({placeholders})
                            AND ts BETWEEN ? AND ? AND slot<=? AND boundary IS NULL
                            ORDER BY slot DESC,coalesce(tx_index,-1) DESC,ordinal DESC LIMIT 5001""",
                        (master,*recipients,launch['ts']-3600,launch['ts'],launch['slot'])).fetchall()
        payers={}
        for raw in rows[:5000]:
            payment=dict(raw)
            sender,recipient=payment['sender'],payment['recipient']
            if sender==recipient or sender in self.excluded or recipient in self.excluded or not self.before(payment,launch):
                continue
            group=payers.setdefault(sender,{'sender':sender,'recipients':{},'lamports':0,'transfer_count':0})
            group['lamports']+=payment['lamports']
            group['transfer_count']+=1
            if recipient not in group['recipients']:
                group['recipients'][recipient]={**payment,'lamports':str(payment['lamports'])}
        shared=[]
        for group in payers.values():
            if len(group['recipients'])<2:
                continue
            evidence=list(group['recipients'].values())
            shared.append(dict(sender=group['sender'],recipient_count=len(evidence),
                               includes_creator=launch['creator'] in group['recipients'],
                               observed_lamports=str(group['lamports']),transfer_count=group['transfer_count'],
                               evidence=evidence[:8],evidence_truncated=len(evidence)>8))
        shared.sort(key=lambda group:(not group['includes_creator'],-group['recipient_count'],group['sender']))
        return shared[:20],len(rows)>5000 or len(shared)>20

    def cluster_history(self,master,kind='all',before=None,limit=100):
        if not valid_address(master):
            raise ValueError('Enter a valid saved master address.')
        if kind not in ('all','sol','distribution','accumulation','launch','buy','sell') or type(limit) is not int or not 1<=limit<=100:
            raise ValueError('Invalid event type or page size.')
        scope=hashlib.sha256(f'{master}:{kind}'.encode()).hexdigest()[:16]
        cursor=None
        if before is not None and before!='':
            if not isinstance(before,str) or not re.fullmatch(r'v1:[a-f0-9]{16}:(?:-?[0-9]{1,19}:){6}-?[0-9]{1,19}',before):
                raise ValueError('Invalid history cursor.')
            parts=before.split(':')
            if parts[1]!=scope:
                raise ValueError('Invalid history cursor for this wallet or filter.')
            cursor=tuple(map(int,parts[2:]))
            if any(not -1<=n<=2**63-1 for n in cursor) or min(cursor[:3])<0 or cursor[-1]<1:
                raise ValueError('Invalid history cursor.')
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            if not db.execute("SELECT 1 FROM watches WHERE address=?",(master,)).fetchone():
                raise InvestigationNotFound('Wallet not on the watchlist.')
            revision=db.execute("SELECT revision FROM history_revision WHERE singleton=1").fetchone()[0]
            max_id=db.execute("SELECT coalesce(max(id),0) FROM signals WHERE master=?",(master,)).fetchone()[0]
            ceiling=max_id
            conditions=["s.master=?",_VISIBLE_SIGNAL]
            args=[master]
            if kind!='all':
                conditions.append("s.kind=?")
                args.append(kind)
            if cursor:
                previous_revision,ceiling,*boundary=cursor
                if previous_revision!=revision:
                    raise HistoryChanged('History changed; refresh from the first page.')
                if ceiling>max_id or cursor[-1]>ceiling:
                    raise ValueError('Invalid history cursor.')
                conditions.append("("+_HISTORY_ORDER+") < (?,?,?,?,?)")
                args.extend(boundary)
            conditions.append("s.id<=?")
            args.extend((ceiling,limit+1))
            # Exact transaction positions are sorted when present; legacy rows retain a stable id tie-breaker.
            query=_EVENT_COLUMNS+" WHERE "+" AND ".join(conditions)+""" ORDER BY
                s.ts DESC,coalesce(s.chain_slot,-1) DESC,coalesce(s.chain_tx_index,-1) DESC,
                coalesce(s.chain_ordinal,-1) DESC,s.id DESC LIMIT ?"""
            events=[self._decode_event(dict(row)) for row in db.execute(query,args)]
        has_more=len(events)>limit
        events=events[:limit]
        next_before=None
        if has_more:
            last=events[-1]
            point=[revision,ceiling,last['ts'],
                   last['chain_slot'] if last['chain_slot'] is not None else -1,
                   last['chain_tx_index'] if last['chain_tx_index'] is not None else -1,
                   last['chain_ordinal'] if last['chain_ordinal'] is not None else -1,last['id']]
            next_before='v1:'+scope+':'+':'.join(map(str,point))
        return {'master':master,'events':events,'next_before':next_before,
                'order':'block_time_desc_known_chain_position_desc_id_desc'}

    @staticmethod
    def _collection_text(text,max_length,*,required=False,multiline=False):
        if (not isinstance(text,str) or len(text)>max_length or
                any((ord(char)<32 and not (multiline and ord(char) in (9,10))) or ord(char)==127 or 0xD800<=ord(char)<=0xDFFF for char in text)):
            raise ValueError(f'Text must be at most {max_length} characters.')
        text=text.strip()
        if required and not text:
            raise ValueError('Enter a collection name.')
        return text

    def _collections(self,db):
        collections=[{**dict(row),'entries':[]} for row in db.execute(
            "SELECT id,name,notes FROM investigation_collections ORDER BY created_at,id")]
        by_id={row['id']:row for row in collections}
        for entry in db.execute("""SELECT collection_id,address,label,note FROM investigation_entries
                                 ORDER BY created_at,address"""):
            if entry['collection_id'] in by_id:
                by_id[entry['collection_id']]['entries'].append(
                    {key:entry[key] for key in ('address','label','note')})
        return {'collections':collections}

    def collections(self):
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            return self._collections(db)

    def collection_action(self,action,payload):
        if action not in ('create','rename','delete','add','remove'):
            raise InvestigationNotFound('Unknown collection action.')
        with self.write() as db:
            db.execute("BEGIN IMMEDIATE")
            if action=='create':
                name=self._collection_text(payload.get('name'),48,required=True)
                notes=self._collection_text(payload.get('notes',''),512,multiline=True)
                if db.execute("SELECT count(*) FROM investigation_collections").fetchone()[0]>=20:
                    raise ValueError('Collection limit: 20.')
                db.execute("INSERT INTO investigation_collections VALUES(?,?,?,?)",
                           (secrets.token_hex(16),name,notes,int(time.time())))
            else:
                collection_id=payload.get('id')
                if not isinstance(collection_id,str) or not re.fullmatch(r'[a-f0-9]{32}',collection_id):
                    raise ValueError('Invalid collection id.')
                collection=db.execute("SELECT * FROM investigation_collections WHERE id=?",(collection_id,)).fetchone()
                if not collection:
                    raise InvestigationNotFound('Collection not found.')
                if action=='delete':
                    db.execute("DELETE FROM investigation_entries WHERE collection_id=?",(collection_id,))
                    db.execute("DELETE FROM investigation_collections WHERE id=?",(collection_id,))
                elif action=='rename':
                    name=self._collection_text(payload.get('name'),48,required=True)
                    notes=self._collection_text(payload.get('notes',collection['notes']),512,multiline=True)
                    db.execute("UPDATE investigation_collections SET name=?,notes=? WHERE id=?",
                               (name,notes,collection_id))
                else:
                    address=payload.get('address')
                    if not valid_address(address):
                        raise ValueError('Enter a valid Solana public address.')
                    if action=='remove':
                        db.execute("DELETE FROM investigation_entries WHERE collection_id=? AND address=?",
                                   (collection_id,address))
                    else:
                        label=self._collection_text(payload.get('label',''),48)
                        note=self._collection_text(payload.get('note',''),256,multiline=True)
                        exists=db.execute("SELECT 1 FROM investigation_entries WHERE collection_id=? AND address=?",
                                          (collection_id,address)).fetchone()
                        if not exists:
                            if db.execute("SELECT count(*) FROM investigation_entries WHERE collection_id=?",
                                          (collection_id,)).fetchone()[0]>=50:
                                raise ValueError('Entry limit: 50 per collection.')
                            if db.execute("SELECT count(*) FROM investigation_entries").fetchone()[0]>=500:
                                raise ValueError('Account collection entry limit: 500.')
                        db.execute("""INSERT INTO investigation_entries VALUES(?,?,?,?,?)
                           ON CONFLICT(collection_id,address) DO UPDATE SET label=excluded.label,note=excluded.note""",
                           (collection_id,address,label,note,int(time.time())))
            return self._collections(db)

    def clear_panel(self, action, master=None):
        if action not in ('alerts','dashboard','wallet'):
            raise ValueError('Invalid data management action.')
        if action=='wallet' and not valid_address(master):
            raise ValueError('Select a saved master wallet.')
        if action!='wallet' and master is not None:
            raise ValueError('Unexpected master wallet.')
        with self.write() as db:
            db.execute("BEGIN IMMEDIATE")
            if action=='wallet' and not db.execute("SELECT 1 FROM watches WHERE address=?", (master,)).fetchone():
                raise InvestigationNotFound('Wallet not on the watchlist.')
            cutoff=db.execute("SELECT coalesce(max(id),0) FROM signals").fetchone()[0]
            # Clear presentation history without removing deduplication keys, funding evidence or checkpoints.
            db.execute("""INSERT INTO panel_reset(scope,master,cutoff) VALUES(?,?,?)
                ON CONFLICT(scope,master) DO UPDATE SET cutoff=max(cutoff,excluded.cutoff)""",
                       (action,master or '',cutoff))
            if action=='dashboard':
                db.execute("INSERT OR IGNORE INTO panel_hidden_tokens SELECT master,mint FROM launches")
            elif action=='wallet':
                db.execute("INSERT OR IGNORE INTO panel_hidden_tokens SELECT master,mint FROM launches WHERE master=?",(master,))
            db.execute("UPDATE history_revision SET revision=revision+1 WHERE singleton=1")
        return {'ok':True}

    def _live_activity(self, db, now):
        interval=20
        start=now-299
        buckets=[{} for _ in range(15)]
        for row in db.execute("""SELECT (s.detected_at-?)/? AS bucket,s.kind,count(*) AS n
            FROM signals s JOIN watches w ON w.address=s.master
            WHERE s.historical=0 AND w.active=1
            AND (s.live=1 OR (s.kind='sol' AND abs(s.ts-s.detected_at)<=180))
            AND s.detected_at BETWEEN ? AND ? AND """+_VISIBLE_SIGNAL+"""
            GROUP BY bucket,s.kind""",(start,interval,start,now)):
            if 0<=row['bucket']<len(buckets):
                buckets[row['bucket']][row['kind']]=row['n']
        return {'from_ts':start,'to_ts':now,'interval_sec':interval,'buckets':buckets}

    def state(self, after):
        with closing(self.connect()) as db:
            db.execute("BEGIN")
            return self._panel_state(db,after)

    def _panel_state(self,db,after):
        def rows(query,values=()):
            return [dict(row) for row in db.execute(query,values)]
        resets=rows("SELECT scope,master,cutoff FROM panel_reset")
        visibility={'dashboard':0,'alerts':0,'wallets':{}}
        for reset in resets:
            if reset['scope']=='wallet':
                visibility['wallets'][reset['master']]=reset['cutoff']
            else:
                visibility[reset['scope']]=reset['cutoff']

        # If a tab falls far behind, deliver the next page, not the newest page.
        event_columns=_EVENT_COLUMNS
        events=rows("SELECT * FROM ("+event_columns+
                         " WHERE "+_VISIBLE_SIGNAL+" AND s.id>? ORDER BY CASE WHEN ?>0 THEN s.id ELSE -s.id END LIMIT 150) ORDER BY id DESC",(after,after))
        corrections=rows(event_columns+" WHERE "+_VISIBLE_SIGNAL+" AND s.id<=? AND s.corrected_at IS NOT NULL ORDER BY s.corrected_at DESC,s.id DESC LIMIT 150",(after,)) if after else []
        for event in events+corrections:
            self._decode_event(event)
        tokens = rows("""
          SELECT l.mint,l.master,l.creator,l.signature,l.ts,l.symbol,w.label AS cluster,
            CASE WHEN l.pool IS NULL THEN 'pump.fun' ELSE 'PumpSwap' END AS venue,l.pool
          FROM launches l JOIN watches w ON w.address=l.master WHERE """+_VISIBLE_TOKEN+""" ORDER BY l.ts DESC LIMIT 200
        """)
        for token in tokens:
            if not valid_symbol(token.get("symbol")):
                token["symbol"] = None
        cursor = max((x['id'] for x in events),default=after)
        counts = rows("""
            SELECT (SELECT COUNT(*) FROM links)+(SELECT COUNT(*) FROM watches) AS wallets,
                   (SELECT COUNT(*) FROM watches) AS clusters,
                   (SELECT COUNT(*) FROM launches l WHERE """+_VISIBLE_TOKEN+""") AS tokens,
                   (SELECT COUNT(*) FROM signals s WHERE """+_VISIBLE_SIGNAL+""") AS signals
        """)[0]
        clusters = []
        watches = [{**r,"active":0,"exchange":self.exchange_labels.get(r["address"])} if r["address"] in self.excluded else r for r in rows("SELECT * FROM watches ORDER BY rowid")]
        for row in watches:
            master = row['address']
            if master in self.excluded: continue
            links = rows("SELECT address,parent,depth,signature FROM links WHERE master=? ORDER BY depth,rowid",
                              (master,))
            links=[{**link,'depth':self._path_depth(db,master,link['address']),**self.confidence(db,master,link['address'])} for link in links
                       if self._allowed_path(db,master,link['address'])]
            cutoff=visibility['wallets'].get(master)
            graph_cleared=cutoff is not None and not db.execute(
                "SELECT 1 FROM signals WHERE master=? AND id>? LIMIT 1",(master,cutoff)).fetchone()
            clusters.append({'master':master,'cluster':row['label'],'graph_cleared':graph_cleared,
                             'evidence_summary':self._flow_summary(db,master),
                             'observed_edges':[] if graph_cleared else [self._flow_leg(edge) for edge in db.execute("""SELECT * FROM flow_evidence
                               WHERE master=? ORDER BY slot DESC,tx_index DESC,ordinal DESC LIMIT 30""",(master,))],
                             'wallets':[{'address':master,'depth':0,'parent':None,'signature':None,
                                         'confidence':'master','evidence_count':0,'evidence':[]}]+links})
        counts['wallets']=sum(len(cluster['wallets']) for cluster in clusters)
        for cluster in clusters:
            if cluster['graph_cleared']:
                cluster['wallets']=cluster['wallets'][:1]
        counts['clusters']=len(clusters)
        counts['observed_edge_count']=sum(cluster['evidence_summary']['observed_edge_count'] for cluster in clusters)
        counts['observed_address_count']=sum(cluster['evidence_summary']['observed_address_count'] for cluster in clusters)
        delivery = {str(r['id']):r['telegram'] for r in rows(
            "SELECT id,telegram FROM signals s WHERE "+_VISIBLE_SIGNAL+" ORDER BY id DESC LIMIT 160")}
        deferred=rows("""SELECT (SELECT COUNT(*) FROM deferred_events) AS pending,
            coalesce(sum(expired),0) AS expired,coalesce(sum(dropped),0) AS dropped FROM deferred_stats""")[0]
        return dict(watches=watches,events=events,tokens=tokens,clusters=clusters,metrics=counts,
                    last_id=cursor,delivery=delivery,graph_deferred=deferred,corrections=corrections,panel_visibility=visibility,
                    live_activity=self._live_activity(db,int(time.time())))

    def claim_telegram(self):
        now = int(time.time())
        with self.write() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("""
                SELECT s.*,w.label AS cluster FROM signals s JOIN watches w ON w.address=s.master
                WHERE s.telegram='pending' AND s.historical=0 AND s.next_attempt<=? ORDER BY s.id LIMIT 1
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
