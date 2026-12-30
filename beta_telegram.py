"""Per-account Telegram subscriptions with private challenge confirmation."""
import hashlib
import hmac
import json
import logging
import re
import secrets
import sqlite3
import threading
import time
from contextlib import contextmanager, closing
from urllib.error import HTTPError, URLError
from urllib.request import Request
from web_runtime import _opener

TYPES=('distribution','accumulation','launch','buy','sell')
TTL=600


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


class TelegramFailure(Exception):
    def __init__(self,retry=0): self.retry=retry


class TelegramApi:
    def __init__(self,token): self.token=token
    def call(self,method,body):
        request=Request('https://api.telegram.org/bot'+self.token+'/'+method,
            method='POST',headers={'Content-Type':'application/json'},data=json.dumps(body).encode())
        try:
            with _opener.open(request,timeout=12) as response:
                value=json.loads(response.read(1024*1024))
        except HTTPError as exc:
            if exc.code==429:
                try: delay=int(json.loads(exc.read(65536)).get('parameters',{}).get('retry_after',10))
                except (ValueError,TypeError): delay=10
                raise TelegramFailure(max(1,min(300,delay))) from None
            raise TelegramFailure() from None
        except (URLError,TimeoutError,ValueError,OSError):
            raise TelegramFailure() from None
        if value.get('ok') is not True: raise TelegramFailure()
        return value.get('result')


class TelegramSubscriptions:
    def __init__(self,path,tenants,token='',username='',offline=False,api=None,clock=time.time):
        self.path,self.tenants,self.clock=path,tenants,clock
        self.username=username.strip().lstrip('@')
        self.configured=bool(not offline and (api or re.fullmatch(r'[0-9]+:[A-Za-z0-9_-]+',token))
                             and re.fullmatch(r'[A-Za-z0-9_]{5,32}',self.username))
        self.api=api or (TelegramApi(token) if self.configured else None)
        self.lock=threading.RLock();self.stop=threading.Event();self.worker=None
        with self.db() as db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS subscriptions(account TEXT PRIMARY KEY,chat INTEGER UNIQUE,
                    enabled INTEGER NOT NULL DEFAULT 0,types TEXT NOT NULL DEFAULT '["distribution","accumulation","launch","buy","sell"]',
                    cursor INTEGER NOT NULL DEFAULT 0,retry_id INTEGER,retry_at INTEGER DEFAULT 0,attempts INTEGER DEFAULT 0);
                CREATE TABLE IF NOT EXISTS challenges(account TEXT PRIMARY KEY,nonce TEXT UNIQUE NOT NULL,
                    expires INTEGER NOT NULL,chat INTEGER,code_hash TEXT,attempts INTEGER DEFAULT 0);
                CREATE TABLE IF NOT EXISTS bot_state(key TEXT PRIMARY KEY,value INTEGER NOT NULL);
            """)
    @contextmanager
    def db(self):
        with closing(sqlite3.connect(self.path,timeout=10)) as db:
            db.row_factory=sqlite3.Row
            with db:yield db
    def status(self,account):
        with self.lock,self.db() as db:
            sub=db.execute('SELECT * FROM subscriptions WHERE account=?',(account,)).fetchone()
            challenge=db.execute('SELECT * FROM challenges WHERE account=? AND expires>?',(account,int(self.clock()))).fetchone()
        connected=bool(sub and sub['chat'])
        return dict(configured=self.configured,connected=connected,enabled=bool(self.configured and connected and sub['enabled']),
            pending=bool(challenge),awaiting_confirmation=bool(challenge and challenge['chat']),
            types=json.loads(sub['types']) if sub else list(TYPES),expires_at=challenge['expires'] if challenge else None,
            bot_username=self.username if self.configured else '')
    def newest(self,account):
        return self.tenants.get(account).store.rows('SELECT COALESCE(MAX(id),0) AS n FROM signals')[0]['n']
    def reset_cursor(self,account,through_id=None):
        with self.lock:
            cursor=self.newest(account) if through_id is None else through_id
            with self.db() as db:
                db.execute('UPDATE subscriptions SET cursor=MAX(cursor,?),retry_id=NULL,retry_at=0,attempts=0 WHERE account=?',
                           (cursor,account))

    def action(self,account,action,payload):
        with self.lock:
            if action=='disconnect':
                with self.db() as db:
                    db.execute('DELETE FROM subscriptions WHERE account=?',(account,));db.execute('DELETE FROM challenges WHERE account=?',(account,))
                return self.status(account)
            if not self.configured: raise ValueError('Telegram bot is not configured.')
            now=int(self.clock())
            if action=='link':
                nonce=secrets.token_urlsafe(24)
                with self.db() as db:
                    if db.execute('SELECT 1 FROM subscriptions WHERE account=? AND chat IS NOT NULL',(account,)).fetchone():
                        raise ValueError('Disconnect the existing Telegram account first.')
                    db.execute('DELETE FROM challenges WHERE expires<=? OR account=?',(now,account))
                    db.execute('INSERT INTO challenges(account,nonce,expires) VALUES(?,?,?)',(account,digest(nonce),now+TTL))
                return dict(self.status(account),link='https://t.me/'+self.username+'?start='+nonce)
            if action=='confirm':
                code=payload.get('code')
                if not isinstance(code,str) or not re.fullmatch(r'[0-9]{8}',code): raise ValueError('Enter the eight-digit Telegram code.')
                cursor=self.newest(account);valid=False
                with self.db() as db:
                    row=db.execute('SELECT * FROM challenges WHERE account=? AND expires>?',(account,now)).fetchone()
                    if row and row['chat'] and row['attempts']<5:
                        if hmac.compare_digest(row['code_hash'],digest(row['nonce']+code)) and not db.execute('SELECT 1 FROM subscriptions WHERE chat=?',(row['chat'],)).fetchone():
                            db.execute('INSERT INTO subscriptions(account,chat,enabled,cursor,types) VALUES(?,?,1,?,?)',(account,row['chat'],cursor,json.dumps(list(TYPES))))
                            db.execute('DELETE FROM challenges WHERE account=?',(account,));valid=True
                        else:
                            db.execute('UPDATE challenges SET attempts=attempts+1 WHERE account=?',(account,))
                if not valid: raise ValueError('Code invalid, expired or already used. Request a new link.')
            elif action=='settings':
                types=payload.get('types');enabled=payload.get('enabled')
                if not isinstance(types,list) or any(t not in TYPES for t in types) or type(enabled) is not bool:
                    raise ValueError('Invalid Telegram alert settings.')
                cursor=self.newest(account)
                with self.db() as db:
                    row=db.execute('SELECT * FROM subscriptions WHERE account=?',(account,)).fetchone()
                    if not row or not row['chat']: raise ValueError('Connect Telegram first.')
                    # Settings take effect only for future events; never send earlier history.
                    db.execute('UPDATE subscriptions SET enabled=?,types=?,cursor=?,retry_id=NULL,retry_at=0,attempts=0 WHERE account=?',
                              (enabled,json.dumps([t for t in TYPES if t in types]),cursor,account))
            else: raise ValueError('Unknown Telegram action.')
            return self.status(account)
    def process_update(self,update):
        message=update.get('message') or {};chat=message.get('chat') or {};sender=message.get('from') or {}
        text=message.get('text','');chat_id=chat.get('id')
        if chat.get('type')!='private' or type(chat_id) is not int or chat_id<=0 or sender.get('id')!=chat_id or sender.get('is_bot') is not False:return
        if not isinstance(text,str):return
        match=re.fullmatch(r'/start(?:@'+re.escape(self.username)+r')? ([A-Za-z0-9_-]{32})',text)
        if not match:return
        nonce=digest(match.group(1));now=int(self.clock());code=f'{secrets.randbelow(10**8):08d}'
        with self.lock:
            with self.db() as db:
                row=db.execute('SELECT * FROM challenges WHERE nonce=? AND expires>? AND chat IS NULL',(nonce,now)).fetchone()
                if not row or db.execute('SELECT 1 FROM subscriptions WHERE chat=? OR account=?',(chat_id,row['account'])).fetchone():return
                db.execute('UPDATE challenges SET chat=?,code_hash=? WHERE nonce=?',(chat_id,digest(nonce+code),nonce))
            try:self.api.call('sendMessage',{'chat_id':chat_id,'text':'ARES confirmation code: '+code+'\nEnter this code in your ARES account. Do not share it. Expires within 10 minutes.'})
            except TelegramFailure:logging.warning('ARES Telegram confirmation could not be sent; request a new link.')
    def poll(self):
        with self.db() as db:
            row=db.execute("SELECT value FROM bot_state WHERE key='offset'").fetchone()
        updates=self.api.call('getUpdates',{'offset':row['value'] if row else 0,'timeout':0,'limit':30,'allowed_updates':['message']})
        for update in updates:
            uid=update.get('update_id')
            if type(uid) is not int:continue
            self.process_update(update)
            with self.db() as db:
                db.execute("INSERT INTO bot_state VALUES('offset',?) ON CONFLICT(key) DO UPDATE SET value=MAX(value,excluded.value)",(uid+1,))
    def delivery(self,account):
        with self.lock:
            now=int(self.clock())
            with self.db() as db:
                sub=db.execute('SELECT * FROM subscriptions WHERE account=? AND enabled=1',(account,)).fetchone()
                if not sub or sub['retry_at']>now:return
            store=self.tenants.get(account).store
            if sub['retry_id'] is not None:
                rows=store.rows('SELECT s.*,w.label AS cluster FROM signals s JOIN watches w ON w.address=s.master WHERE s.id=? AND w.active=1',(sub['retry_id'],))
            else:
                types=json.loads(sub['types'])
                snapshot=store.rows('SELECT COALESCE(MAX(id),0) AS n FROM signals')[0]['n']
                marks=','.join('?' for _ in types)
                rows=store.rows('SELECT s.*,w.label AS cluster FROM signals s JOIN watches w ON w.address=s.master WHERE s.id>? AND s.id<=? AND s.live=1 AND w.active=1 AND s.ts BETWEEN ? AND ? AND s.kind IN ('+marks+") AND NOT (s.kind IN ('buy','sell') AND s.confidence IN ('weak','unknown')) ORDER BY s.id LIMIT 1",(sub['cursor'],snapshot,now-180,now+180,*types)) if types else []
            if not rows:
                with self.db() as db:
                    if sub['retry_id'] is not None:
                        db.execute('UPDATE subscriptions SET retry_id=NULL,retry_at=0,attempts=0 WHERE account=?',(account,))
                    else:
                        # Do not backfill signals seen while a watch was paused or filtered.
                        db.execute('UPDATE subscriptions SET cursor=MAX(cursor,?) WHERE account=?',(snapshot,account))
                return
            row=rows[0];types=json.loads(sub['types']);attempts=sub['attempts']+1
            active=bool(store.rows('SELECT 1 FROM watches WHERE address=? AND active=1',(row['master'],)))
            eligible=(active and row['kind'] in types and row['live'] and abs(now-row['ts'])<=180 and
                      not (row['kind'] in ('buy','sell') and row['confidence'] in ('weak','unknown')))
            # Mark as consumed before network I/O; an ambiguous delivery is never resent.
            with self.db() as db:
                db.execute('UPDATE subscriptions SET cursor=MAX(cursor,?),retry_id=NULL,retry_at=0,attempts=0 WHERE account=?',(row['id'],account))
            if not eligible:return
            text='ARES: '+row['kind'].upper()+'\nCluster: '+row['cluster']+'\nWallet: '+row['wallet']
            if row['mint']:text+='\nMint: '+row['mint']
            if row['amount_sol'] is not None:
                label='Gross observed receipts' if row.get('amount_semantics')=='direct_ingress_gross' else 'Gross observed outflow' if row.get('amount_semantics')=='direct_outflow_gross' else 'SOL'
                text+='\n'+label+': '+f"{row['amount_sol']:.9f}".rstrip('0').rstrip('.')+' SOL'
            if row.get('net_amount_sol') is not None:
                text+='\nObserved net inflow (excluding fees): '+f"{row['net_amount_sol']:.9f}".rstrip('0').rstrip('.')+' SOL'
            if row['kind'] in ('distribution','accumulation') and row.get('linked_amount_sol') is not None:
                text+='\nEstablished paths: '+f"{row['linked_amount_sol']:.9f}".rstrip('0').rstrip('.')+' SOL'
                text+='\nUnclassified paths: '+f"{row['unlinked_amount_sol']:.9f}".rstrip('0').rstrip('.')+' SOL'
            text+='\nFunding evidence is not proof of ownership or fraud.\nhttps://explorer.solana.com/tx/'+row['signature']
            try:self.api.call('sendMessage',{'chat_id':sub['chat'],'text':text,'link_preview_options':{'is_disabled':True}})
            except TelegramFailure as exc:
                if exc.retry and attempts<3:
                    with self.db() as db:db.execute('UPDATE subscriptions SET retry_id=?,retry_at=?,attempts=? WHERE account=?',(row['id'],now+exc.retry,attempts,account))
                else:logging.warning('ARES personal Telegram delivery not confirmed.')
    def run(self):
        while not self.stop.is_set():
            delay=2
            try:self.poll()
            except TelegramFailure as exc:delay=max(delay,exc.retry)
            except Exception:logging.warning('ARES Telegram polling failed.')
            try:
                with self.db() as db:accounts=[r['account'] for r in db.execute('SELECT account FROM subscriptions WHERE enabled=1')]
                for account in accounts:
                    if self.stop.is_set():break
                    self.delivery(account)
            except Exception:logging.warning('ARES Telegram job failed.')
            self.stop.wait(delay)
    def start(self):
        if self.configured and self.worker is None:
            self.worker=threading.Thread(target=self.run,daemon=True,name='ares-personal-telegram');self.worker.start()
    def close(self):
        self.stop.set()
        if self.worker:self.worker.join(timeout=15)
