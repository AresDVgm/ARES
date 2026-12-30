"""ARES invite-only, isolated-account beta server. No trading or external notifications."""
from __future__ import annotations

import argparse
import hashlib
import hmac
import logging
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import threading
import time
from contextlib import closing
from itertools import zip_longest
from urllib.parse import urlsplit

from ares_web import PasswordGate, WebServer, SESSION_SECONDS
from web_runtime import Monitor, Rpc
from web_pool import verified_pump
from web_stream import transaction_keys
from web_store import WatchStore
from beta_telegram import TelegramSubscriptions
from personal_bots import PersonalBotSubscriptions
from personal_connections import PersonalConnections, CredentialUnavailable

BASE=Path(__file__).resolve().parent
USERNAME=re.compile(r'[a-z0-9][a-z0-9_.@-]{2,63}\Z')
MAX_USERS=10
LOCAL_PASSWORD_MIN=6
PUBLIC_PASSWORD_MIN=12
PASSWORD_MAX=240


def private_dir(path):
    path=Path(path)
    path.mkdir(mode=0o700,parents=True,exist_ok=True)
    if os.name!='nt': path.chmod(0o700)
    return path


class InviteGate:
    def __init__(self,path,invite,max_users=MAX_USERS,password_min_length=PUBLIC_PASSWORD_MIN):
        self.path=Path(path)
        private_dir(self.path.parent)
        self.invite=invite
        self.max_users=max_users
        if password_min_length not in (LOCAL_PASSWORD_MIN,PUBLIC_PASSWORD_MIN):
            raise ValueError('Invalid password minimum.')
        self.password_min_length=password_min_length
        self.lock=threading.RLock()
        self.sessions={}
        self.attempts={}
        self.global_attempts=[]
        self.dummy_salt=secrets.token_bytes(16)
        with closing(self.connect()) as db,db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute("""CREATE TABLE IF NOT EXISTS accounts(
                id TEXT PRIMARY KEY, username TEXT UNIQUE NOT NULL, salt BLOB NOT NULL,
                digest BLOB NOT NULL, created_at INTEGER NOT NULL)""")
        if os.name!='nt': self.path.chmod(0o600)

    def connect(self):
        db=sqlite3.connect(self.path,timeout=8)
        db.row_factory=sqlite3.Row
        return db

    @staticmethod
    def normalize(username):
        username=username.strip().lower() if isinstance(username,str) else ''
        return username if USERNAME.fullmatch(username) else ''

    def valid_password(self,password):
        return isinstance(password,str) and self.password_min_length<=len(password)<=PASSWORD_MAX

    @staticmethod
    def token_key(token):
        if not isinstance(token,str) or not 1<=len(token)<=128:return ''
        return hashlib.sha256(token.encode('utf-8')).hexdigest()

    def prune(self,now):
        self.sessions={key:value for key,value in self.sessions.items() if value[2]>now}
        self.global_attempts=[t for t in self.global_attempts if t>now-60]
        self.attempts={key:[t for t in values if t>now-30] for key,values in self.attempts.items() if values and values[-1]>now-30}

    def allow_attempt(self,username):
        now=time.monotonic();self.prune(now)
        attempts=self.attempts.setdefault(username or 'invalid',[])
        if len(attempts)>=8 or len(self.global_attempts)>=60:return False
        attempts.append(now);self.global_attempts.append(now);return True

    def issue(self,account):
        now=time.monotonic();self.prune(now)
        own=[k for k,v in self.sessions.items() if v[0]==account['id']]
        if len(own)>=4:self.sessions.pop(own[0])
        if len(self.sessions)>=self.max_users*4:self.sessions.pop(next(iter(self.sessions)))
        token=secrets.token_urlsafe(34)
        self.sessions[self.token_key(token)]=(account['id'],account['username'],now+SESSION_SECONDS)
        return token

    def verify(self,username,password):
        username=self.normalize(username)
        with self.lock:
            if not self.allow_attempt(username):return None,'Too many attempts. Wait 30 seconds.'
            with closing(self.connect()) as db:
                row=db.execute("SELECT id,username,salt,digest FROM accounts WHERE username=?",(username,)).fetchone()
            if self.valid_password(password):
                actual=PasswordGate.derive(password,bytes(row['salt']) if row else self.dummy_salt)
                correct=hmac.compare_digest(actual,bytes(row['digest']) if row else bytes(32))
            else:correct=False
            if row is None or not correct:return None,'Invalid username or password.'
            self.attempts.pop(username,None)
            return self.issue(row),None

    def register(self,username,password,invite):
        username=self.normalize(username)
        with self.lock:
            if not self.allow_attempt(username):return None,'Too many attempts. Wait 30 seconds.'
            if not self.invite or not isinstance(invite,str) or len(invite)>256 or not hmac.compare_digest(invite.encode(),self.invite.encode()):
                return None,'Invalid invitation code.'
            if not username or not self.valid_password(password):
                return None,'Use a 3вЂ“64 character username and a 12вЂ“240 character password.'
            salt=secrets.token_bytes(16);digest=PasswordGate.derive(password,salt);account_id=secrets.token_hex(16)
            with closing(self.connect()) as db,db:
                db.execute("BEGIN IMMEDIATE")
                if db.execute("SELECT COUNT(*) FROM accounts").fetchone()[0]>=self.max_users:
                    return None,'Beta capacity reached.'
                if db.execute("SELECT 1 FROM accounts WHERE username=?",(username,)).fetchone():
                    return None,'Account could not be created.'
                db.execute("INSERT INTO accounts VALUES(?,?,?,?,?)",(account_id,username,salt,digest,int(time.time())))
            self.attempts.pop(username,None)
            return self.issue({'id':account_id,'username':username}),None

    def identity(self,session):
        key=self.token_key(session)
        with self.lock:
            value=self.sessions.get(key)
            if value and value[2]>time.monotonic():
                return {'id':value[0],'username':value[1]}
            self.sessions.pop(key,None)
            return None

    def valid(self,session):return self.identity(session) is not None

    def revoke(self,session):
        with self.lock:self.sessions.pop(self.token_key(session),None)

    def account_ids(self):
        with closing(self.connect()) as db:
            return [r['id'] for r in db.execute("SELECT id FROM accounts ORDER BY created_at")]


PUBLIC_FALLBACK='https://solana-rpc.publicnode.com'


def configured_rpc_urls(env):
    explicit=env.get('ARES_RPC_URLS','').strip()
    keys=env.get('HELIUS_API_KEYS','').strip()
    single=env.get('ARES_RPC_URL','').strip()
    if not explicit and not keys and (not single or single==PUBLIC_FALLBACK):
        config_path=Path(env.get('ARES_RPC_CONFIG') or (Path(env.get('LOCALAPPDATA') or Path.home()/'.config')/'ARES'/'rpc.json'))
        if config_path.is_file():
            try:
                if config_path.stat().st_size>16384:raise ValueError
                config=json.loads(config_path.read_text(encoding='utf-8-sig'))
                values=config.get('primary_urls',[]);private_keys=config.get('helius_api_keys',[])
                if not all(isinstance(items,list) and len(items)<=2 and all(isinstance(x,str) and x.strip() for x in items) for items in (values,private_keys)):raise ValueError
                explicit=','.join(values);keys=','.join(private_keys)
            except (OSError,ValueError,TypeError,AttributeError):
                raise ValueError('Invalid local RPC configuration; no credential values logged.') from None
    if explicit:
        primary=[part.strip() for part in re.split(r'[,;\n]+',explicit) if part.strip()]
    elif keys:
        from urllib.parse import quote
        primary=['https://mainnet.helius-rpc.com/?api-key='+quote(key.strip(),safe='') for key in keys.split(',') if key.strip()]
    elif single and single!=PUBLIC_FALLBACK:
        primary=[single]
    else:primary=[]
    return primary,[PUBLIC_FALLBACK]


class BetaRpc(Rpc):
    """One shared request budget for rotating primaries and reserve RPC."""
    def __init__(self,urls,interval=.42,*,fallback=()):
        super().__init__(urls,fallback=fallback,interval=max(.35,float(interval)))


class TenantMonitors:
    def __init__(self,root,rpc,offline=False,yellowstone_token=""):
        self.root=private_dir(root)
        self.rpc=rpc
        self.offline=offline
        self.lock=threading.RLock()
        self.monitors={}
        self.account_locks={}
        self.personal_feeds={}
        self.personal_routes={}
        self.retiring=set()
        self.personal_stream_accounts=set()
        self.connections=PersonalConnections(self.root/'personal-connections.sqlite3',offline=offline)
        self.closed=False
        self.routes={}
        self.wallet_routes={}
        self.control_routes={}
        self.yellowstone=None
        if yellowstone_token and not offline:
            from web_yellowstone import YellowstoneFeed
            self.yellowstone=YellowstoneFeed(yellowstone_token,self.stream_addresses,self.dispatch_yellowstone)
            self.yellowstone.start()

    def stream_addresses(self):
        with self.lock:
            monitors=[monitor for account,monitor in self.monitors.items()
                      if account not in self.personal_stream_accounts and account not in self.retiring]
        routes={}
        for monitor in monitors:
            for watch in monitor.store.watches():
                if watch['active']:routes.setdefault(watch['address'],[])
        # Keep each tenant's root first; allocate the remaining stream slots by rank across tenants.
        ranked=[tuple(dict.fromkeys(monitor.stream_wallets())) for monitor in monitors]
        for column in zip_longest(*ranked):
            for monitor,address in zip(monitors,column):
                if address is not None:
                    routes.setdefault(address,[]).append(monitor)
        wallet_routes={address:list(owners) for address,owners in routes.items()}
        control_routes={}
        # Control PDAs are lower-priority subscriptions; all target-wallet slots remain first.
        controls=[tuple(dict.fromkeys(monitor.stream_controls())) for monitor in monitors]
        for column in zip_longest(*controls):
            for monitor,address in zip(monitors,column):
                if address is not None:
                    control_routes.setdefault(address,[]).append(monitor)
                    owners=routes.setdefault(address,[])
                    if monitor not in owners:
                        owners.append(monitor)
        with self.lock:
            self.routes=routes
            self.wallet_routes=wallet_routes
            self.control_routes=control_routes
        return tuple(routes)

    def dispatch_yellowstone(self,signature,tx):
        keys=transaction_keys(tx)
        with self.lock:
            eligible={monitor for account,monitor in self.monitors.items()
                      if account not in self.personal_stream_accounts and account not in self.retiring}
            monitors={monitor for key in keys for monitor in self.wallet_routes.get(key,())}&eligible
            controls=({monitor for key in keys for monitor in self.control_routes.get(key,())}&eligible)-monitors
        # An authority-only reference never consumes a wallet ingestion slot unless it contains
        # a real canonical pool migration; ordinary pool traffic has no subscribed address.
        if controls and any(event['kind']=='migration' for event in verified_pump(tx)):
            monitors.update(controls)
        for monitor in monitors:
            monitor.enqueue_yellowstone(signature,tx)

    def account_lock(self,account_id):
        if not re.fullmatch(r'[a-f0-9]{32}',account_id):raise ValueError('Invalid account.')
        with self.lock:
            return self.account_locks.setdefault(account_id,threading.RLock())

    @staticmethod
    def _workers_alive(monitor):
        return any(thread and thread.is_alive() for thread in (
            monitor.worker,monitor.flow_worker,monitor.history.thread,monitor.migrations.thread,
            monitor.stream_thread,monitor.stream_ingest_thread,monitor.delivery,monitor.yellowstone_worker))

    def _load_connection(self,account,kind):
        try:return self.connections.load(account,kind),False
        except CredentialUnavailable:return None,True

    def _personal_addresses(self,account,monitor):
        wallets=monitor.stream_wallets()
        controls=monitor.stream_controls()
        with self.lock:
            if self.monitors.get(account) is not monitor or account in self.retiring:return ()
            self.personal_routes[account]=(set(wallets),set(controls))
        return tuple(dict.fromkeys(wallets+controls))

    def _personal_dispatch(self,account,monitor,signature,tx):
        with self.lock:
            if self.monitors.get(account) is not monitor or account not in self.personal_feeds or account in self.retiring:
                return
            wallets,controls=self.personal_routes.get(account,((),()))
        keys=transaction_keys(tx)
        if keys.intersection(wallets) or (
                keys.intersection(controls) and any(ev['kind']=='migration' for ev in verified_pump(tx))):
            monitor.enqueue_yellowstone(signature,tx)

    def get(self,account_id):
        if not re.fullmatch(r'[a-f0-9]{32}',account_id):raise ValueError('Invalid account.')
        # Delivery workers can hold their own lock while reading the store. A live monitor
        # can be returned without acquiring the mutation lock, avoiding a lock inversion.
        with self.lock:
            if self.closed:raise RuntimeError('Beta stopping.')
            existing=self.monitors.get(account_id)
            if existing is not None and account_id not in self.retiring and not existing.stop_event.is_set():
                return existing
            if account_id in self.retiring and existing is not None and self._workers_alive(existing):
                raise ValueError('Wait for the previous monitoring worker to stop.')
        with self.account_lock(account_id),self.lock:
            if self.closed:raise RuntimeError('Beta stopping.')
            if account_id in self.monitors:
                existing=self.monitors[account_id]
                if not existing.stop_event.is_set():return existing
                if self._workers_alive(existing):raise ValueError('Wait for the previous monitoring worker to stop.')
                self.monitors.pop(account_id,None)
                self.retiring.discard(account_id)
            directory=private_dir(self.root/account_id)
            store=WatchStore(directory/'ares.sqlite3')
            if os.name!='nt':store.path.chmod(0o600)
            personal_rpc,rpc_error=self._load_connection(account_id,'rpc')
            personal_stream,stream_error=self._load_connection(account_id,'stream')
            rpc=(Rpc([personal_rpc['endpoint']],interval=1/personal_rpc['rate']) if personal_rpc and not self.offline
                 else Rpc([]) if rpc_error else self.rpc)
            monitor=Monitor(store,rpc,offline=self.offline,telegram=False)
            selected_stream=bool(personal_stream or stream_error)
            if selected_stream:
                self.personal_stream_accounts.add(account_id)
                monitor.stream=None
            else:
                self.personal_stream_accounts.discard(account_id)
            self.monitors[account_id]=monitor
            try:
                monitor.start()
                if personal_stream and not self.offline:
                    from web_yellowstone import YellowstoneFeed
                    feed=YellowstoneFeed(personal_stream['token'],lambda:self._personal_addresses(account_id,monitor),
                         lambda signature,tx:self._personal_dispatch(account_id,monitor,signature,tx),
                         endpoint=personal_stream['endpoint'])
                    self.personal_feeds[account_id]=feed
                    monitor.enable_yellowstone(feed)
                    feed.start()
                elif not selected_stream and self.yellowstone:
                    monitor.enable_yellowstone(self.yellowstone)
                if rpc_error:monitor.log('Personal RPC credential unavailable. Pause and remove or restore it in Settings.','warning')
                if stream_error:monitor.log('Personal stream credential unavailable. HTTP recovery remains active.','warning')
            except Exception:
                self.retiring.add(account_id)
                feed=self.personal_feeds.pop(account_id,None)
                if feed:feed.close()
                monitor.close()
                raise
            return monitor

    def connection_status(self,account):
        with self.account_lock(account):
            monitor=self.get(account)
            rpc,rpc_error=self._load_connection(account,'rpc')
            stream,stream_error=self._load_connection(account,'stream')
            return dict(available=self.connections.available,
                        rpc_mode='unavailable' if rpc_error else 'personal' if rpc else 'shared',
                        rpc_provider=rpc['provider'] if rpc else None,rate=rpc['rate'] if rpc else None,
                        stream_mode='unavailable' if stream_error else 'personal' if stream else 'shared',
                        stream_provider=stream['provider'] if stream else None,
                        stream_status=monitor.yellowstone_feed.status if monitor.yellowstone_feed else monitor.stream.status if monitor.stream else 'off',
                        active=any(w['active'] for w in monitor.store.watches()))

    def _retire_monitor(self,account,monitor):
        with self.lock:
            self.retiring.add(account)
            feed=self.personal_feeds.pop(account,None)
            self.personal_routes.pop(account,None)
            monitor.stop_event.set()
        if feed:feed.close()
        monitor.close()
        if self._workers_alive(monitor):
            raise ValueError('The previous monitoring worker is stopping. Try again shortly.')
        with self.lock:
            self.monitors.pop(account,None)
            self.retiring.discard(account)
            self.personal_stream_accounts.discard(account)

    def connection_action(self,account,action,payload):
        if action not in ('save-rpc','remove-rpc','save-stream','remove-stream'):
            raise ValueError('Unknown personal connection action.')
        kind=action.split('-')[1]
        with self.account_lock(account):
            monitor=self.get(account)
            if any(w['active'] for w in monitor.store.watches()):
                raise ValueError('Pause your active watch before changing connections.')
            old=self.connections.sealed(account,kind)
            if action.startswith('save-'):
                config=self.connections.verify(kind,payload)
                sealed=self.connections.seal(account,kind,config)
            else:
                if payload:raise ValueError('Unexpected connection parameters.')
                if old is None:return self.connection_status(account)
                sealed=None
            self._retire_monitor(account,monitor)
            try:
                if kind=='rpc':
                    # Provider-specific page tokens cannot cross connections. Keep staged records and
                    # evidence; start unfinished filtered history again from its original boundary.
                    with monitor.store.write() as db:
                        db.execute("""UPDATE history_scan SET cursor=NULL,last_slot=NULL,last_index=NULL,last_ts=NULL,
                            page_end_ts=NULL,terminal=NULL,reason='provider_changed',retry_at=0,scanned=0,
                            failed_skipped=0,processed=0,covered_from=NULL,covered_to=NULL,
                            phase=CASE WHEN EXISTS(SELECT 1 FROM history_backlog b WHERE b.master=history_scan.master
                                AND b.address=history_scan.address) THEN 'draining' ELSE 'scanning' END
                            WHERE provider='helius' AND phase IN ('scanning','draining') AND ready=1""")
                self.connections.replace(account,kind,sealed)
            except Exception:
                self.get(account)
                raise
            try:
                return self.connection_status(account)
            except Exception:
                # Restore the previous credential if local worker initialization failed.
                with self.lock:failed=self.monitors.get(account)
                if failed:self._retire_monitor(account,failed)
                self.connections.replace(account,kind,old,check_capacity=False)
                self.get(account)
                raise ValueError('Personal connection could not be activated; previous settings restored.') from None

    def close(self):
        with self.lock:
            self.closed=True
            monitors=list(self.monitors.values())
            feeds=list(self.personal_feeds.values())
            self.personal_feeds.clear()
        if self.yellowstone:self.yellowstone.close()
        for feed in feeds:feed.close()
        for monitor in monitors:
            monitor.stop_event.set()
            monitor.stream_wake.set()
        for monitor in monitors:monitor.close()


class BetaServer(WebServer):
    def __init__(self,address,gate,tenants,page,public_origin=None):
        # A browser's only public route is through the HTTPS reverse proxy; no direct public bind.
        if address[0]!='127.0.0.1':raise ValueError('Beta server must bind to loopback.')
        origin=urlsplit(public_origin) if public_origin else None
        if origin and (origin.scheme!='https' or not origin.hostname or origin.username or origin.password or origin.path not in ('','/') or origin.query or origin.fragment):
            raise ValueError('Public beta origin must be an exact HTTPS origin.')
        if origin and gate.password_min_length<PUBLIC_PASSWORD_MIN:
            raise ValueError('Public beta requires passwords of at least 12 characters.')
        self.tenants=tenants
        self.personal_telegram=PersonalBotSubscriptions(gate.path.parent/'telegram.sqlite3',tenants,
            os.environ.get('ARES_PERSONAL_TELEGRAM_TOKEN',''),os.environ.get('ARES_PERSONAL_TELEGRAM_USERNAME',''),offline=tenants.offline)
        self.request_slots=threading.BoundedSemaphore(32)
        self.lookup_lock=threading.Lock()
        self.lookup_attempts={}
        self.read_lock=threading.Lock()
        self.read_attempts={}
        super().__init__(address,gate,None,page)
        self.beta=True
        self.registration_enabled=bool(gate.invite)
        self.watch_limit=1
        self.saved_limit=10
        if origin:
            self.host=origin.netloc
            self.origin=f'https://{origin.netloc}'
            self.secure_cookie=True

    request_queue_size=64

    def process_request(self,request,client_address):
        if not self.request_slots.acquire(blocking=False):
            self.shutdown_request(request);return
        try:super().process_request(request,client_address)
        except BaseException:
            self.request_slots.release();raise

    def process_request_thread(self,request,client_address):
        try:super().process_request_thread(request,client_address)
        finally:self.request_slots.release()

    def allow_lookup(self,session):
        account=self.gate.identity(session)
        if not account:return False
        with self.lookup_lock:
            now=time.monotonic()
            attempts=[t for t in self.lookup_attempts.get(account['id'],[]) if t>now-60]
            if len(attempts)>=6:return False
            attempts.append(now);self.lookup_attempts[account['id']]=attempts
            return True

    def allow_read(self,session,bucket):
        account=self.gate.identity(session)
        if not account:return False
        limit,window=(25,5) if bucket=='state' else (30,10)
        now=time.monotonic()
        key=(account['id'],bucket)
        with self.read_lock:
            attempts=[stamp for stamp in self.read_attempts.get(key,[]) if stamp>now-window]
            if len(attempts)>=limit:return False
            attempts.append(now)
            self.read_attempts[key]=attempts
            return True

    def session_info(self,session):
        account=self.gate.identity(session)
        return {'authenticated':bool(account),'username':account['username'] if account else '',
                'registration_enabled':self.registration_enabled,'beta':True,'watch_limit':self.watch_limit,'saved_limit':self.saved_limit,
                'telegram_enabled':False,'password_min_length':self.gate.password_min_length,'password_max_length':PASSWORD_MAX}

    def resolve(self,session):
        account=self.gate.identity(session)
        return self.tenants.get(account['id']) if account else None


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port',type=int,default=8766)
    parser.add_argument('--data-dir',type=Path,default=BASE/'beta-data')
    parser.add_argument('--offline',action='store_true',help='Use no Solana RPC or external notifications.')
    parser.add_argument('--max-users',type=int,default=MAX_USERS)
    parser.add_argument('--rpc-interval',type=float,default=.42,help='Minimum seconds between shared RPC requests.')
    parser.add_argument('--public-origin',default=os.environ.get('ARES_PUBLIC_ORIGIN',''))
    args=parser.parse_args()
    if not 1024<=args.port<=65535 or not 1<=args.max_users<=20:parser.error('Invalid port or beta capacity.')
    if not .35<=args.rpc_interval<=60:parser.error('Invalid RPC request interval.')
    logging.basicConfig(level=logging.INFO,format='%(message)s')
    # The beta uses shared bounded HTTP polling; do not spawn separate private WSS subscriptions per user.
    os.environ.pop('ARES_STREAM_URL',None)
    invite=os.environ.get('ARES_BETA_INVITE','')
    if args.public_origin and len(invite)<16:parser.error('Set a high-entropy ARES_BETA_INVITE before HTTPS beta.')
    if not invite and not args.public_origin:
        invite=secrets.token_urlsafe(22)
        print('Local beta invitation: '+invite,flush=True)
    root=private_dir(args.data_dir)
    gate=InviteGate(root/'accounts.sqlite3',invite,args.max_users,
                    password_min_length=PUBLIC_PASSWORD_MIN if args.public_origin else LOCAL_PASSWORD_MIN)
    try:primary,reserve=([],[]) if args.offline else configured_rpc_urls(os.environ)
    except ValueError as exc:parser.error(str(exc))
    rpc=BetaRpc([] if args.offline else primary,interval=args.rpc_interval,fallback=[] if args.offline else reserve)
    if primary and not args.offline and not rpc.primary:parser.error('Configured primary RPC URLs must be HTTPS.')
    if args.public_origin and not args.offline and not any(urlsplit(url).hostname not in {'api.mainnet-beta.solana.com','solana-rpc.publicnode.com'} for url in rpc.primary):
        parser.error('Configure a dedicated HTTPS RPC for public beta.')
    if not args.offline:logging.info('RPC configuration: %d primary, %d reserve',len(rpc.primary),len(rpc.fallback))
    yellowstone_token=os.environ.pop('ARES_PUBLICNODE_GRPC_TOKEN','').strip()
    if not args.offline and not yellowstone_token and os.name=='nt':
        try:
            from yellowstone_credentials import load_token
            yellowstone_token=load_token()
        except (OSError,ValueError,UnicodeError):
            logging.warning('Yellowstone credential unavailable; Helius recovery remains active.')
    tenants=TenantMonitors(root/'tenants',rpc,offline=args.offline,yellowstone_token=yellowstone_token)
    try:
        # Resume previously configured account monitors; no Telegram delivery in beta.
        for account_id in gate.account_ids():tenants.get(account_id)
        with BetaServer(('127.0.0.1',args.port),gate,tenants,BASE/'web.html',args.public_origin or None) as server:
            print('ARES beta: '+server.origin+' (Ctrl+C to stop)',flush=True)
            server.personal_telegram.start()
            try:server.serve_forever()
            finally:server.personal_telegram.close()
    except KeyboardInterrupt:pass
    finally:tenants.close()


if __name__=='__main__':main()

