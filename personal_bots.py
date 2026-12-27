"""Account-owned bot credentials and isolated delivery workers."""
from contextlib import contextmanager, closing
import json
import logging
import os
from pathlib import Path
import re
import secrets
import sqlite3
import threading
import time

from beta_telegram import TelegramSubscriptions, TelegramApi, TelegramFailure
from yellowstone_credentials import _crypt

TOKEN_PATTERN=re.compile(r'([1-9][0-9]{4,19}):[A-Za-z0-9_-]{20,128}')
USERNAME_PATTERN=re.compile(r'[A-Za-z0-9_]{5,32}')


def credential_cipher():
    if os.name=='nt':
        return _crypt
    key=os.environ.get('ARES_TELEGRAM_MASTER_KEY','')
    if not key:
        return None
    try:
        from cryptography.fernet import Fernet
        fernet=Fernet(key.encode('ascii'))
    except (ImportError,ValueError,UnicodeError):
        return None
    return lambda raw,protect: fernet.encrypt(raw) if protect else fernet.decrypt(raw)


class AccountTenant:
    def __init__(self,tenants,account):
        self.tenants,self.account=tenants,account

    def get(self,account):
        if account!=self.account:
            raise ValueError('This bot belongs to another account.')
        return self.tenants.get(account)


class PersonalBotSubscriptions:
    def __init__(self,path,tenants,token='',username='',offline=False,*,cipher=None,api_factory=None,clock=time.time):
        self.path=Path(path)
        self.root=self.path.parent/'personal-telegram'
        self.root.mkdir(mode=0o700,parents=True,exist_ok=True)
        if os.name!='nt':self.root.chmod(0o700)
        self.registry=self.root/'credentials.sqlite3'
        self.tenants,self.clock=tenants,clock
        self.cipher=cipher if cipher is not None else credential_cipher()
        self.api_factory=api_factory or TelegramApi
        self.supported=bool(self.cipher and (not offline or api_factory is not None))
        self.shared=TelegramSubscriptions(path,tenants,token,username,offline=offline,clock=clock)
        self.shared_id=token.split(':',1)[0] if self.shared.configured else None
        self.lock=threading.RLock()
        self.own={}
        self.configuring={}
        self.configure_attempts={}
        self.started=False
        self.closed=False
        with self.db() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS bots(account TEXT PRIMARY KEY, bot_id TEXT UNIQUE NOT NULL,
                        username TEXT NOT NULL, ciphertext BLOB NOT NULL, instance TEXT UNIQUE NOT NULL)""")
        if os.name!='nt':self.registry.chmod(0o600)

    @contextmanager
    def db(self):
        with closing(sqlite3.connect(self.registry,timeout=10)) as db:
            db.row_factory=sqlite3.Row
            with db:yield db

    def _row(self,account):
        with self.db() as db:
            return db.execute('SELECT * FROM bots WHERE account=?',(account,)).fetchone()

    def _service(self,account,row):
        if account in self.own:
            service=self.own[account]
            if self.started:service.start()
            return service
        if not self.supported:
            return None
        try:
            credential=json.loads(self.cipher(bytes(row['ciphertext']),False).decode('ascii'))
            if credential.get('account')!=account or credential.get('bot_id')!=row['bot_id']:
                return None
            token=credential['token']
            match=TOKEN_PATTERN.fullmatch(token)
            if not match or match.group(1)!=row['bot_id']:
                return None
            if row['bot_id']==self.shared_id:
                return None
            instance=row['instance']
            if not re.fullmatch(r'[a-f0-9]{32}',instance):
                return None
            folder=self.root/instance
            folder.mkdir(mode=0o700,exist_ok=True)
            service=TelegramSubscriptions(folder/'subscriptions.sqlite3',AccountTenant(self.tenants,account),
                                         username=row['username'],api=self.api_factory(token),clock=self.clock)
            if os.name!='nt':service.path.chmod(0o600)
        except Exception:
            logging.warning('ARES could not open a protected personal bot credential.')
            return None
        self.own[account]=service
        if self.started:service.start()
        return service

    def _decorate(self,status,mode):
        return dict(status,own_bot_supported=self.supported,mode=mode)

    def status(self,account):
        with self.lock:
            row=self._row(account)
            if row:
                service=self._service(account,row)
                if service:
                    return self._decorate(service.status(account),'own')
                return self._decorate(dict(configured=False,connected=False,enabled=False,types=[],
                    pending=False,awaiting_confirmation=False,bot_username=row['username'],expires_at=None,
                    error='Personal bot unavailable; remove or restore protected credentials.'),'own')
            status=self.shared.status(account)
            return self._decorate(status,'shared' if status['configured'] else 'none')

    def configure(self,account,payload):
        if not self.supported:
            raise ValueError('Personal bot credential storage is unavailable.')
        username,token=payload.get('username'),payload.get('token')
        if not isinstance(username,str) or not isinstance(token,str):
            raise ValueError('Enter the bot username and BotFather token.')
        username=username.strip().lstrip('@')
        token=token.strip()
        match=TOKEN_PATTERN.fullmatch(token)
        if not USERNAME_PATTERN.fullmatch(username) or not match:
            raise ValueError('Invalid bot username or token format.')
        bot_id=match.group(1)
        with self.lock:
            if self.closed:
                raise ValueError('Telegram service is stopping.')
            if account in self.configuring:
                raise ValueError('Bot verification is already in progress.')
            if self._row(account):
                raise ValueError('Remove the current personal bot first.')
            shared=self.shared.status(account)
            if shared['connected'] or shared['pending']:
                raise ValueError('Disconnect the existing Telegram binding first.')
            if bot_id==self.shared_id or bot_id in self.configuring.values():
                raise ValueError('This bot is unavailable for personal use.')
            with self.db() as db:
                if db.execute('SELECT 1 FROM bots WHERE bot_id=?',(bot_id,)).fetchone():
                    raise ValueError('This bot is unavailable for personal use.')
                if db.execute('SELECT count(*) FROM bots').fetchone()[0]+len(self.configuring)>=20:
                    raise ValueError('Personal bot capacity reached.')
            now=self.clock()
            self.configure_attempts={key:[stamp for stamp in stamps if stamp>now-600]
                                     for key,stamps in self.configure_attempts.items()
                                     if any(stamp>now-600 for stamp in stamps)}
            attempts=self.configure_attempts.setdefault(account,[])
            if len(attempts)>=5:
                raise ValueError('Too many bot verification attempts. Wait 10 minutes.')
            attempts.append(now)
            self.configuring[account]=bot_id
        try:
            try:
                api=self.api_factory(token)
                bot=api.call('getMe',{})
                if (not isinstance(bot,dict) or bot.get('is_bot') is not True or
                        type(bot.get('id')) is not int or str(bot['id'])!=bot_id or
                        not isinstance(bot.get('username'),str) or bot['username'].lower()!=username.lower()):
                    raise ValueError('Invalid bot identity.')
                webhook=api.call('getWebhookInfo',{})
                if not isinstance(webhook,dict) or webhook.get('url')!='':
                    raise ValueError('Cannot use a bot with an existing webhook.')
                encoded=json.dumps({'account':account,'bot_id':bot_id,'token':token},separators=(',',':')).encode('ascii')
                ciphertext=self.cipher(encoded,True)
                if not isinstance(ciphertext,bytes) or not ciphertext or token.encode('ascii') in ciphertext:
                    raise ValueError('Protected credential storage failed.')
            except Exception:
                raise ValueError('Bot verification failed. Check the username, token and that the bot has no webhook.') from None
            with self.lock:
                if self.closed:
                    raise ValueError('Telegram service is stopping.')
                with self.db() as db:
                    try:
                        db.execute('INSERT INTO bots VALUES(?,?,?,?,?)',(account,bot_id,bot['username'],ciphertext,secrets.token_hex(16)))
                    except sqlite3.IntegrityError:
                        raise ValueError('This bot is unavailable for personal use.') from None
                return self.status(account)
        finally:
            with self.lock:
                self.configuring.pop(account,None)

    def _remove(self,account):
        row=self._row(account)
        if row:
            service=self.own.get(account) or self._service(account,row)
            if service:
                service.stop.set()
                service.action(account,'disconnect',{})
                service.close()
                if service.worker and service.worker.is_alive():
                    raise ValueError('Bot is stopping; retry removal shortly.')
                self.own.pop(account,None)
            with self.db() as db:
                db.execute('DELETE FROM bots WHERE account=?',(account,))
        return self.status(account)

    def action(self,account,action,payload):
        if action=='configure':
            return self.configure(account,payload)
        with self.lock:
            if self.closed:
                raise ValueError('Telegram service is stopping.')
            if account in self.configuring:
                raise ValueError('Bot verification is already in progress.')
            if action=='remove_bot':
                return self._remove(account)
            row=self._row(account)
            if row:
                service=self._service(account,row)
                if not service:
                    if action=='disconnect':
                        raise ValueError('Remove the unavailable personal bot instead.')
                    raise ValueError('Personal bot unavailable.')
                return self._decorate(service.action(account,action,payload),'own')
            result=self.shared.action(account,action,payload)
            return self._decorate(result,'shared' if result['configured'] else 'none')

    def reset_cursor(self,account,through_id=None):
        with self.lock:
            row=self._row(account)
            service=self._service(account,row) if row else self.shared
            if service:service.reset_cursor(account,through_id)

    def toggle_watch(self,account,store,address,active,*,active_limit):
        if store is not self.tenants.get(account).store:
            raise ValueError('Invalid account watch.')
        with self.lock:
            row=self._row(account)
            service=self._service(account,row) if row else self.shared
            if not service:
                return store.toggle(address,active,active_limit=active_limit)
            with service.lock:
                previous=store.rows('SELECT active FROM watches WHERE address=?',(address,))
                changed=bool(previous and bool(previous[0]['active'])!=bool(active))
                watermark=service.newest(account) if changed and active else None
                updated=store.toggle(address,active,active_limit=active_limit)
                if updated and changed:
                    service.reset_cursor(account,watermark)
                return updated

    def start(self):
        with self.lock:
            if self.started or self.closed:return
            self.started=True
            with self.db() as db:
                rows=db.execute('SELECT * FROM bots ORDER BY account LIMIT 20').fetchall()
            if self.shared_id and any(row['bot_id']==self.shared_id for row in rows):
                self.shared.configured=False
                logging.warning('ARES shared bot conflicts with a personal bot; both routes are disabled.')
            self.shared.start()
            for row in rows:self._service(row['account'],row)

    def close(self):
        with self.lock:
            self.closed=True
            services=[self.shared,*self.own.values()]
            for service in services:service.stop.set()
        for service in services:service.close()
