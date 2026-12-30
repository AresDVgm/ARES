"""Start the local ARES web console without the legacy desktop GUI."""
from __future__ import annotations

import argparse
import base64
import getpass
import hashlib
import hmac
from http import HTTPStatus
from http.cookies import CookieError,SimpleCookie
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import os
from pathlib import Path
import re
import secrets
import threading
import time
from urllib.parse import parse_qs,urlsplit

from web_chain import valid_address
from web_runtime import Monitor,Rpc
from web_store import WatchStore,HistoryChanged,InvestigationNotFound

BASE=Path(__file__).resolve().parent
SYSTEM_USER='admin'
COOKIE='ares_session'
SESSION_SECONDS=8*3600


class PasswordGate:
    def __init__(self,path):
        self.path=Path(path)
        salt,digest=self.path.read_text(encoding='ascii').strip().split(':')
        self.salt,self.digest=bytes.fromhex(salt),bytes.fromhex(digest)
        if len(self.salt)!=16 or len(self.digest)!=32:
            raise ValueError('Invalid password verifier. Set a new local password.')
        self.sessions={}
        self.lock=threading.Lock()
        self.failures=[]

    @staticmethod
    def derive(password,salt):
        return hashlib.scrypt(password.encode('utf-8'),salt=salt,n=2**14,r=8,p=1,dklen=32)

    @classmethod
    def create(cls,path,password):
        if not isinstance(password,str) or not 12<=len(password)<=240:
            raise ValueError('Use a password of 12 to 240 characters.')
        path=Path(path)
        path.parent.mkdir(parents=True,exist_ok=True)
        salt=secrets.token_bytes(16)
        tmp=path.with_name(path.name+'.'+secrets.token_hex(4))
        descriptor=os.open(tmp,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
        with os.fdopen(descriptor,'w',encoding='ascii') as fh:
            fh.write(salt.hex()+':'+cls.derive(password,salt).hex()+'\n')
        os.replace(tmp,path)
        return cls(path)

    def verify(self,username,password):
        now=time.monotonic()
        with self.lock:
            self.failures=[attempt for attempt in self.failures if now-attempt < 30]
            if len(self.failures)>=8:
                return None,'Too many attempts. Wait 30 seconds.'
            self.failures.append(now)
            correct=isinstance(password,str) and len(password)<=240 and hmac.compare_digest(
                self.digest,self.derive(password,self.salt))
            if not (username==SYSTEM_USER and correct):
                return None,'Invalid username or password.'
            self.failures.clear()
            self.sessions={key:expires for key,expires in self.sessions.items() if expires>now}
            if len(self.sessions)>=24:
                self.sessions.pop(next(iter(self.sessions)))
            session=secrets.token_urlsafe(34)
            self.sessions[session]=now+SESSION_SECONDS
            return session,None

    def valid(self,session):
        with self.lock:
            return bool(session and self.sessions.get(session,0)>time.monotonic())

    def revoke(self,session):
        with self.lock:
            self.sessions.pop(session,None)


class WebServer(ThreadingHTTPServer):
    daemon_threads=True

    def __init__(self, address, gate, monitor, page):
        self.gate,self.monitor=gate,monitor
        self.page=Path(page).read_bytes()
        hashes=[]
        for script in re.findall(rb'<script>([\s\S]+?)</script>',self.page):
            hashes.append("'sha256-"+base64.b64encode(hashlib.sha256(script.replace(b'\r\n',b'\n').replace(b'\r',b'\n')).digest()).decode('ascii')+"'")
        self.script_policy=' '.join(hashes) or "'none'"
        super().__init__(address,WebHandler)
        port=self.server_address[1]
        self.host=f'127.0.0.1:{port}'
        self.origin=f'http://{self.host}'
        self.beta=False
        self.registration_enabled=False
        self.saved_limit=30
        self.watch_limit=30
        self.secure_cookie=False

    def session_info(self,session):
        active=self.gate.valid(session)
        return {'authenticated':active,'username':SYSTEM_USER if active else '',
                'registration_enabled':False,'beta':False,'watch_limit':self.watch_limit,'saved_limit':self.saved_limit}

    def resolve(self,session):
        return self.monitor if self.gate.valid(session) else None


class WebHandler(BaseHTTPRequestHandler):
    server_version='ARES-Web'
    sys_version=''

    def setup(self):
        super().setup()
        self.connection.settimeout(30)

    def log_message(self, fmt,*args):
        return

    def auth(self):
        cookies=SimpleCookie()
        try:
            cookies.load(self.headers.get('Cookie',''))
        except (ValueError,CookieError):
            return None
        return cookies[COOKIE].value if COOKIE in cookies else None

    def reply(self,status,body=None,*,html=False,cookie=None):
        data=body if html else json.dumps(body,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()
        self.send_response(status)
        self.send_header('Content-Type','text/html; charset=utf-8' if html else 'application/json; charset=utf-8')
        self.send_header('Content-Length',str(len(data)))
        self.send_header('Cache-Control','no-store')
        self.send_header('X-Content-Type-Options','nosniff')
        self.send_header('X-Frame-Options','DENY')
        self.send_header('Referrer-Policy','no-referrer')
        self.send_header('Content-Security-Policy',
            "default-src 'none'; script-src "+self.server.script_policy+"; style-src 'unsafe-inline'; "
            "connect-src 'self'; img-src 'self' data:; font-src 'self' data:; media-src data:; "
            "base-uri 'none'; frame-ancestors 'none'; form-action 'self'")
        if cookie is not None:
            ttl=SESSION_SECONDS if cookie else 0
            secure='; Secure' if self.server.secure_cookie else ''
            self.send_header('Set-Cookie',f'{COOKIE}={cookie}; HttpOnly; SameSite=Strict; Path=/; Max-Age={ttl}'+secure)
        if self.server.secure_cookie: self.send_header('Strict-Transport-Security','max-age=31536000')
        self.end_headers()
        try:
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError, ConnectionAbortedError):
            # A browser can abandon a pending response when it navigates or reloads.
            return

    def error(self,status,message):
        self.reply(status,{'error':message})

    def check_origin(self,*,mutation=False):
        if self.headers.get('Host')!=self.server.host:
            self.error(HTTPStatus.FORBIDDEN,'Use the local ARES address.')
            return False
        origin=self.headers.get('Origin')
        if (origin is not None and origin!=self.server.origin) or (mutation and self.server.beta and origin!=self.server.origin):
            self.error(HTTPStatus.FORBIDDEN,'Cross-origin request refused.')
            return False
        if mutation and (self.headers.get('X-ARES-UI')!='1' or
                         self.headers.get('Content-Type','').split(';',1)[0].strip()!='application/json'):
            self.error(HTTPStatus.FORBIDDEN,'Send mutations from the ARES interface.')
            return False
        return True

    def do_GET(self):
        if not self.check_origin():
            return
        path=urlsplit(self.path)
        if path.path in ('/','/index.html'):
            self.reply(HTTPStatus.OK,self.server.page,html=True)
            return
        session=self.auth()
        if path.path=='/api/session':
            self.reply(HTTPStatus.OK,self.server.session_info(session))
        elif path.path=='/api/connections' and self.server.beta:
            account=self.server.gate.identity(session)
            if not account:self.error(HTTPStatus.UNAUTHORIZED,'Sign in to ARES.');return
            if not self.server.allow_read(session,'research'):
                self.error(HTTPStatus.TOO_MANY_REQUESTS,'Too many panel requests. Try again shortly.');return
            try:self.reply(HTTPStatus.OK,self.server.tenants.connection_status(account['id']))
            except ValueError as exc:self.error(HTTPStatus.BAD_REQUEST,str(exc))
            except Exception:self.error(HTTPStatus.INTERNAL_SERVER_ERROR,'Personal connections are temporarily unavailable.')
        elif path.path=='/api/telegram' and self.server.beta:
            account=self.server.gate.identity(session)
            if not account:self.error(HTTPStatus.UNAUTHORIZED,'Sign in to ARES.');return
            if not self.server.allow_read(session,'research'):
                self.error(HTTPStatus.TOO_MANY_REQUESTS,'Too many panel requests. Try again shortly.')
                return
            self.reply(HTTPStatus.OK,self.server.personal_telegram.status(account['id']))
        elif path.path in ('/api/investigation','/api/cluster-history','/api/collections','/api/launch-profile'):
            service=self.server.resolve(session)
            if service is None:
                self.error(HTTPStatus.UNAUTHORIZED,'Sign in to ARES.')
                return
            if self.server.beta and not self.server.allow_read(session,'research'):
                self.error(HTTPStatus.TOO_MANY_REQUESTS,'Too many panel requests. Try again shortly.')
                return
            try:
                parameters=parse_qs(path.query,keep_blank_values=True,max_num_fields=4)
                if any(len(values)!=1 for values in parameters.values()):
                    raise ValueError('Invalid query parameters.')
                query={name:values[0] for name,values in parameters.items()}
                if path.path=='/api/investigation':
                    if set(query)!={'address'}:
                        raise ValueError('Enter an investigation address.')
                    outcome=service.store.investigation(query['address'])
                elif path.path=='/api/launch-profile':
                    if set(query)!={'master','mint'}:
                        raise ValueError('Enter a saved master and token mint.')
                    outcome=service.store.launch_profile(query['master'],query['mint'])
                elif path.path=='/api/cluster-history':
                    if not set(query)<={'master','kind','before','limit'} or 'master' not in query:
                        raise ValueError('Invalid history query.')
                    raw_limit=query.get('limit','100')
                    if not re.fullmatch(r'[0-9]{1,3}',raw_limit):
                        raise ValueError('Invalid page size.')
                    outcome=service.store.cluster_history(query['master'],query.get('kind','all'),
                                                         query.get('before'),int(raw_limit))
                else:
                    if query:
                        raise ValueError('Invalid query parameters.')
                    outcome=service.store.collections()
                self.reply(HTTPStatus.OK,outcome)
            except HistoryChanged as exc:
                self.error(HTTPStatus.CONFLICT,str(exc))
            except InvestigationNotFound as exc:
                self.error(HTTPStatus.NOT_FOUND,str(exc))
            except ValueError as exc:
                self.error(HTTPStatus.BAD_REQUEST,str(exc))
            except Exception:
                logging.warning('ARES investigation API request failed.')
                self.error(HTTPStatus.INTERNAL_SERVER_ERROR,'The local ARES service could not complete the request.')
        elif path.path=='/api/state':
            service=self.server.resolve(session)
            if service is None:
                self.error(HTTPStatus.UNAUTHORIZED,'Sign in to ARES.')
                return
            if self.server.beta and not self.server.allow_read(session,'state'):
                self.error(HTTPStatus.TOO_MANY_REQUESTS,'Too many panel requests. Try again shortly.')
                return
            try:
                after=int(parse_qs(path.query).get('after',['0'])[0])
                if not 0<=after<=2**53-1:
                    raise ValueError
            except ValueError:
                self.error(HTTPStatus.BAD_REQUEST,'Invalid cursor.')
                return
            self.reply(HTTPStatus.OK,service.state(after))
        else:
            self.error(HTTPStatus.NOT_FOUND,'Not found.')

    def read_json(self):
        if self.headers.get('Transfer-Encoding'):
            raise ValueError('Invalid request body.')
        try:
            size=int(self.headers.get('Content-Length','0'))
            if not 2<=size<=8192:
                raise ValueError
            payload=json.loads(self.rfile.read(size))
        except (ValueError,UnicodeDecodeError):
            raise ValueError('Invalid request body.') from None
        if not isinstance(payload,dict):
            raise ValueError('Invalid request body.')
        return payload

    def do_POST(self):
        if not self.check_origin(mutation=True):
            return
        path=urlsplit(self.path).path
        if path not in ('/api/login','/api/register') and not self.server.gate.valid(self.auth()):
            self.error(HTTPStatus.UNAUTHORIZED,'Sign in to ARES.')
            return
        try:
            payload=self.read_json()
            outcome=self.route(path,payload)
            if outcome:
                self.reply(HTTPStatus.OK,outcome)
        except InvestigationNotFound as exc:
            self.error(HTTPStatus.NOT_FOUND,str(exc))
        except ValueError as exc:
            self.error(HTTPStatus.BAD_REQUEST,str(exc))
        except Exception:
            logging.warning('ARES API request failed.')
            self.error(HTTPStatus.INTERNAL_SERVER_ERROR,'The local ARES service could not complete the request.')

    def route(self,path,payload):
        if self.server.beta and path not in ('/api/login','/api/register','/api/logout'):
            account=self.server.gate.identity(self.auth())
            if not account:self.error(HTTPStatus.UNAUTHORIZED,'Sign in to ARES.');return None
            if path.startswith('/api/connections/'):
                action=path.rsplit('/',1)[1]
                if action.startswith('save-') and not self.server.allow_lookup(self.auth()):
                    self.error(HTTPStatus.TOO_MANY_REQUESTS,'Too many verification attempts. Try again shortly.');return None
                return self.server.tenants.connection_action(account['id'],action,payload)
            if path.startswith('/api/telegram/'):
                return self._route(path,payload)
            with self.server.tenants.account_lock(account['id']):
                return self._route(path,payload)
        return self._route(path,payload)

    def _route(self,path,payload):
        if path=='/api/login':
            session,error=self.server.gate.verify(payload.get('username'),payload.get('password'))
            if not session:
                self.error(HTTPStatus.TOO_MANY_REQUESTS if error.startswith('Too many') else
                           HTTPStatus.UNAUTHORIZED,error)
            else:
                self.server.gate.revoke(self.auth())
                self.reply(HTTPStatus.OK,self.server.session_info(session),cookie=session)
            return None
        if path=='/api/register':
            if not self.server.registration_enabled:
                self.error(HTTPStatus.FORBIDDEN,'Registration is closed.');return None
            session,error=self.server.gate.register(payload.get('username'),payload.get('password'),payload.get('invite'))
            if not session:
                self.error(HTTPStatus.BAD_REQUEST,error);return None
            self.server.gate.revoke(self.auth())
            self.reply(HTTPStatus.OK,self.server.session_info(session),cookie=session)
            return None
        if path=='/api/logout':
            self.server.gate.revoke(self.auth())
            self.reply(HTTPStatus.OK,{'authenticated':False},cookie='')
            return None
        if path.startswith('/api/telegram/') and self.server.beta:
            account=self.server.gate.identity(self.auth())
            if not account:self.error(HTTPStatus.UNAUTHORIZED,'Sign in to ARES.');return None
            return self.server.personal_telegram.action(account['id'],path.rsplit('/',1)[1],payload)
        service=self.server.resolve(self.auth())
        if service is None:
            self.error(HTTPStatus.UNAUTHORIZED,'Sign in to ARES.');return None
        store=service.store
        if path=='/api/history-control':
            if set(payload)!={'master','action'} or not valid_address(payload.get('master')):
                raise ValueError('Select a saved master wallet.')
            if self.server.beta and not self.server.allow_read(self.auth(),'research'):
                self.error(HTTPStatus.TOO_MANY_REQUESTS,'Too many panel requests. Try again shortly.')
                return None
            return service.history.control(payload['master'],payload['action'])
        if path=='/api/data-management':
            action=payload.get('action')
            if action not in ('logs','alerts','dashboard','wallet') or payload.get('confirm') is not True:
                raise ValueError('Confirm a valid data management action.')
            expected={'action','confirm','master'} if action=='wallet' else {'action','confirm'}
            if set(payload)!=expected:
                raise ValueError('Invalid data management request.')
            if self.server.beta and not self.server.allow_read(self.auth(),'research'):
                self.error(HTTPStatus.TOO_MANY_REQUESTS,'Too many panel requests. Try again shortly.')
                return None
            return service.clear_panel(action,payload.get('master'))
        if path in ('/api/collections/create','/api/collections/add','/api/collections/remove',
                    '/api/collections/delete','/api/collections/rename'):
            return store.collection_action(path.rsplit('/',1)[1],payload)
        if self.server.beta and (path=='/api/holdings' or (path=='/api/check' and payload.get('trace') is True)):
            if not self.server.allow_lookup(self.auth()):
                self.error(HTTPStatus.TOO_MANY_REQUESTS,'Lookup rate limit reached. Try again shortly.');return None
        if path=='/api/holdings':
            master,mint=payload.get('master'),payload.get('mint')
            if not valid_address(master) or not valid_address(mint):
                raise ValueError('Enter valid Solana addresses.')
            return service.holdings(master,mint)
        if path not in ('/api/check','/api/wallets','/api/wallets/start','/api/wallets/stop'):
            self.error(HTTPStatus.NOT_FOUND,'Not found.')
            return None
        address=payload.get('address')
        if not valid_address(address):
            raise ValueError('Enter a valid Solana public address.')
        if path=='/api/check':
            return service.check(address,payload.get('trace') is True)
        if path=='/api/wallets':
            label=payload.get('label','')
            if not isinstance(label,str) or len(label)>48 or any(ord(char)<32 for char in label):
                raise ValueError('The label must be at most 48 characters.')
            if not store.add_watch(address,label.strip() or address[:12],saved_limit=self.server.saved_limit):
                self.error(HTTPStatus.CONFLICT,'This wallet is already on the watchlist.')
                return None
            service.log('Added wallet '+address[:8])
            return {'ok':True}
        active=path.endswith('/start')
        if active and (service.offline or not service.rpc.urls):
            raise ValueError('Live RPC is not available. Configure ARES_RPC_URL or HELIUS_API_KEYS.')
        if self.server.beta:
            account=self.server.gate.identity(self.auth())
            if not account:
                self.error(HTTPStatus.UNAUTHORIZED,'Sign in to ARES.')
                return None
            if hasattr(self.server.personal_telegram,'toggle_watch'):
                changed=self.server.personal_telegram.toggle_watch(account['id'],store,address,active,active_limit=self.server.watch_limit)
            else:
                changed=store.toggle(address,active,active_limit=self.server.watch_limit)
        else:
            changed=store.toggle(address,active,active_limit=self.server.watch_limit)
        if not changed:
            self.error(HTTPStatus.NOT_FOUND,'Wallet not on the watchlist.')
            return None
        if active:
            service.history.ensure(address)
        else:
            service.history.wake.set()
        service.status.pop(address,None)
        service.log(('Started ' if active else 'Paused ')+address[:8])
        return {'ok':True}


def set_password(path):
    print('Local ARES sign-in user: '+SYSTEM_USER)
    password=getpass.getpass('Choose a local password (12+ characters): ')
    if password!=getpass.getpass('Repeat the password: '):
        raise SystemExit('Passwords do not match.')
    return PasswordGate.create(path,password)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port',type=int,default=8766)
    parser.add_argument('--data-dir',type=Path,default=BASE/'web-data')
    parser.add_argument('--offline',action='store_true',help='No chain or Telegram requests')
    parser.add_argument('--telegram',action='store_true',help='Allow delivery using configured Telegram credentials')
    parser.add_argument('--set-password',action='store_true')
    parser.add_argument('--import-legacy',type=Path,help='Import master addresses only, all paused')
    args=parser.parse_args()
    logging.basicConfig(level=logging.INFO,format='%(message)s')
    if not 1024<=args.port<=65535:
        parser.error('Choose an unprivileged port (1024 to 65535).')
    store=WatchStore(args.data_dir/'ares-web.sqlite3')
    if args.import_legacy:
        print(f'Imported {store.import_watches(args.import_legacy,valid_address)} paused master wallets.')
        return
    verifier=args.data_dir/'auth'
    if args.set_password or not verifier.exists():
        gate=set_password(verifier)
        if args.set_password:
            return
    else:
        gate=PasswordGate(verifier)

    override=os.environ.get('ARES_RPC_URL','').strip()
    token=os.environ.get('TELEGRAM_BOT_TOKEN','')
    target=os.environ.get('TELEGRAM_CHANNEL','')
    urls=[]
    if not args.offline:
        if override:
            urls=[override]
        else:
            # Preserve the existing project's Helius configuration and network choice.
            try:
                from config import RPC_URLS
                urls=RPC_URLS
            except ModuleNotFoundError as exc:
                if exc.name!='config':
                    raise
    monitor=Monitor(store,Rpc(urls),offline=args.offline,telegram_token=token,telegram_chat=target,
                    telegram=args.telegram)
    with WebServer(('127.0.0.1',args.port),gate,monitor,BASE/'web.html') as server:
        monitor.start()
        print('ARES: '+server.origin+'  (Ctrl+C to stop)',flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
        finally:
            monitor.close()


if __name__=='__main__':
    main()
