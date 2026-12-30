
"""Encrypted, account-bound credentials for allowlisted Solana providers."""
from contextlib import closing, contextmanager
import json
import os
from pathlib import Path
import queue
import re
import sqlite3
import sys
import threading
from urllib.parse import parse_qsl, urlsplit

from web_runtime import Rpc
from yellowstone_credentials import _crypt, valid_token

MAINNET_GENESIS='5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d'
PUBLICNODE_STREAM='solana-yellowstone-grpc.publicnode.com:443'
HELIUS_HOSTS={'mainnet.helius-rpc.com','rpc.helius.xyz','mainnet.global.z2.helius-rpc.com'}
KEY=re.compile(r'[A-Za-z0-9_-]{12,256}')
QUICKNODE_HOST=re.compile(r'[a-z0-9](?:[a-z0-9-]{0,62})[.]solana(?:-mainnet)?[.]quiknode[.]pro')
QUICKNODE_MAINNET=re.compile(r'[a-z0-9](?:[a-z0-9-]{0,62})[.]solana-mainnet[.]quiknode[.]pro')
HELIUS_STREAM=re.compile(r'laserstream-mainnet-[a-z]{3}[.]helius-rpc[.]com')


def connection_cipher():
    if os.name=='nt':
        return _crypt
    try:
        from cryptography.fernet import Fernet
        fernet=Fernet(os.environ.get('ARES_CONNECTION_MASTER_KEY','').encode('ascii'))
    except (ImportError,ValueError,UnicodeError):
        return None
    return lambda raw,protect:fernet.encrypt(raw) if protect else fernet.decrypt(raw)


def _endpoint(value,*,stream=False):
    if not isinstance(value,str) or not 1<=len(value)<=2048 or any(ord(c)<33 or ord(c)>126 for c in value):
        raise ValueError('Enter an approved Mainnet endpoint.')
    try:
        parsed=urlsplit(('https://'+value) if stream and '://' not in value else value)
        host=parsed.hostname
        if parsed.scheme!='https' or not host or parsed.netloc not in (host,host+':443') or parsed.username or parsed.password or parsed.fragment:
            raise ValueError
        if stream and (parsed.path not in ('','/') or parsed.query):
            raise ValueError
        return parsed,host
    except ValueError:
        raise ValueError('Enter an approved HTTPS Mainnet endpoint.') from None


def normalize_rpc(payload):
    if not isinstance(payload,dict) or set(payload)!={'provider','endpoint','rate'}:
        raise ValueError('Enter the provider, credential and request rate.')
    provider,endpoint,rate=payload['provider'],payload['endpoint'],payload['rate']
    if type(rate) is not int or rate not in (1,2,4,6):
        raise ValueError('Choose 1, 2, 4 or 6 requests per second.')
    if provider=='helius' and isinstance(endpoint,str) and KEY.fullmatch(endpoint):
        endpoint='https://mainnet.helius-rpc.com/?api-key='+endpoint
    parsed,host=_endpoint(endpoint)
    if provider=='helius' and host in HELIUS_HOSTS and parsed.path in ('','/'):
        try:
            pairs=parse_qsl(parsed.query,strict_parsing=True,max_num_fields=1)
        except ValueError:
            pairs=[]
        if len(pairs)!=1 or pairs[0][0]!='api-key' or not KEY.fullmatch(pairs[0][1]):
            raise ValueError('Enter a Helius API key or Mainnet RPC URL.')
        endpoint='https://'+host+'/?api-key='+pairs[0][1]
    elif provider=='quicknode' and QUICKNODE_HOST.fullmatch(host) and not parsed.query and KEY.fullmatch(parsed.path.strip('/')):
        endpoint='https://'+host+'/'+parsed.path.strip('/')+'/'
    elif provider=='alchemy' and host=='solana-mainnet.g.alchemy.com' and not parsed.query and parsed.path.startswith('/v2/') and KEY.fullmatch(parsed.path[4:]):
        endpoint='https://'+host+parsed.path
    else:
        raise ValueError('Use a supported Helius, QuickNode or Alchemy Mainnet endpoint.')
    return dict(provider=provider,endpoint=endpoint,rate=rate)


def normalize_stream(payload):
    if not isinstance(payload,dict) or set(payload)!={'provider','endpoint','token'}:
        raise ValueError('Enter the stream provider, endpoint and token.')
    provider,endpoint,token=payload['provider'],payload['endpoint'],payload['token']
    if not valid_token(token) or len(token)<8:
        raise ValueError('Enter the stream API token without spaces.')
    if provider=='publicnode' and endpoint in ('',PUBLICNODE_STREAM,'https://'+PUBLICNODE_STREAM):
        return dict(provider=provider,endpoint=PUBLICNODE_STREAM,token=token)
    _,host=_endpoint(endpoint,stream=True)
    if (provider=='helius' and HELIUS_STREAM.fullmatch(host)) or (provider=='quicknode' and QUICKNODE_MAINNET.fullmatch(host)):
        return dict(provider=provider,endpoint=host+':443',token=token)
    raise ValueError('Use the approved PublicNode, Helius LaserStream or QuickNode Mainnet endpoint.')


def verify_rpc(config):
    rpc=Rpc([config['endpoint']],interval=1/config['rate'])
    try:
        genesis=rpc.call('getGenesisHash',[])
        slot=rpc.call('getSlot',[{'commitment':'confirmed'}])
        if genesis!=MAINNET_GENESIS or type(slot) is not int or slot<=0:
            raise ValueError
    except Exception:
        raise ValueError('RPC verification failed. Check the Mainnet credential and provider access.') from None


def verify_stream(config):
    # A confirmed slot subscription proves stream permission without sending any wallet addresses.
    try:
        root=Path(__file__).resolve().parent
        for path in (str(root/'vendor'),str(root/'generated')):
            if path not in sys.path:sys.path.insert(0,path)
        import grpc
        import geyser_pb2 as pb
        import geyser_pb2_grpc as rpc
        control=queue.Queue(maxsize=4)
        stopped=threading.Event()
        def requests():
            yield pb.SubscribeRequest(commitment=pb.CONFIRMED,slots={'probe':pb.SubscribeRequestFilterSlots(filter_by_commitment=True)})
            while not stopped.is_set():
                try:yield pb.SubscribeRequest(ping=pb.SubscribeRequestPing(id=control.get(timeout=.25)))
                except queue.Empty:continue
        channel=grpc.secure_channel(config['endpoint'],grpc.ssl_channel_credentials(),
                                    options=(('grpc.max_receive_message_length',1024*1024),('grpc.enable_http_proxy',0)))
        stream=None
        try:
            stream=rpc.GeyserStub(channel).Subscribe(requests(),metadata=(('x-token',config['token']),),timeout=7)
            for update in stream:
                kind=update.WhichOneof('update_oneof')
                if kind=='slot' and update.slot.slot>0:
                    return
                if kind=='ping':
                    try:control.put_nowait(1)
                    except queue.Full:continue
            raise ValueError
        finally:
            stopped.set()
            if stream is not None:stream.cancel()
            channel.close()
    except Exception:
        raise ValueError('Stream verification failed. Check the endpoint, token and subscription access.') from None


class CredentialUnavailable(RuntimeError):
    pass


class PersonalConnections:
    def __init__(self,path,offline=False):
        self.path=Path(path)
        self.cipher=connection_cipher()
        self.offline=offline
        self.lock=threading.RLock()
        with self.db() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS connections(
              account TEXT NOT NULL,kind TEXT NOT NULL,provider TEXT NOT NULL,ciphertext BLOB NOT NULL,
              PRIMARY KEY(account,kind))""")
        if os.name!='nt':self.path.chmod(0o600)

    @contextmanager
    def db(self):
        with closing(sqlite3.connect(self.path,timeout=10)) as db:
            db.row_factory=sqlite3.Row
            with db:yield db

    @property
    def available(self):
        return bool(self.cipher and not self.offline)

    def sealed(self,account,kind):
        with self.db() as db:
            row=db.execute('SELECT provider,ciphertext FROM connections WHERE account=? AND kind=?',(account,kind)).fetchone()
            return (row['provider'],bytes(row['ciphertext'])) if row else None

    def load(self,account,kind):
        row=self.sealed(account,kind)
        if row is None:return None
        try:
            if not self.cipher:raise ValueError
            protected=json.loads(self.cipher(row[1],False).decode('ascii'))
            if protected['account']!=account or protected['kind']!=kind or protected['configuration']['provider']!=row[0]:
                raise ValueError
            parse=normalize_rpc if kind=='rpc' else normalize_stream
            return parse(protected['configuration'])
        except Exception:
            raise CredentialUnavailable('Protected connection is unavailable; remove or restore it.') from None

    def verify(self,kind,payload):
        if not self.available:raise ValueError('Personal connection storage or live verification is unavailable.')
        config=(normalize_rpc if kind=='rpc' else normalize_stream)(payload)
        (verify_rpc if kind=='rpc' else verify_stream)(config)
        return config

    def seal(self,account,kind,config):
        if not self.cipher:raise ValueError('Protected connection storage is unavailable.')
        try:
            raw=json.dumps(dict(account=account,kind=kind,configuration=config),separators=(',',':'),ensure_ascii=True).encode('ascii')
            return config['provider'],self.cipher(raw,True)
        except Exception:
            raise ValueError('Could not protect this credential.') from None

    def replace(self,account,kind,row,*,check_capacity=True):
        with self.lock,self.db() as db:
            db.execute('BEGIN IMMEDIATE')
            if row:
                if check_capacity and not db.execute('SELECT 1 FROM connections WHERE account=? AND kind=?',(account,kind)).fetchone():
                    if db.execute('SELECT count(*) FROM connections WHERE kind=?',(kind,)).fetchone()[0]>=20:
                        raise ValueError('Personal connection capacity reached.')
                db.execute('INSERT INTO connections VALUES(?,?,?,?) ON CONFLICT(account,kind) DO UPDATE SET provider=excluded.provider,ciphertext=excluded.ciphertext',(account,kind,*row))
            else:
                db.execute('DELETE FROM connections WHERE account=? AND kind=?',(account,kind))
