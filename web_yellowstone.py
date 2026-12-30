"""Convert confirmed Yellowstone updates and deliver them through one shared subscription."""
from collections import OrderedDict
from pathlib import Path
import logging
import queue
import struct
import sys
import threading
import time

from web_chain import BASE58, SYSTEM, TOKEN_PROGRAMS

ROOT = Path(__file__).resolve().parent
ENDPOINT = 'solana-yellowstone-grpc.publicnode.com:443'


def base58(raw):
    number = int.from_bytes(raw, 'big')
    digits = []
    while number:
        number, remainder = divmod(number, 58)
        digits.append(BASE58[remainder])
    return '1' * (len(raw) - len(raw.lstrip(b'\0'))) + ''.join(reversed(digits))


def _instruction(ix, keys, outer):
    accounts = [keys[index] for index in ix.accounts]
    program = keys[ix.program_id_index]
    raw = bytes(ix.data)
    mapped = {'programId': program, 'accounts': accounts, 'data': base58(raw)}
    if not outer and ix.HasField('stack_height'):
        mapped['stackHeight'] = ix.stack_height
    parsed = None
    if program == SYSTEM and len(raw) == 12 and raw[:4] == b'\x02\0\0\0' and len(accounts) >= 2:
        parsed = ('transfer', dict(source=accounts[0], destination=accounts[1],
                                  lamports=int.from_bytes(raw[4:], 'little')))
    elif program == SYSTEM and len(raw) == 52 and raw[:4] == b'\x00\0\0\0' and len(accounts) >= 2:
        lamports, space = struct.unpack_from('<QQ', raw, 4)
        parsed = ('createAccount', dict(source=accounts[0], newAccount=accounts[1],
                        lamports=lamports, space=space, owner=base58(raw[20:])))
    elif program == SYSTEM and len(raw)>=92 and raw[:4] == b'\x03\0\0\0' and len(accounts)>=2:
        seed_length = struct.unpack_from('<Q', raw, 36)[0]
        if seed_length<=32 and len(raw)==92+seed_length:
            seed=raw[44:44+seed_length].decode('utf-8')
            lamports,space=struct.unpack_from('<QQ',raw,44+seed_length)
            parsed=('createAccountWithSeed',dict(source=accounts[0],newAccount=accounts[1],
                base=base58(raw[4:36]),seed=seed,lamports=lamports,space=space,
                owner=base58(raw[60+seed_length:])))
    elif program == SYSTEM and len(raw)>=52 and raw[:4] == b'\x0b\0\0\0' and len(accounts)>=3:
        lamports,seed_length=struct.unpack_from('<QQ',raw,4)
        if seed_length<=32 and len(raw)==52+seed_length:
            parsed=('transferWithSeed',dict(source=accounts[0],sourceBase=accounts[1],destination=accounts[2],
                lamports=lamports,sourceSeed=raw[20:20+seed_length].decode('utf-8'),
                sourceOwner=base58(raw[20+seed_length:])))
    elif program in TOKEN_PROGRAMS and raw:
        opcode = raw[0]
        if opcode == 3 and len(raw) == 9 and len(accounts) >= 3:
            parsed = ('transfer', dict(source=accounts[0], destination=accounts[1],
                                      amount=str(int.from_bytes(raw[1:9], 'little'))))
        elif opcode == 12 and len(raw) == 10 and len(accounts) >= 4:
            parsed = ('transferChecked', dict(source=accounts[0], mint=accounts[1], destination=accounts[2],
                          tokenAmount={'amount':str(int.from_bytes(raw[1:9], 'little')), 'decimals':raw[9]}))
        elif opcode == 9 and len(raw) == 1 and len(accounts) >= 3:
            parsed = ('closeAccount', {'account': accounts[0], 'destination':accounts[1], 'owner':accounts[2]})
        elif opcode in (0, 20) and len(raw) in (35, 67, 38, 70) and accounts:
            parsed = ('initializeMint' if opcode == 0 else 'initializeMint2', {'mint': accounts[0]})
        elif opcode in (7, 14) and len(raw) in (9, 10) and len(accounts) >= 3:
            parsed = ('mintTo', {'mint':accounts[0], 'account':accounts[1]})
        elif opcode in (8, 15) and len(raw) in (9, 10) and len(accounts) >= 3:
            parsed = ('burn', {'account':accounts[0], 'mint':accounts[1]})
        elif opcode == 17 and len(raw) == 1 and accounts:
            parsed = ('syncNative', {'account':accounts[0]})
        elif opcode == 26 and len(raw) == 19 and raw[1] == 1 and len(accounts) >= 4:
            parsed = ('transferCheckedWithFee', dict(source=accounts[0], mint=accounts[1],
                          destination=accounts[2],tokenAmount={'amount':str(int.from_bytes(raw[2:10], 'little')),
                          'decimals':raw[10]}))
        elif opcode == 1 and len(raw)==1 and len(accounts)>=3:
            parsed=('initializeAccount',dict(account=accounts[0],mint=accounts[1],owner=accounts[2]))
        elif opcode in (16,18) and len(raw)==33 and len(accounts)>=2:
            parsed=('initializeAccount2' if opcode==16 else 'initializeAccount3',
                    dict(account=accounts[0],mint=accounts[1],owner=base58(raw[1:])))
        elif opcode == 22 and accounts:
            parsed=('initializeImmutableOwner',dict(account=accounts[0]))
        elif opcode in (4, 5, 6, 10, 11, 13) and accounts:
            parsed = ('authorityOrApproval', {'account':accounts[0]})
    if parsed:
        mapped['parsed'] = {'type':parsed[0], 'info':parsed[1]}
    return mapped


def _balances(rows, keys):
    converted = []
    for row in rows:
        amount = row.ui_token_amount
        if row.account_index >= len(keys) or not amount.amount.isascii() or not amount.amount.isdigit():
            raise ValueError('Invalid token balance')
        converted.append(dict(accountIndex=row.account_index, mint=row.mint, owner=row.owner,
                              uiTokenAmount=dict(amount=amount.amount, decimals=amount.decimals)))
    return converted


def decode_update(update):
    if update.WhichOneof('update_oneof') != 'transaction':
        return None
    envelope = update.transaction
    tx = envelope.transaction
    if not envelope.HasField('transaction') or not tx.HasField('transaction') or not tx.HasField('meta'):
        return None
    if tx.is_vote or tx.meta.HasField('err') or not tx.transaction.HasField('message'):
        return None
    message, meta = tx.transaction.message, tx.meta
    static = list(message.account_keys)
    all_keys = static + list(meta.loaded_writable_addresses) + list(meta.loaded_readonly_addresses)
    signatures = list(tx.transaction.signatures)
    required = message.header.num_required_signatures
    if (len(tx.signature) != 64 or not signatures or signatures[0] != tx.signature or
            len(signatures) != required or not 1 <= required <= len(static) or
            any(len(sig) != 64 for sig in signatures) or not all_keys or
            any(len(key) != 32 for key in all_keys) or len(set(all_keys)) != len(all_keys) or
            len(meta.pre_balances) != len(all_keys) or len(meta.post_balances) != len(all_keys)):
        return None
    keys = [base58(key) for key in all_keys]
    try:
        outer = [_instruction(ix, keys, True) for ix in message.instructions]
        inner = []
        seen = set()
        for group in meta.inner_instructions:
            if group.index >= len(outer) or group.index in seen:
                return None
            seen.add(group.index)
            inner.append(dict(index=group.index, instructions=[_instruction(ix, keys, False) for ix in group.instructions]))
        decoded = dict(slot=envelope.slot, transactionIndex=tx.index, blockTime=None,
            version=1 if message.HasField('config') else 0 if message.versioned else 'legacy',
            transaction=dict(signatures=[base58(sig) for sig in signatures],
                message=dict(accountKeys=[dict(pubkey=key, signer=i<required) for i,key in enumerate(keys)],
                             instructions=outer)),
            meta=dict(err=None, fee=meta.fee, innerInstructions=inner, preBalances=list(meta.pre_balances),
                postBalances=list(meta.post_balances), logMessages=list(meta.log_messages),
                preTokenBalances=_balances(meta.pre_token_balances, keys),
                postTokenBalances=_balances(meta.post_token_balances, keys)))
    except (ValueError, IndexError, TypeError):
        return None
    return base58(tx.signature), decoded


class YellowstoneFeed:
    def __init__(self, token, addresses, dispatch, *, max_addresses=400, endpoint=ENDPOINT):
        self.token, self.addresses, self.dispatch = token, addresses, dispatch
        self.endpoint=endpoint
        self.max_addresses = max_addresses
        self.stop_event = threading.Event()
        self.thread = None
        self.status = 'configured'
        self.stats = dict(transactions=0, rejected=0, metadata=0, overflow=0, reconnects=0, subscribed=0,address_limit=0)
        self.times = OrderedDict()
        self.pending = OrderedDict()
        self.pending_lock = threading.Lock()
        self.flush_thread = None
        self.stream = None

    def start(self):
        self.flush_thread = threading.Thread(target=self._flush_periodically,name='ares-yellowstone-clock',daemon=True)
        self.flush_thread.start()
        self.thread = threading.Thread(target=self.run, name='ares-yellowstone', daemon=True)
        self.thread.start()

    def close(self):
        self.stop_event.set()
        if self.stream is not None:
            self.stream.cancel()
        if self.thread is not None:
            self.thread.join(timeout=8)
        if self.flush_thread is not None:
            self.flush_thread.join(timeout=2)

    def _addresses(self):
        addresses=tuple(dict.fromkeys(self.addresses()))
        self.stats['address_limit']=max(0,len(addresses)-self.max_addresses)
        return addresses[:self.max_addresses]

    def _requests(self, pb, control, initial, with_meta):
        previous = initial
        def subscription(addresses):
            return pb.SubscribeRequest(commitment=pb.CONFIRMED,
                transactions={'wallets':pb.SubscribeRequestFilterTransactions(vote=False, failed=False, account_include=addresses)} if addresses else {},
                blocks_meta={'clock':pb.SubscribeRequestFilterBlocksMeta()} if addresses and with_meta else {})
        self.stats['subscribed'] = len(previous)
        yield subscription(previous)
        while not self.stop_event.is_set():
            try:
                ping = control.get(timeout=.35)
                yield pb.SubscribeRequest(ping=pb.SubscribeRequestPing(id=ping))
            except queue.Empty:
                pass
            current = self._addresses()
            if set(current) != set(previous):
                previous = current
                self.stats['subscribed'] = len(current)
                yield subscription(current)

    def _deliver(self, signature, tx, received):
        tx = dict(tx, streamReceivedAt=received)
        with self.pending_lock:
            stamp=self.times.get(tx['slot'])
        if stamp is not None:
            tx['blockTime']=stamp
        self.dispatch(signature, tx)

    def _flush_periodically(self):
        # Do not rely on another network update to release a missing block timestamp.
        while not self.stop_event.wait(.1):
            try:
                self._flush(time.time())
            except Exception:
                logging.warning('Yellowstone clock dispatch deferred to RPC recovery.')

    def _flush(self, cutoff):
        ready=[]
        with self.pending_lock:
            for slot,bucket in list(self.pending.items()):
                if slot in self.times or cutoff-bucket[0][2]>=.9:
                    ready.extend(self.pending.pop(slot))
        self._dispatch_ready(sorted(ready,key=lambda row:(row[1]['slot'],row[1]['transactionIndex'])))

    def _dispatch_ready(self, ready):
        for signature,tx,received in ready:
            try:
                self._deliver(signature,tx,received)
            except Exception:
                self.stats['rejected']+=1
                logging.warning('Yellowstone transaction dispatch deferred to RPC recovery.')

    def _remember_time(self, block):
        with self.pending_lock:
            self.times[block.slot]=block.block_time.timestamp
            self.stats['metadata']+=1
            while len(self.times)>1024:
                self.times.popitem(last=False)

    def _queue_transaction(self, signature, tx, received, with_meta):
        ready=[]
        with self.pending_lock:
            if tx['slot'] in self.times or not with_meta:
                ready.append((signature,tx,received))
            else:
                self.pending.setdefault(tx['slot'],[]).append((signature,tx,received))
                if sum(map(len,self.pending.values()))>1024:
                    self.stats['overflow']+=1
                    _,ready=self.pending.popitem(last=False)
        self._dispatch_ready(ready)

    def run(self):
        sys.path[:0] = [str(ROOT/'vendor'),str(ROOT/'generated')]
        try:
            import grpc
            import geyser_pb2 as pb
            import geyser_pb2_grpc as rpc
        except ImportError:
            self.status = 'missing_dependency'
            return
        with_meta = True
        wait = 1
        while not self.stop_event.is_set():
            initial = self._addresses()
            if not initial:
                self.status = 'waiting_for_wallets'
                self.stop_event.wait(.5)
                continue
            channel = grpc.secure_channel(self.endpoint, grpc.ssl_channel_credentials(),
                              options=(('grpc.max_receive_message_length',5*1024*1024),))
            control = queue.Queue(maxsize=32)
            self.status = 'connecting'
            try:
                self.stream = rpc.GeyserStub(channel).Subscribe(self._requests(pb, control, initial, with_meta),
                                        metadata=(('x-token',self.token),), timeout=600)
                for update in self.stream:
                    if self.stop_event.is_set():
                        break
                    if self.status != 'connected':
                        logging.info('Yellowstone confirmed stream connected; RPC recovery remains active.')
                    self.status = 'connected'
                    wait = 1
                    now = time.time()
                    kind = update.WhichOneof('update_oneof')
                    if kind == 'ping':
                        try:
                            control.put_nowait(1)
                        except queue.Full:
                            self.stats['overflow'] += 1
                    elif kind == 'block_meta':
                        block = update.block_meta
                        if block.HasField('block_time') and block.block_time.timestamp > 0:
                            self._remember_time(block)
                    elif kind == 'transaction':
                        decoded = decode_update(update)
                        if decoded is None:
                            self.stats['rejected'] += 1
                        else:
                            signature, tx = decoded
                            self.stats['transactions'] += 1
                            self._queue_transaction(signature,tx,now,with_meta)
                    self._flush(now)
            except grpc.RpcError as exc:
                self.status = 'grpc_' + exc.code().name
                self.stats['reconnects'] += 1
                if with_meta and exc.code() in (grpc.StatusCode.INVALID_ARGUMENT, grpc.StatusCode.PERMISSION_DENIED):
                    with_meta = False
                logging.warning('Yellowstone: %s; RPC recovery remains active.', self.status)
            except Exception:
                self.status = 'stream_error'
                self.stats['reconnects'] += 1
                logging.warning('Yellowstone stream interrupted; RPC recovery remains active.')
            finally:
                self._flush(float('inf'))
                if self.stream is not None:
                    self.stream.cancel()
                self.stream = None
                channel.close()
            self.stop_event.wait(wait)
            wait = min(wait*2, 30)

