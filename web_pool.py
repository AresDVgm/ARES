
"""PumpSwap canonical pool identity and verified pool-creation instructions."""
from functools import lru_cache
import hashlib

from web_chain import (BASE58,PUMP,PUMP_SWAP,SYSTEM,_b58,_context,_discriminator,
                       _pubkey,_scope_end,parse_pump,valid_address)

WSOL='So11111111111111111111111111111111111111112'
_FIELD=2**255-19
_D=(-121665*pow(121666,_FIELD-2,_FIELD))%_FIELD


def _on_curve(raw):
    # Solana PDA derivation rejects decompressible Edwards25519 public keys.
    encoded=int.from_bytes(raw,'little')
    y=encoded&((1<<255)-1)
    if y>=_FIELD:
        return False
    y2=y*y%_FIELD
    denominator=(_D*y2+1)%_FIELD
    if not denominator:
        return False
    x2=(y2-1)*pow(denominator,_FIELD-2,_FIELD)%_FIELD
    return (x2==0 and encoded>>255==0) or pow(x2,(_FIELD-1)//2,_FIELD)==1


def _encode(raw):
    n=int.from_bytes(raw,'big')
    digits=[]
    while n:
        n,remainder=divmod(n,58)
        digits.append(BASE58[remainder])
    return '1'*(len(raw)-len(raw.lstrip(b'\0')))+''.join(reversed(digits))


def _pda(program,*seeds):
    if not valid_address(program) or any(len(seed)>32 for seed in seeds):
        raise ValueError('Invalid PDA seed')
    prefix=b''.join(seeds)
    suffix=_b58(program)+b'ProgramDerivedAddress'
    for bump in range(255,-1,-1):
        digest=hashlib.sha256(prefix+bytes([bump])+suffix).digest()
        if not _on_curve(digest):
            return _encode(digest)
    raise ValueError('No valid PDA bump')


@lru_cache(maxsize=4096)
def pool_authority(mint):
    if not valid_address(mint):
        raise ValueError('Invalid token mint')
    return _pda(PUMP,b'pool-authority',_b58(mint))


@lru_cache(maxsize=4096)
def canonical_pool(mint,quote=WSOL):
    if quote==SYSTEM:
        quote=WSOL
    if not valid_address(quote):
        raise ValueError('Invalid quote mint')
    authority=pool_authority(mint)
    return _pda(PUMP_SWAP,b'pool',b'\0\0',_b58(authority),_b58(mint),_b58(quote))


def _instruction_data(ix):
    try:
        return _b58(ix.get('data',''))
    except (TypeError,ValueError):
        return b''


def verified_pump(tx,events=None):
    """Preserve normal verified parser events; only a real canonical pool creation establishes migration."""
    events=parse_pump(tx) if events is None else events
    if not any(event['kind']=='migration' for event in events):
        return events
    context=_context(tx)
    if context is None:
        return [event for event in events if event['kind']!='migration']
    _,keys,_,instructions=context
    result=[]
    for event in events:
        if event['kind']!='migration':
            result.append(event)
            continue
        ordinal=event.get('ordinal')
        if type(ordinal) is not int or not 0<=ordinal<len(instructions):
            continue
        _,parent=instructions[ordinal]
        raw=_instruction_data(parent)
        parent_accounts=[_pubkey(key,keys) for key in parent.get('accounts',())]
        if raw[:8]==_discriminator('migrate_v2') and len(parent_accounts)>3:
            quote=parent_accounts[3]
        elif raw[:8]==_discriminator('migrate'):
            quote=WSOL
        else:
            continue
        if quote==SYSTEM:
            quote=WSOL
        try:
            authority=pool_authority(event['mint'])
            expected=canonical_pool(event['mint'],quote)
        except (ValueError,TypeError,KeyError):
            continue
        if event.get('pool')!=expected or authority not in keys:
            continue
        # A successful permissionless migrate may be a no-op after graduation. Only the
        # nested PumpSwap create_pool with index 0 and matching authority/mints is proof.
        for outer,child in instructions[ordinal+1:_scope_end(instructions,ordinal)]:
            if outer or _pubkey(child.get('programId',child.get('programIdIndex')),keys)!=PUMP_SWAP:
                continue
            payload=_instruction_data(child)
            if payload[:8]!=_discriminator('create_pool') or len(payload)<10 or payload[8:10]!=b'\0\0':
                continue
            accounts=[_pubkey(key,keys) for key in child.get('accounts',())]
            if len(accounts)>=5 and (accounts[0],accounts[2],accounts[3],accounts[4])==(expected,authority,event['mint'],quote):
                result.append({**event,'pool_verified':True,'quote_mint':quote})
                break
    return result
