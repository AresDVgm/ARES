"""Validated operator-reviewed exchange labels; no network calls or address inference."""
import json
import os
from datetime import date
from pathlib import Path
from urllib.parse import urlsplit
from web_chain import valid_address


def load_exchange_labels(path=None):
    if path is None:
        path=os.environ.get('ARES_CEX_LABELS_FILE') or Path(__file__).with_name('exchange_wallets.json')
    file=Path(path)
    if not file.is_file():
        raise ValueError('Required CEX label registry is missing.')
    payload=json.loads(file.read_text(encoding='utf-8-sig'))
    if payload.get('network')!='solana-mainnet' or not isinstance(payload.get('addresses'),list):
        raise ValueError('Invalid Solana exchange label registry.')
    labels={}
    for row in payload['addresses']:
        addr=row.get('address')
        if not valid_address(addr) or row.get('category')!='cex' or addr in labels:
            raise ValueError('Invalid or duplicate exchange wallet.')
        exchange,label,source,checked=(row.get(k) for k in ('exchange','label','source','checked_at'))
        if not all(isinstance(v,str) and v.strip() and len(v)<=300 for v in (exchange,label,source,checked)):
            raise ValueError('Exchange label needs name, role, source, and verification date.')
        url=urlsplit(source)
        if url.scheme!='https' or not url.netloc or url.username or url.password:
            raise ValueError('Exchange label source must be a public HTTPS reference.')
        date.fromisoformat(checked)
        labels[addr]={'exchange':exchange,'label':label,'source':source,'checked_at':checked,'category':'cex'}
    return labels


def load_service_labels():
    file=Path(os.environ.get('ARES_SERVICE_LABELS_FILE') or Path(__file__).with_name('service_wallets.json'))
    payload=json.loads(file.read_text(encoding='utf-8-sig'))
    if payload.get('network')!='solana-mainnet' or not isinstance(payload.get('addresses'),list):
        raise ValueError('Invalid service registry.')
    labels={}
    for row in payload['addresses']:
        addr=row.get('address')
        if not valid_address(addr) or addr in labels or row.get('category')!='transaction_tip':
            raise ValueError('Invalid service address.')
        name,source,checked=(row.get(k) for k in ('name','source','checked_at'))
        if not all(isinstance(v,str) and v.strip() and len(v)<=300 for v in (name,source,checked)):
            raise ValueError('Incomplete service label.')
        url=urlsplit(source)
        if url.scheme!='https' or not url.netloc or url.username or url.password:
            raise ValueError('Invalid service source.')
        date.fromisoformat(checked)
        labels[addr]=dict(row)
    return labels
