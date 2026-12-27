"""Interactive local Helius key setup; never print credentials."""
import getpass
import json
import os
import re
import sys
from urllib.parse import urlsplit, parse_qs
from pathlib import Path


def normalize_key(value):
    value=value.strip()
    if value.startswith(('https://','wss://')):
        parsed=urlsplit(value)
        if parsed.hostname not in ('mainnet.helius-rpc.com','mainnet.global.z2.helius-rpc.com','rpc.helius.xyz','solana-mainnet.helius-rpc.com'):
            raise ValueError('Not a Helius mainnet RPC URL')
        value=parse_qs(parsed.query).get('api-key',[''])[0]
    if not re.fullmatch(r'[A-Za-z0-9_-]{16,128}',value):
        raise ValueError('Enter an API key or Helius Mainnet RPC URL')
    return value


def save_keys(path,keys):
    if len(keys) not in (1,2) or len(set(keys))!=len(keys) or any(not re.fullmatch(r'[A-Za-z0-9_-]{16,128}',key) for key in keys):
        raise ValueError('Enter one or two distinct valid Helius API keys.')
    path.parent.mkdir(parents=True,exist_ok=True)
    import tempfile
    fd,target=tempfile.mkstemp(prefix='rpc-',suffix='.tmp',dir=path.parent)
    try:
        with os.fdopen(fd,'w',encoding='utf-8') as file:json.dump({'helius_api_keys':keys},file)
        os.replace(target,path)
    finally:
        if os.path.exists(target):os.unlink(target)


def main():
    if not sys.stdin.isatty():
        print('Run interactively in PowerShell so key input is hidden.');return 2
    path=Path(os.environ.get('LOCALAPPDATA') or Path.home()/'.config')/'ARES'/'rpc.json'
    if path.exists() and input('Replace existing local RPC settings? [y/N] ').strip().lower()!='y':return 1
    while True:
        try:
            keys=[normalize_key(getpass.getpass('Helius API key or full Mainnet RPC URL (hidden): '))]
            if '--single' not in sys.argv:
                keys.append(normalize_key(getpass.getpass('Helius API key 2 (hidden): ')))
            save_keys(path,keys)
            break
        except ValueError:
            print('Invalid format. Try again with the API key or full HTTPS Helius RPC URL.')
        except OSError:
            print('Could not write private local settings. No keys shown.')
            input('Press Enter to close.')
            return 2
    print(f'Saved {len(keys)} key(s) in local ARES settings. Restart ARES to activate; PublicNode remains reserve.')
    input('Success. Press Enter to close.')
    return 0


if __name__=='__main__':raise SystemExit(main())
