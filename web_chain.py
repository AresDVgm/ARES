"""Conservative evidence from successful Solana getTransaction jsonParsed results.

Instruction account positions follow the official pump-public-docs IDLs
(pump.json and pump_amm.json). A match establishes a transaction fact, not
that two wallets have one owner. Pool/mint allowlisting belongs to the caller.
"""
from collections import Counter
import hashlib
import re

BASE58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
SYSTEM = "11111111111111111111111111111111"
PUMP = "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
PUMP_SWAP = "pAMMBay6oceH9fJKBRHGP5D4bD4sWpmSwMn52FMfXEA"


def _b58(value):
    count = 0
    for char in value:
        count = count * 58 + BASE58.index(char)
    prefix = len(value) - len(value.lstrip("1"))
    return b"\0" * prefix + count.to_bytes((count.bit_length() + 7) // 8, "big")


def valid_address(value):
    if not isinstance(value, str) or not 32 <= len(value) <= 44:
        return False
    try:
        return len(_b58(value)) == 32
    except ValueError:
        return False


def _discriminator(name):
    return hashlib.sha256(f"global:{name}".encode()).digest()[:8]


# kind, mint, actor, actor token account, pool, expected PumpSwap program
_PUMP_LAYOUTS = {
    "create": ("launch", 0, 7, None, None, None),
    "create_v2": ("launch", 0, 5, None, None, None),
    "migrate": ("migration", 2, 5, None, 9, 8),
    "migrate_v2": ("migration", 2, 7, None, 10, 9),
}
for names, kind, mint, actor, token in (
    (("buy", "buy_exact_sol_in"), "buy", 2, 6, 5),
    (("sell",), "sell", 2, 6, 5),
    (("buy_v2", "buy_exact_quote_in_v2"), "buy", 1, 13, 14),
    (("sell_v2",), "sell", 1, 13, 14),
    (("buy_v3", "buy_exact_quote_in_v3"), "buy", 1, 8, 9),
    (("sell_v3",), "sell", 1, 8, 9),
):
    for name in names:
        _PUMP_LAYOUTS[name] = (kind, mint, actor, token, None, None)
_SWAP_LAYOUTS = {
    **{name: ("buy", 3, 1, 5, 0, None) for name in (
        "buy", "buy_v2", "buy_exact_quote_in", "buy_exact_quote_in_v2"
    )},
    **{name: ("sell", 3, 1, 5, 0, None) for name in ("sell", "sell_v2")},
}
_LAYOUTS = {
    program: {_discriminator(name): layout for name, layout in names.items()}
    for program, names in ((PUMP, _PUMP_LAYOUTS), (PUMP_SWAP, _SWAP_LAYOUTS))
}


def _context(tx):
    meta = tx.get("meta")
    if not isinstance(meta, dict) or "err" not in meta or meta["err"] is not None:
        return None
    envelope = tx.get("transaction") or {}
    message = envelope.get("message") or {}
    key_rows = message.get("accountKeys") or []
    keys = [row.get("pubkey") if isinstance(row, dict) else row for row in key_rows]
    signers = {
        row.get("pubkey") for row in key_rows if isinstance(row, dict) and row.get("signer") is True
    }
    if key_rows and all(isinstance(row, str) for row in key_rows):
        count = (message.get("header") or {}).get("numRequiredSignatures")
        if type(count) is int and 0 <= count <= len(keys):
            signers = set(keys[:count])
        loaded = meta.get("loadedAddresses") or {}
        keys.extend((loaded.get("writable") or []) + (loaded.get("readonly") or []))
    inner_by_index = {
        group.get("index"): group.get("instructions") or []
        for group in meta.get("innerInstructions") or []
    }
    ordered = []
    for index, instruction in enumerate(message.get("instructions") or []):
        ordered.append((True, instruction))
        ordered.extend((False, inner) for inner in inner_by_index.get(index, ()))
    return meta, keys, signers, ordered


def _pubkey(raw, keys):
    if type(raw) is int:
        return keys[raw] if 0 <= raw < len(keys) else None
    return raw if isinstance(raw, str) else None


def read_transfers(tx):
    context = _context(tx)
    if context is None:
        return []
    _, keys, signers, instructions = context
    evidence = []
    for ordinal, (is_outer, ix) in enumerate(instructions):
        if not is_outer or _pubkey(ix.get("programId", ix.get("programIdIndex")), keys) != SYSTEM:
            continue
        parsed = ix.get("parsed") or {}
        if parsed.get("type") not in {"transfer", "transferWithSeed"}:
            continue
        fields = parsed.get("info") or {}
        sender, recipient = fields.get("source"), fields.get("destination")
        lamports = fields.get("lamports")
        if (type(lamports) is int and 0 < lamports < 2**64 and sender != recipient
                and valid_address(sender) and sender in signers and valid_address(recipient)):
            evidence.append({
                "wallet": sender, "to": recipient, "amount_sol": lamports / 1e9,
                "ordinal": ordinal,
            })
    return evidence


def _balance(meta, side, index, mint, owner):
    entries = [row for row in meta.get(f"{side}TokenBalances") or []
               if row.get("accountIndex") == index]
    if not entries:
        return 0, None
    if len(entries) != 1:
        return None
    row = entries[0]
    if row.get("mint") != mint or row.get("owner") != owner:
        return None
    value = row.get("uiTokenAmount") or {}
    raw, decimals = value.get("amount"), value.get("decimals")
    if (not isinstance(raw, str) or not raw.isascii() or not raw.isdigit()
            or len(raw) > 20 or type(decimals) is not int or not 0 <= decimals <= 255):
        return None
    amount = int(raw)
    return (amount, decimals) if amount < 2**64 else None


def _trade_delta(meta, keys, token_account, mint, wallet, kind):
    if ("preTokenBalances" not in meta or "postTokenBalances" not in meta
            or keys.count(token_account) != 1 or not valid_address(token_account)):
        return None
    index = keys.index(token_account)
    before = _balance(meta, "pre", index, mint, wallet)
    after = _balance(meta, "post", index, mint, wallet)
    if before is None or after is None:
        return None
    decimals = after[1] if after[1] is not None else before[1]
    if decimals is None or (before[1] is not None and after[1] not in (None, before[1])):
        return None
    delta = after[0] - before[0]
    if (kind == "buy" and delta <= 0) or (kind == "sell" and delta >= 0):
        return None
    return abs(delta), decimals


def valid_symbol(symbol):
    # Tickers are untrusted display text. Restrict to a conservative, non-markup alphabet.
    return isinstance(symbol, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._$-]{0,12}", symbol) is not None


def _launch_symbol(payload):
    discriminator = payload[:8]
    if discriminator not in {_discriminator("create"), _discriminator("create_v2")}:
        return None
    offset = 8
    values = []
    # The first three Borsh arguments are name, symbol and URI in both layouts.
    for maximum in (32, 13, 200):
        if len(payload) - offset < 4:
            return None
        size = int.from_bytes(payload[offset:offset + 4], "little")
        offset += 4
        if size > maximum or size > len(payload) - offset:
            return None
        try:
            values.append(payload[offset:offset + size].decode("utf-8", errors="strict"))
        except UnicodeDecodeError:
            return None
        offset += size
    tail = payload[offset:]
    if discriminator == _discriminator("create"):
        # Historical legacy payloads precede the creator argument.
        if len(tail) not in (0, 32):
            return None
    else:
        # Creator + mayhem boolean; later optional cashback, fee and holder-reward arguments.
        if len(tail) not in (33, 34, 42, 43) or tail[32] not in (0, 1):
            return None
        if len(tail) >= 34 and tail[33] not in (0, 1):
            return None
        if len(tail) == 43 and tail[42] not in (0, 1):
            return None
    return values[1] if valid_symbol(values[1]) else None


def parse_pump(tx):
    context = _context(tx)
    if context is None:
        return []
    meta, keys, signers, instructions = context
    candidates = []
    for ordinal, (_, ix) in enumerate(instructions):
        program = _pubkey(ix.get("programId", ix.get("programIdIndex")), keys)
        encoded = ix.get("data")
        if program not in _LAYOUTS or not isinstance(encoded, str) or not 8 <= len(encoded) <= 2080:
            continue
        try:
            payload = _b58(encoded)
        except ValueError:
            continue
        layout = _LAYOUTS[program].get(payload[:8])
        if layout is None:
            continue
        kind, mint_idx, actor_idx, token_idx, pool_idx, program_idx = layout
        accounts = [_pubkey(raw, keys) for raw in ix.get("accounts") or []]
        if len(accounts) <= max(index for index in layout[1:] if index is not None):
            continue
        mint, actor = accounts[mint_idx], accounts[actor_idx]
        pool = accounts[pool_idx] if pool_idx is not None else None
        token = accounts[token_idx] if token_idx is not None else None
        if not valid_address(mint) or not valid_address(actor) or actor not in signers:
            continue
        if pool_idx is not None and not valid_address(pool):
            continue
        if program_idx is not None and accounts[program_idx] != PUMP_SWAP:
            continue
        symbol = _launch_symbol(payload) if kind == "launch" and program == PUMP else None
        candidates.append((kind, mint, actor, program, pool, token, ordinal, symbol))

    counts = Counter(token for _, _, _, _, _, token, _, _ in candidates if token is not None)
    matched = []
    for kind, mint, actor, program, pool, token, ordinal, symbol in candidates:
        quantity = decimals = None
        if kind in {"buy", "sell"}:
            if counts[token] != 1:
                continue
            delta = _trade_delta(meta, keys, token, mint, actor, kind)
            if delta is None:
                continue
            quantity, decimals = delta
        matched.append({
            "kind": kind, "mint": mint, "wallet": actor,
            "venue": "pump.fun" if program == PUMP else "PumpSwap",
            "pool": pool, "quantity": quantity, "decimals": decimals,
            "amount_sol": None, "ordinal": ordinal,
            **({"symbol": symbol} if kind == "launch" else {}),
        })
    return matched
