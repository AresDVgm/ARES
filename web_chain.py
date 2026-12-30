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
TOKEN_PROGRAMS = {"TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA",
                  "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"}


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


NATIVE_MINT = "So11111111111111111111111111111111111111112"
NATIVE_TOKEN = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
COMPUTE_BUDGET = "ComputeBudget111111111111111111111111111111"
ASSOCIATED_TOKEN = "ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL"


def _address58(binary):
    number = int.from_bytes(binary, "big")
    chars = []
    while number:
        number, residue = divmod(number, 58)
        chars.append(BASE58[residue])
    return "1" * (len(binary) - len(binary.lstrip(b"\0"))) + "".join(reversed(chars))


def _native_instruction(ix, keys):
    program = _pubkey(ix.get("programId", ix.get("programIdIndex")), keys)
    parsed = ix.get("parsed")
    parsed = parsed if isinstance(parsed, dict) else {}
    fields = parsed.get("info")
    fields = fields if isinstance(fields, dict) else {}
    kind = parsed.get("type")
    if program not in {SYSTEM, NATIVE_TOKEN}:
        return program, kind, fields
    # Yellowstone retains compiled data even when its parsed token fields are partial.
    raw58 = ix.get("data")
    if not isinstance(raw58, str) or not raw58 or len(raw58) > 256:
        return program, kind, fields
    try:
        raw = _b58(raw58)
    except ValueError:
        return program, kind, fields
    accounts = [_pubkey(account, keys) for account in ix.get("accounts") or []]
    if program == SYSTEM and len(accounts) >= 2:
        tag = int.from_bytes(raw[:4], "little")
        if tag == 2 and len(raw) == 12:
            return program, "transfer", dict(source=accounts[0], destination=accounts[1],
                                             lamports=int.from_bytes(raw[4:], "little"))
        if tag == 0 and len(raw) == 52:
            return program, "createAccount", dict(source=accounts[0], newAccount=accounts[1],
                lamports=int.from_bytes(raw[4:12], "little"), space=int.from_bytes(raw[12:20], "little"),
                owner=_address58(raw[20:]))
        if tag == 3 and len(raw) >= 92:
            seed_size = int.from_bytes(raw[36:44], "little")
            end = 44 + seed_size
            if seed_size <= 32 and len(raw) == end + 48:
                base = _address58(raw[4:36])
                if base == accounts[0] or len(accounts) >= 3 and base == accounts[2]:
                    try:
                        seed = raw[44:end].decode("utf-8")
                    except UnicodeDecodeError:
                        return program, kind, fields
                    return program, "createAccountWithSeed", dict(source=accounts[0], newAccount=accounts[1],
                        base=base, seed=seed, lamports=int.from_bytes(raw[end:end+8], "little"),
                        space=int.from_bytes(raw[end+8:end+16], "little"), owner=_address58(raw[end+16:]))
    if program == NATIVE_TOKEN and accounts:
        if raw == b"\x11":
            return program, "syncNative", dict(account=accounts[0])
        if raw == b"\x01" and len(accounts) >= 3:
            return program, "initializeAccount", dict(account=accounts[0], mint=accounts[1], owner=accounts[2])
        if len(accounts) >= 2 and len(raw) == 33 and raw[0] in (16, 18):
            return program, "initializeAccount", dict(account=accounts[0], mint=accounts[1], owner=_address58(raw[1:]))
        if raw == b"\x09" and len(accounts) == 3:
            return program, "closeAccount", dict(account=accounts[0], destination=accounts[1], owner=accounts[2])
    return program, kind, fields


def _signed_transfer(fields, signers):
    sender, recipient = fields.get("source"), fields.get("destination")
    lamports = fields.get("lamports")
    if (type(lamports) is int and 0 < lamports < 2**64 and sender != recipient
            and valid_address(sender) and sender in signers and valid_address(recipient)):
        return sender, recipient, lamports
    return None


def _native_balances(meta, keys, signers):
    before, after, fee = meta.get("preBalances"), meta.get("postBalances"), meta.get("fee")
    if (not keys or len(set(keys)) != len(keys) or keys[0] not in signers
            or not isinstance(before, list) or not isinstance(after, list)
            or len(before) != len(keys) or len(after) != len(keys)
            or type(fee) is not int or fee < 0
            or any(type(n) is not int or not 0 <= n < 2**64 for n in before + after)):
        return None
    if sum(before) - sum(after) != fee:
        return None
    return dict(zip(keys, before)), dict(zip(keys, after)), fee


def _temporary_payments(meta, keys, signers, instructions):
    balances = _native_balances(meta, keys, signers)
    if balances is None:
        return None
    before, after, fee = balances
    # An SPL trade, rent deposit, or existing token account is not a wallet funding leg.
    if meta.get("preTokenBalances") or meta.get("postTokenBalances"):
        return None
    if "preTokenBalances" not in meta or "postTokenBalances" not in meta:
        return None
    transfers, accounts = [], {}
    has_extension = False
    programs = {_pubkey(ix.get("programId", ix.get("programIdIndex")), keys) for _, ix in instructions}
    if programs & {PUMP, PUMP_SWAP}:
        return None
    for ordinal, (is_outer, ix) in enumerate(instructions):
        program, kind, fields = _native_instruction(ix, keys)
        if program == COMPUTE_BUDGET:
            continue
        if program == SYSTEM and kind in {"transfer", "transferWithSeed"}:
            transfer = _signed_transfer(fields, signers)
            if transfer is None:
                return None
            transfers.append((ordinal, transfer))
            has_extension |= not is_outer
            continue
        if program == SYSTEM and kind in {"createAccount", "createAccountWithSeed"}:
            account, sender, lamports = (fields.get(k) for k in ("newAccount", "source", "lamports"))
            base = fields.get("base") if kind == "createAccountWithSeed" else account
            if (not valid_address(account) or account == sender or account in accounts or sender not in signers
                    or base not in signers or before.get(account) != 0 or after.get(account) != 0
                    or fields.get("owner") != NATIVE_TOKEN or fields.get("space") != 165
                    or type(lamports) is not int or not 0 < lamports < 2**64):
                return None
            if kind == "createAccountWithSeed":
                seed = fields.get("seed")
                if not isinstance(seed, str) or not valid_address(base):
                    return None
                try:
                    seed_bytes = seed.encode("utf-8")
                except UnicodeEncodeError:
                    return None
                if len(seed_bytes) > 32 or _address58(hashlib.sha256(_b58(base) + seed_bytes + _b58(NATIVE_TOKEN)).digest()) != account:
                    return None
            accounts[account] = [ordinal, sender, None, lamports, None, None]
            continue
        if program == NATIVE_TOKEN and kind in {"initializeAccount", "initializeAccount2", "initializeAccount3"}:
            account = fields.get("account")
            lifecycle = accounts.get(account)
            owner = fields.get("owner")
            if (lifecycle is None or lifecycle[4] is not None or lifecycle[5] is not None
                    or fields.get("mint") != NATIVE_MINT or owner not in signers):
                return None
            lifecycle[2] = owner
            lifecycle[4] = ordinal
            continue
        if program == NATIVE_TOKEN and kind == "syncNative":
            lifecycle = accounts.get(fields.get("account"))
            if lifecycle is None or lifecycle[4] is None or lifecycle[5] is not None:
                return None
            continue
        if program == NATIVE_TOKEN and kind == "closeAccount":
            lifecycle = accounts.get(fields.get("account"))
            recipient = fields.get("destination")
            if (lifecycle is None or lifecycle[4] is None or lifecycle[5] is not None
                    or fields.get("owner") != lifecycle[2] or not valid_address(recipient)):
                return None
            lifecycle[5] = (ordinal, recipient)
            continue
        # A wrapper may invoke a System payment by CPI; no unexplained inner instruction is accepted.
        if (is_outer and valid_address(program) and program not in {SYSTEM, ASSOCIATED_TOKEN, *TOKEN_PROGRAMS}
                and ordinal+1 < len(instructions) and not instructions[ordinal+1][0]):
            continue
        return None
    collapsed = []
    remaining = []
    for ordinal, (sender, recipient, lamports) in transfers:
        if sender in accounts:
            return None
        if recipient in accounts:
            lifecycle = accounts[recipient]
            if lifecycle[5] is None or not lifecycle[0] < ordinal < lifecycle[5][0] or sender != lifecycle[1]:
                return None
            lifecycle[3] += lamports
        else:
            remaining.append((ordinal, (sender, recipient, lamports)))
    for account, (created, sender, authority, lamports, initialized, closed) in accounts.items():
        if closed is None or initialized is None or closed[1] in accounts or closed[1] in programs:
            return None
        if closed[1] != sender:
            collapsed.append((closed[0], (sender, closed[1], lamports)))
    if not accounts and not has_extension:
        return None
    expected = Counter({keys[0]: -fee})
    for ordinal, (sender, recipient, lamports) in remaining + collapsed:
        if sender not in before or recipient not in before or recipient in programs or lamports >= 2**64:
            return None
        expected[sender] -= lamports
        expected[recipient] += lamports
    if any(after[key] - before[key] != expected[key] for key in keys):
        return None
    return sorted(remaining + collapsed)


def _transfer_record(ordinal, transfer):
    sender, recipient, lamports = transfer
    return dict(wallet=sender, to=recipient, amount_sol=lamports / 1e9, ordinal=ordinal)


def _token_accounts(meta, keys, decoded):
    accounts = {_pubkey(row.get("accountIndex"), keys)
                for side in ("preTokenBalances", "postTokenBalances") for row in meta.get(side) or []
                if isinstance(row, dict)}
    for _, _, program, kind, fields in decoded:
        if program == SYSTEM and kind in {"createAccount", "createAccountWithSeed"} and fields.get("owner") in TOKEN_PROGRAMS:
            accounts.add(fields.get("newAccount"))
        elif program in TOKEN_PROGRAMS and kind in {"initializeAccount", "initializeAccount2", "initializeAccount3", "syncNative", "closeAccount"}:
            accounts.add(fields.get("account"))
        elif program == ASSOCIATED_TOKEN and kind in {"create", "createIdempotent"}:
            accounts.add(fields.get("account"))
    accounts.discard(None)
    return accounts


def read_transfers(tx):
    context = _context(tx)
    if context is None:
        return []
    meta, keys, signers, instructions = context
    extended = _temporary_payments(meta, keys, signers, instructions)
    if extended is not None:
        return [dict(_transfer_record(ordinal, transfer), lamports=transfer[2]) for ordinal, transfer in extended]
    decoded = [(ordinal, is_outer, *_native_instruction(ix, keys))
               for ordinal, (is_outer, ix) in enumerate(instructions)]
    token_accounts = _token_accounts(meta, keys, decoded)
    evidence = []
    for ordinal, is_outer, program, kind, fields in decoded:
        if is_outer and program == SYSTEM and kind in {"transfer", "transferWithSeed"}:
            transfer = _signed_transfer(fields, signers)
            # Keep raw rent/wrap deposits out of the wallet graph if a complete
            # lifecycle could not be reconciled. The destination is a token account.
            if transfer is not None and transfer[1] not in token_accounts:
                evidence.append(_transfer_record(ordinal, transfer))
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


def _trade_delta(meta, keys, token_account, mint, wallet):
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
    return after[0] - before[0], decimals



def _scope_end(instructions, ordinal):
    is_outer, instruction = instructions[ordinal]
    height = instruction.get("stackHeight")
    if not is_outer and type(height) is not int:
        return ordinal + 1
    for position in range(ordinal + 1, len(instructions)):
        outer, nested = instructions[position]
        depth = nested.get("stackHeight")
        if outer or (not is_outer and (type(depth) is not int or depth <= height)):
            return position
    return len(instructions)


def _token_mutation(ix, keys, token, mint):
    if _pubkey(ix.get("programId", ix.get("programIdIndex")), keys) not in TOKEN_PROGRAMS:
        return None
    parsed = ix.get("parsed")
    if not isinstance(parsed, dict):
        # Compiled token instructions that touch the traded account are ambiguous.
        return ("unknown", None) if token in [_pubkey(a, keys) for a in ix.get("accounts") or []] else None
    fields = parsed.get("info") or {}
    kind = parsed.get("type")
    if kind in {"transfer", "transferChecked", "transferCheckedWithFee"}:
        direction = int(fields.get("destination") == token) - int(fields.get("source") == token)
        if not direction:
            return None
        if fields.get("mint") is not None and fields["mint"] != mint:
            return "unknown", None
        raw = fields.get("amount", (fields.get("tokenAmount") or {}).get("amount"))
        if not isinstance(raw, str) or not raw.isascii() or not raw.isdigit() or len(raw) > 20:
            return "unknown", None
        amount = int(raw)
        if amount >= 2**64:
            return "unknown", None
        return "transfer", direction * amount
    if kind == "closeAccount" and fields.get("account") == token:
        return "close", 0
    if kind in {"mintTo", "mintToChecked", "burn", "burnChecked", "syncNative"}:
        if fields.get("account") == token or fields.get("destination") == token:
            return "unknown", None
    return None


def _trade_scope_quantity(instructions, keys, ordinal, token, mint, signed_delta, kind,
                          *, require_scoped=False, allow_close=False):
    end = _scope_end(instructions, ordinal)
    transfers = []
    scoped = []
    for position, (_, ix) in enumerate(instructions):
        change = _token_mutation(ix, keys, token, mint)
        if change is None:
            continue
        if change[0] == "close" and allow_close and position >= end:
            # Successful SPL account closure after the trade contributes no tokens.
            continue
        if change[0] != "transfer":
            return None
        transfers.append(change[1])
        if ordinal < position < end:
            scoped.append(change[1])
    if require_scoped and not scoped:
        return None
    if transfers:
        # External transfers may occur in the same transaction. Attribute only
        # movements beneath the actual trade, and reconcile the entire account.
        if not scoped or sum(transfers) != signed_delta:
            return None
        signed_delta = sum(scoped)
    if (kind == "buy" and signed_delta <= 0) or (kind == "sell" and signed_delta >= 0):
        return None
    return abs(signed_delta)


def _launch_mint_matches(instructions, keys, ordinal, mint, *, require_initialize=False):
    verified = set()
    for _, ix in instructions[ordinal + 1:_scope_end(instructions, ordinal)]:
        if _pubkey(ix.get("programId", ix.get("programIdIndex")), keys) not in TOKEN_PROGRAMS:
            continue
        parsed = ix.get("parsed") or {}
        if parsed.get("type") in {"initializeMint", "initializeMint2"}:
            verified.add((parsed.get("info") or {}).get("mint"))
    return mint in verified if require_initialize else not verified or mint in verified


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



def _has_cpi_scope(instructions, ordinal):
    is_outer, instruction = instructions[ordinal]
    height = instruction.get("stackHeight")
    if is_outer or type(height) is not int or height < 2:
        return False
    expected = height - 1
    for outer, candidate in reversed(instructions[:ordinal]):
        if outer:
            return expected == 1
        depth = candidate.get("stackHeight")
        if type(depth) is not int or depth < 2:
            return False
        if depth == expected:
            expected -= 1
        elif depth < expected:
            return False
    return False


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
        if not valid_address(mint) or not valid_address(actor):
            continue
        is_cpi_authority = actor not in signers
        if is_cpi_authority and (kind == "migration" or not _has_cpi_scope(instructions, ordinal)):
            continue
        if pool_idx is not None and not valid_address(pool):
            continue
        if program_idx is not None and accounts[program_idx] != PUMP_SWAP:
            continue
        if kind == "launch" and not _launch_mint_matches(instructions, keys, ordinal, mint,
                                                        require_initialize=is_cpi_authority):
            continue
        symbol = _launch_symbol(payload) if kind == "launch" and program == PUMP else None
        candidates.append((kind, mint, actor, program, pool, token, ordinal, symbol, is_cpi_authority))

    counts = Counter(token for _, _, _, _, _, token, _, _, _ in candidates if token is not None)
    overlapping = set()
    for token, count in counts.items():
        if count < 2:
            continue
        ordinals = sorted(c[6] for c in candidates if c[5] == token)
        if any(_scope_end(instructions, earlier) > later for earlier, later in zip(ordinals, ordinals[1:])):
            overlapping.add(token)
    matched = []
    for kind, mint, actor, program, pool, token, ordinal, symbol, is_cpi_authority in candidates:
        quantity = decimals = None
        if kind in {"buy", "sell"}:
            if token in overlapping:
                # A V3 parent may call PumpSwap; overlapping scopes cannot be counted twice.
                continue
            delta = _trade_delta(meta, keys, token, mint, actor)
            if delta is None:
                continue
            signed_delta, decimals = delta
            token_index = keys.index(token)
            has_post_balance = any(row.get("accountIndex") == token_index
                                   for row in meta.get("postTokenBalances") or [])
            quantity = _trade_scope_quantity(instructions, keys, ordinal, token, mint, signed_delta, kind,
                                             require_scoped=is_cpi_authority or counts[token]>1,
                                             allow_close=not has_post_balance)
            if quantity is None:
                continue
        matched.append({
            "kind": kind, "mint": mint, "wallet": actor,
            "venue": "pump.fun" if program == PUMP else "PumpSwap",
            "pool": pool, "quantity": quantity, "decimals": decimals,
            "amount_sol": None, "ordinal": ordinal,
            **({"symbol": symbol} if kind == "launch" else {}),
            **({"actor_authority": "cpi"} if is_cpi_authority else {}),
        })
    return matched
