import hashlib
import json
import os
import unittest
from copy import deepcopy
from pathlib import Path

from web_chain import (NATIVE_MINT, NATIVE_TOKEN, PUMP, SYSTEM, _address58, _b58,
                       parse_pump, read_transfers)

PAYER, AUTHORITY, DESTINATION, WRAPPER, OTHER = [_address58(bytes([n]) * 32) for n in range(1, 6)]
SEED = "escrow"
TEMPORARY = _address58(hashlib.sha256(_b58(AUTHORITY) + SEED.encode() + _b58(NATIVE_TOKEN)).digest())
LAMPORTS = 2_500_000_123
FEE = 10_000


def parsed(program, kind, **fields):
    return {"programId": program, "parsed": {"type": kind, "info": fields}}


def transfer(sender, recipient, lamports):
    return parsed(SYSTEM, "transfer", source=sender, destination=recipient, lamports=lamports)


def transaction(instructions, inner=(), *, before=None, after=None):
    keys = [PAYER, AUTHORITY, DESTINATION, TEMPORARY, WRAPPER, OTHER, SYSTEM, NATIVE_TOKEN, NATIVE_MINT]
    return {"transaction": {"message": {
        "instructions": instructions,
        "accountKeys": [dict(pubkey=address, signer=address in (PAYER, AUTHORITY)) for address in keys],
    }}, "meta": {"err": None, "fee": FEE, "preBalances": before or [LAMPORTS+FEE,0,0,0,0,0,1,1,1],
        "postBalances": after or [0,0,LAMPORTS,0,0,0,1,1,1],
        "preTokenBalances": [], "postTokenBalances": [],
        "innerInstructions": [{"index": 0, "instructions": list(inner)}]}}


def lifecycle():
    return [parsed(SYSTEM, "createAccountWithSeed", source=PAYER, newAccount=TEMPORARY,
        base=AUTHORITY, seed=SEED, owner=NATIVE_TOKEN, space=165, lamports=LAMPORTS),
        parsed(NATIVE_TOKEN, "initializeAccount", account=TEMPORARY, owner=AUTHORITY, mint=NATIVE_MINT),
        parsed(NATIVE_TOKEN, "closeAccount", account=TEMPORARY, owner=AUTHORITY, destination=DESTINATION)]


def expected(ordinal, lamports=LAMPORTS):
    return dict(wallet=PAYER, to=DESTINATION, amount_sol=lamports/1e9, ordinal=ordinal, lamports=lamports)


class NativePaymentsTests(unittest.TestCase):
    def test_seeded_wsol_closed_to_recipient(self):
        self.assertEqual(read_transfers(transaction(lifecycle())), [expected(2)])

    def test_compiled_lifecycle_from_stream(self):
        seed = SEED.encode()
        raw = (b"\x03\0\0\0" + _b58(AUTHORITY) + len(seed).to_bytes(8,"little") + seed
            + LAMPORTS.to_bytes(8,"little") + (165).to_bytes(8,"little") + _b58(NATIVE_TOKEN))
        instructions = [dict(programId=SYSTEM, accounts=[PAYER,TEMPORARY,AUTHORITY], data=_address58(raw)),
            dict(programId=NATIVE_TOKEN, accounts=[TEMPORARY,NATIVE_MINT], data=_address58(b"\x12"+_b58(AUTHORITY))),
            dict(programId=NATIVE_TOKEN, accounts=[TEMPORARY,DESTINATION,AUTHORITY], data=_address58(b"\x09"))]
        self.assertEqual(read_transfers(transaction(instructions)), [expected(2)])

    def test_cpi_transfer_matches_fee_and_balances(self):
        tx=transaction([dict(programId=WRAPPER)], [transfer(PAYER, DESTINATION, LAMPORTS)])
        self.assertEqual(read_transfers(tx), [expected(1)])
        tx["meta"]["postBalances"][2] -= 1
        tx["meta"]["postBalances"][5] += 1
        self.assertEqual(read_transfers(tx), [])

    def test_wrapped_cpi_lifecycle(self):
        self.assertEqual(read_transfers(transaction([dict(programId=WRAPPER)], lifecycle())), [expected(3)])

    def test_close_moves_entire_deposit_once(self):
        instructions=lifecycle()
        instructions[0]["parsed"]["info"]["lamports"] -= 100
        instructions.insert(2, transfer(PAYER,TEMPORARY,100))
        instructions.insert(3,parsed(NATIVE_TOKEN,"syncNative",account=TEMPORARY))
        self.assertEqual(read_transfers(transaction(instructions)),[expected(4)])

    def test_unreconciled_deposit_does_not_link_temporary_account(self):
        instructions=lifecycle()
        instructions[0]["parsed"]["info"]["lamports"]-=100
        instructions.insert(2,transfer(PAYER,TEMPORARY,100))
        tx=transaction(instructions)
        tx["meta"]["postBalances"][2]-=1
        tx["meta"]["postBalances"][5]+=1
        self.assertEqual(read_transfers(tx),[])

    def test_direct_transfer_to_existing_token_account_is_not_wallet_edge(self):
        tx=transaction([transfer(PAYER,DESTINATION,LAMPORTS)])
        tx["meta"]["postTokenBalances"]=[{"accountIndex":2}]
        self.assertEqual(read_transfers(tx),[])

    def test_self_return_is_not_a_funding_edge(self):
        instructions=lifecycle()
        instructions[-1]["parsed"]["info"]["destination"]=PAYER
        self.assertEqual(read_transfers(transaction(instructions,after=[LAMPORTS,0,0,0,0,0,1,1,1])),[])

    def test_plain_new_account_authority_can_be_separate_signer(self):
        instructions=lifecycle()
        instructions[0]=parsed(SYSTEM,"createAccount",source=PAYER,newAccount=TEMPORARY,owner=NATIVE_TOKEN,
            space=165,lamports=LAMPORTS)
        tx=transaction(instructions)
        tx["transaction"]["message"]["accountKeys"][3]["signer"]=True
        self.assertEqual(read_transfers(tx),[expected(2)])

    def test_ambiguous_or_unreconciled_lifecycle_produces_no_edge(self):
        for reason, mutate in (
            ("non-native mint", lambda t:t["transaction"]["message"]["instructions"][1]["parsed"]["info"].update(mint=OTHER)),
            ("wrong close authority", lambda t:t["transaction"]["message"]["instructions"][2]["parsed"]["info"].update(owner=PAYER)),
            ("wrong seed", lambda t:t["transaction"]["message"]["instructions"][0]["parsed"]["info"].update(seed="different")),
            ("missing fee", lambda t:t["meta"].pop("fee")),
            ("unclosed account", lambda t:t["transaction"]["message"]["instructions"].pop()),
            ("persistent account", lambda t:t["meta"]["postBalances"].__setitem__(3,1)),
            ("existing account", lambda t:t["meta"]["preBalances"].__setitem__(3,1)),
            ("wrong recipient balance", lambda t:t["meta"]["postBalances"].__setitem__(2,LAMPORTS-1)),
            ("unsigned payer", lambda t:t["transaction"]["message"]["accountKeys"][0].update(signer=False)),
            ("unsigned authority", lambda t:t["transaction"]["message"]["accountKeys"][1].update(signer=False)),
            ("unexpected token activity", lambda t:t["meta"]["postTokenBalances"].append({"accountIndex":5})),
            ("unknown instruction", lambda t:t["transaction"]["message"]["instructions"].insert(2,dict(programId=OTHER))),
            ("failed transaction", lambda t:t["meta"].update(err={"InstructionError":[1,"InvalidArgument"]})),
        ):
            with self.subTest(reason=reason):
                tx=transaction(lifecycle())
                mutate(tx)
                self.assertEqual(read_transfers(tx),[])

    def test_pump_inner_transfers_do_not_become_wallet_funding(self):
        tx=transaction([dict(programId=PUMP)], [transfer(PAYER,DESTINATION,LAMPORTS)])
        self.assertEqual(read_transfers(tx),[])

    def test_fee_and_rent_accounts_are_not_edges(self):
        ix=parsed(SYSTEM,"createAccount",source=PAYER,newAccount=DESTINATION,owner=NATIVE_TOKEN,
                  space=165,lamports=LAMPORTS)
        self.assertEqual(read_transfers(transaction([ix])),[])

    def test_unrelated_outer_transfer_keeps_original_contract(self):
        tx=transaction([transfer(PAYER,DESTINATION,LAMPORTS)])
        self.assertEqual(read_transfers(tx),[dict(wallet=PAYER,to=DESTINATION,amount_sol=LAMPORTS/1e9,ordinal=0)])


def compiled_lifecycle(tx):
    tx=deepcopy(tx)
    compiled=[]
    for ix in tx["transaction"]["message"]["instructions"]:
        fields=ix.get("parsed",{}).get("info",{})
        kind=ix.get("parsed",{}).get("type")
        if kind=="createAccountWithSeed":
            seed=fields["seed"].encode()
            raw=(b"\x03\0\0\0"+_b58(fields["base"])+len(seed).to_bytes(8,"little")+seed
                +fields["lamports"].to_bytes(8,"little")+fields["space"].to_bytes(8,"little")+_b58(fields["owner"]))
            accounts=[fields["source"],fields["newAccount"],fields["base"]]
        elif kind=="initializeAccount":
            raw=b"\x01"
            accounts=[fields["account"],fields["mint"],fields["owner"],fields["rentSysvar"]]
        elif kind=="closeAccount":
            raw=b"\x09"
            accounts=[fields["account"],fields["destination"],fields["owner"]]
        else:
            compiled.append(ix)
            continue
        compiled.append(dict(programId=ix["programId"],accounts=accounts,data=_address58(raw)))
    tx["transaction"]["message"]["instructions"]=compiled
    return tx


@unittest.skipUnless(os.environ.get("ARES_CHAIN_SAMPLE_DIR"),"Set ARES_CHAIN_SAMPLE_DIR to replay archived public transactions")
class ArchiveTests(unittest.TestCase):
    def test_real_pumpchan_funding_and_other_parser_results(self):
        root=Path(os.environ["ARES_CHAIN_SAMPLE_DIR"])
        rows=json.loads((root/"case_parser_results.json").read_text(encoding="utf-8-sig"))
        total=0
        recipients=set()
        count=0
        tested=0
        for row in rows:
            if not row.get("success"):
                continue
            path=root/"chain_samples"/(row["signature"]+".json")
            if not path.is_file():
                continue
            tx=json.loads(path.read_text(encoding="utf-8-sig"))
            observed=read_transfers(tx)
            self.assertEqual(parse_pump(tx),row["pump"],row["label"])
            prelaunch_payment = row["label"].startswith("pumpchan_prelaunch_") and 1 <= int(row["label"].rsplit("_",1)[-1]) <= 24
            if prelaunch_payment or row["label"]=="pumpchan_funding":
                changes=row["native_balance_changes"]
                sender,recipient=changes
                self.assertLess(sender["lamports"],0)
                self.assertGreater(recipient["lamports"],0)
                lamports=recipient["lamports"]
                self.assertEqual(-sender["lamports"],lamports+tx["meta"]["fee"])
                record,=observed
                self.assertEqual(read_transfers(compiled_lifecycle(tx)),observed,row["label"])
                self.assertEqual((record["wallet"],record["to"],record["lamports"]),
                    (sender["address"],recipient["address"],lamports))
                if prelaunch_payment:
                    total+=lamports
                    recipients.add(record["to"])
                    count+=1
                else:
                    self.assertEqual(lamports,9_164_832_999)
            elif row["label"]=="vida_early_buy":
                # Both former edges wrapped the trader's own SOL for a purchase.
                balances=tx["meta"]["preTokenBalances"]+tx["meta"]["postTokenBalances"]
                keys=tx["transaction"]["message"]["accountKeys"]
                former=row["read_transfers"]
                self.assertEqual(sum(r["amount_sol"] for r in former),10991.0)
                for r in former:
                    self.assertTrue(any(keys[b["accountIndex"]]["pubkey"]==r["to"]
                        and b["mint"]==NATIVE_MINT and b["owner"]==r["wallet"] for b in balances))
                self.assertEqual(observed,[])
            else:
                self.assertEqual(observed,row["read_transfers"],row["label"])
            tested+=1
        self.assertEqual((count,len(recipients),total,tested),(24,24,177_248_642_720,61))


if __name__ == "__main__":
    unittest.main()
