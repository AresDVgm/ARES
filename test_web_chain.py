from copy import deepcopy
import unittest

from web_chain import BASE58, PUMP, PUMP_SWAP, SYSTEM, _discriminator
from web_chain import parse_pump, read_transfers, valid_address


def encode(binary):
    number = int.from_bytes(binary, "big")
    chars = ""
    while number:
        number, residue = divmod(number, 58)
        chars = BASE58[residue] + chars
    return "1" * (len(binary) - len(binary.lstrip(b"\0"))) + chars


ACTOR, MINT, WALLET, POOL, OTHER = (encode(bytes([n]) * 32) for n in range(1, 6))


def ix(program, name, positions, count):
    addresses = [OTHER] * count
    for index, address in positions.items():
        addresses[index] = address
    return {"programId": program, "data": encode(_discriminator(name)), "accounts": addresses}


def transaction(instructions, *, inner=()):
    return {
        "transaction": {"message": {
            "accountKeys": [{"pubkey": address, "signer": address == ACTOR}
                            for address in [ACTOR, MINT, WALLET, POOL, OTHER]],
            "instructions": instructions,
        }},
        "meta": {"err": None, "preTokenBalances": [], "postTokenBalances": [],
                 "innerInstructions": [{"index": 0, "instructions": list(inner)}]},
    }


def balance(amount, owner=ACTOR, mint=MINT):
    return {"accountIndex": 2, "mint": mint, "owner": owner,
            "uiTokenAmount": {"amount": str(amount), "decimals": 6}}


class EvidenceTests(unittest.TestCase):
    def test_base58_requires_exact_pubkey_size(self):
        for address in [SYSTEM, ACTOR, MINT, PUMP, PUMP_SWAP]:
            self.assertTrue(valid_address(address))
        for address in [58, "", "1" * 33, "Z" * 44, "0" * 32, " " + MINT]:
            self.assertFalse(valid_address(address))

    def test_direct_transfer_requires_top_level_system_and_signer(self):
        instruction = {"programId": SYSTEM, "parsed": {
            "type": "transfer", "info": {
                "source": ACTOR, "destination": MINT, "lamports": 1_500_000_000,
            },
        }}
        spoof = dict(instruction, programId=OTHER)
        nonsigner = deepcopy(instruction)
        nonsigner["parsed"]["info"]["source"] = WALLET
        tx = transaction([spoof, instruction, nonsigner], inner=[instruction])
        self.assertEqual(read_transfers(tx), [
            {"wallet": ACTOR, "to": MINT, "amount_sol": 1.5, "ordinal": 2},
        ])
        tx["meta"]["err"] = {"InstructionError": [1, "InvalidArgument"]}
        self.assertEqual(read_transfers(tx), [])

    def test_launch_and_migration_distinguish_mint_from_pool(self):
        launch = ix(PUMP, "create_v2", {0: MINT, 5: ACTOR}, 16)
        migration = ix(PUMP, "migrate_v2", {2: MINT, 7: ACTOR, 9: PUMP_SWAP, 10: POOL}, 27)
        spoof = ix(PUMP, "migrate_bonding_curve_creator", {0: MINT, 2: POOL}, 5)
        wrong_program = ix(PUMP, "migrate", {2: MINT, 5: ACTOR, 8: OTHER, 9: POOL}, 25)
        records = parse_pump(transaction([launch, migration, spoof, wrong_program]))
        self.assertEqual([(r["kind"], r["mint"], r["pool"]) for r in records],
                         [("launch", MINT, None), ("migration", MINT, POOL)])

    def test_purchase_requires_amount_change_for_declared_account(self):
        buy = ix(PUMP, "buy_v3", {1: MINT, 8: ACTOR, 9: WALLET}, 17)
        tx = transaction([buy])
        tx["meta"]["preTokenBalances"] = [balance(5)]
        tx["meta"]["postTokenBalances"] = [balance(18)]
        record, = parse_pump(tx)
        self.assertEqual((record["kind"], record["quantity"], record["decimals"], record["amount_sol"]),
                         ("buy", 13, 6, None))
        self.assertEqual(parse_pump(transaction([])), [])
        tx["transaction"]["message"]["instructions"] = [buy, buy]
        self.assertEqual(parse_pump(tx), [])
        tx["transaction"]["message"]["instructions"] = [buy]
        tx["meta"]["postTokenBalances"] = [balance(18, owner=OTHER)]
        self.assertEqual(parse_pump(tx), [])
        tx["meta"]["postTokenBalances"] = [balance(18, mint=OTHER)]
        self.assertEqual(parse_pump(tx), [])

    def test_swap_sell_requires_negative_delta_and_reports_actual_pool(self):
        sell = ix(PUMP_SWAP, "sell_v2", {0: POOL, 1: ACTOR, 3: MINT, 5: WALLET}, 17)
        tx = transaction([{"programId": OTHER}], inner=[sell])
        tx["meta"]["preTokenBalances"] = [balance(90)]
        tx["meta"]["postTokenBalances"] = [balance(40)]
        record, = parse_pump(tx)
        self.assertEqual((record["venue"], record["kind"], record["pool"], record["quantity"]),
                         ("PumpSwap", "sell", POOL, 50))
        tx["meta"]["postTokenBalances"] = [balance(95)]
        self.assertEqual(parse_pump(tx), [])
        tx["meta"]["err"] = {"InstructionError": [0, "ExternalAccountLamportSpend"]}
        self.assertEqual(parse_pump(tx), [])


if __name__ == "__main__":
    unittest.main()
