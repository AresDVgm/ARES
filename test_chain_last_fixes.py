
from copy import deepcopy
import unittest

from exchange_registry import load_service_labels
from test_web_chain import ACTOR, MINT, OTHER, POOL, WALLET, balance, ix, transaction
from web_chain import PUMP, parse_pump

TOKEN = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"


def transfer(source, destination, amount, height=None):
    return {"programId": TOKEN, "stackHeight": height, "parsed": {
        "type": "transfer", "info": {
            "source": source, "destination": destination, "amount": str(amount),
        },
    }}


class TradeEvidenceTests(unittest.TestCase):
    def buy(self):
        return ix(PUMP, "buy", {2: MINT, 6: ACTOR, 5: WALLET}, 17)

    def test_scoped_buy_excludes_unrelated_incoming_tokens(self):
        tx = transaction([self.buy(), transfer(OTHER, WALLET, 40)],
                         inner=[transfer(POOL, WALLET, 13, 2)])
        tx["meta"]["preTokenBalances"] = [balance(5)]
        tx["meta"]["postTokenBalances"] = [balance(58)]
        record, = parse_pump(tx)
        self.assertEqual((record["mint"], record["wallet"], record["quantity"]), (MINT, ACTOR, 13))

    def test_buy_then_immediate_transfer_is_not_lost(self):
        tx = transaction([self.buy(), transfer(WALLET, OTHER, 13)],
                         inner=[transfer(POOL, WALLET, 13, 2)])
        tx["meta"]["preTokenBalances"] = tx["meta"]["postTokenBalances"] = [balance(5)]
        record, = parse_pump(tx)
        self.assertEqual(record["quantity"], 13)

    def test_non_trade_transfer_cannot_manufacture_buy(self):
        tx = transaction([self.buy(), transfer(OTHER, WALLET, 13)])
        tx["meta"]["preTokenBalances"] = [balance(5)]
        tx["meta"]["postTokenBalances"] = [balance(18)]
        self.assertEqual(parse_pump(tx), [])

    def test_incomplete_or_wrong_mint_evidence_rejected(self):
        tx = transaction([self.buy()], inner=[transfer(POOL, WALLET, 12, 2)])
        tx["meta"]["preTokenBalances"] = [balance(5)]
        tx["meta"]["postTokenBalances"] = [balance(18)]
        self.assertEqual(parse_pump(tx), [])
        tx["meta"]["postTokenBalances"] = [balance(17, mint=OTHER)]
        self.assertEqual(parse_pump(tx), [])

    def test_nested_sibling_transfer_not_attributed_to_trade(self):
        buy = dict(self.buy(), stackHeight=2)
        tx = transaction([{"programId": OTHER}], inner=[
            buy, transfer(POOL, WALLET, 13, 3), transfer(OTHER, WALLET, 40, 2),
        ])
        tx["meta"]["preTokenBalances"] = [balance(5)]
        tx["meta"]["postTokenBalances"] = [balance(58)]
        record, = parse_pump(tx)
        self.assertEqual(record["quantity"], 13)
        tx["meta"]["innerInstructions"][0]["instructions"].pop(1)
        tx["meta"]["postTokenBalances"] = [balance(45)]
        self.assertEqual(parse_pump(tx), [])

    def test_launch_matches_mint_initialization_and_success(self):
        instruction = ix(PUMP, "create_v2", {0: MINT, 5: ACTOR}, 16)
        initialization = {"programId": TOKEN, "stackHeight": 2, "parsed": {
            "type": "initializeMint2", "info": {"mint": MINT},
        }}
        tx = transaction([instruction], inner=[initialization])
        record, = parse_pump(tx)
        self.assertEqual((record["kind"], record["mint"]), ("launch", MINT))
        malformed = deepcopy(tx)
        malformed["meta"]["innerInstructions"][0]["instructions"][0]["parsed"]["info"]["mint"] = OTHER
        self.assertEqual(parse_pump(malformed), [])
        tx["meta"]["err"] = {"InstructionError": [0, "InvalidArgument"]}
        self.assertEqual(parse_pump(tx), [])

    def test_configured_service_boundary(self):
        from test_registry_helpers import fixture_registry
        fixture_registry(self)
        labels = load_service_labels()
        self.assertEqual(len(labels), 1)
        row = labels["gBxS1f6uyyGPuW5MzGBukidSb71jdsCb5fZaoSzULE5"]
        self.assertEqual(row["category"], "transaction_tip")
        self.assertNotIn(ACTOR, labels)


if __name__ == "__main__":
    unittest.main()

