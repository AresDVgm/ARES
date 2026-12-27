
from copy import deepcopy
import json
from pathlib import Path
import unittest

from test_web_chain import ACTOR, MINT, OTHER, POOL, WALLET, balance, ix, transaction
from test_chain_last_fixes import TOKEN, transfer
from web_chain import PUMP, PUMP_SWAP, parse_pump


class FullIngestEvidenceTests(unittest.TestCase):
    def cpi_trade(self, kind="buy"):
        pump_ix=ix(PUMP,kind,{2:MINT,6:OTHER,5:WALLET},17)
        pump_ix["stackHeight"]=2
        amount=13
        move=transfer(POOL,WALLET,amount,3) if kind=="buy" else transfer(WALLET,POOL,amount,3)
        tx=transaction([{"programId":ACTOR}],inner=[pump_ix,move])
        tx["meta"]["preTokenBalances"]=[balance(20,owner=OTHER)]
        tx["meta"]["postTokenBalances"]=[balance(33 if kind=="buy" else 7,owner=OTHER)]
        return tx

    def test_cpi_authority_not_fee_payer_and_exact_scope(self):
        for kind in ("buy","sell"):
            event,=parse_pump(self.cpi_trade(kind))
            self.assertEqual((event["kind"],event["wallet"],event["mint"],event["quantity"],event["actor_authority"]),
                             (kind,OTHER,MINT,13,"cpi"))

    def test_cpi_authority_requires_nested_scope_and_parsed_movement(self):
        tx=self.cpi_trade()
        inner=tx["meta"]["innerInstructions"][0]["instructions"]
        inner[0].pop("stackHeight")
        self.assertEqual(parse_pump(tx),[])
        tx=self.cpi_trade()
        tx["meta"]["innerInstructions"][0]["instructions"].pop()
        self.assertEqual(parse_pump(tx),[])
        tx=self.cpi_trade()
        tx["meta"]["postTokenBalances"]=[balance(33,owner=ACTOR)]
        self.assertEqual(parse_pump(tx),[])
        tx=self.cpi_trade()
        tx["meta"]["innerInstructions"][0]["instructions"][1]["parsed"]["info"]["mint"]=OTHER
        self.assertEqual(parse_pump(tx),[])

    def test_outer_nonsigner_and_failed_cpi_not_counted(self):
        tx=self.cpi_trade()
        tx["transaction"]["message"]["instructions"]=[tx["meta"]["innerInstructions"][0]["instructions"][0]]
        tx["meta"]["innerInstructions"]=[]
        self.assertEqual(parse_pump(tx),[])
        tx=self.cpi_trade()
        tx["meta"]["err"]={"InstructionError":[0,"Custom"]}
        self.assertEqual(parse_pump(tx),[])

    def test_cpi_launch_requires_mint_initialization(self):
        create=ix(PUMP,"create_v2",{0:MINT,5:OTHER},16)
        create["stackHeight"]=2
        initialize={"programId":TOKEN,"stackHeight":3,
                    "parsed":{"type":"initializeMint2","info":{"mint":MINT}}}
        tx=transaction([{"programId":ACTOR}],inner=[create,initialize])
        event,=parse_pump(tx)
        self.assertEqual((event["kind"],event["mint"],event["wallet"],event["actor_authority"]),
                         ("launch",MINT,OTHER,"cpi"))
        tx["meta"]["innerInstructions"][0]["instructions"].pop()
        self.assertEqual(parse_pump(tx),[])

    def test_sell_followed_by_zero_balance_account_close(self):
        sell=ix(PUMP,"sell",{2:MINT,6:ACTOR,5:WALLET},17)
        close={"programId":TOKEN,"parsed":{"type":"closeAccount","info":{"account":WALLET,"owner":ACTOR,"destination":ACTOR}}}
        tx=transaction([sell,close],inner=[transfer(WALLET,POOL,13,2)])
        tx["meta"]["preTokenBalances"]=[balance(13)]
        tx["meta"]["postTokenBalances"]=[]
        event,=parse_pump(tx)
        self.assertEqual((event["kind"],event["quantity"]),("sell",13))
        tx["meta"]["postTokenBalances"]=[balance(1)]
        self.assertEqual(parse_pump(tx),[])

    def test_disjoint_trades_same_account_counted_not_double_summed(self):
        buy=ix(PUMP,"buy",{2:MINT,6:ACTOR,5:WALLET},17)
        sell=ix(PUMP,"sell",{2:MINT,6:ACTOR,5:WALLET},17)
        tx=transaction([buy,sell],inner=[transfer(POOL,WALLET,13,2)])
        tx["meta"]["innerInstructions"].append({"index":1,"instructions":[transfer(WALLET,POOL,5,2)]})
        tx["meta"]["preTokenBalances"]=[balance(20)]
        tx["meta"]["postTokenBalances"]=[balance(28)]
        self.assertEqual([(e["kind"],e["quantity"]) for e in parse_pump(tx)],[("buy",13),("sell",5)])
        tx["meta"]["postTokenBalances"]=[balance(29)]
        self.assertEqual(parse_pump(tx),[])

    def test_nested_overlapping_pump_swap_is_not_double_attributed(self):
        buy=ix(PUMP,"buy_v3",{1:MINT,8:ACTOR,9:WALLET},17)
        nested=dict(ix(PUMP_SWAP,"buy",{0:POOL,1:ACTOR,3:MINT,5:WALLET},18),stackHeight=2)
        tx=transaction([buy],inner=[nested,transfer(POOL,WALLET,13,3)])
        tx["meta"]["preTokenBalances"]=[balance(20)]
        tx["meta"]["postTokenBalances"]=[balance(33)]
        self.assertEqual(parse_pump(tx),[])

    def test_version_one_compiled_keys_and_exact_loaded_account(self):
        # The address-table token account is resolved by the loaded-address index.
        buy=ix(PUMP,"buy_exact_sol_in",{2:MINT,6:ACTOR,5:WALLET},17)
        keys=[ACTOR,OTHER,PUMP,TOKEN,MINT,WALLET,POOL]
        ix_compiled={"programIdIndex":2,"accounts":[keys.index(a) for a in buy["accounts"]],"data":buy["data"]}
        tx={"version":1,"transaction":{"message":{"accountKeys":keys[:4],"header":{"numRequiredSignatures":1},
             "instructions":[ix_compiled]}},"meta":{"err":None,"loadedAddresses":{"writable":keys[4:],"readonly":[]},
             "preTokenBalances":[dict(balance(20),accountIndex=5)],"postTokenBalances":[dict(balance(33),accountIndex=5)],
             "innerInstructions":[{"index":0,"instructions":[dict(transfer(POOL,WALLET,13,2),programIdIndex=3)]}]}}
        event,=parse_pump(tx)
        self.assertEqual((event["kind"],event["wallet"],event["mint"],event["quantity"]),("buy",ACTOR,MINT,13))

    def test_unknown_create_v3_stays_unsupported(self):
        tx=transaction([ix(PUMP,"create_v3",{0:MINT,5:ACTOR},16)])
        self.assertEqual(parse_pump(tx),[])

    def test_public_independent_cpi_sell_fixture_when_present(self):
        dataset=Path(__file__).parent/"fixtures"/"independent"
        sig="14bGz756LYLGEZvfapc7DGkGSrjTbtGnXhVzG2fnCWNyuNmaBKRETSzhdA4HwrWqJkzPVagAeBZKTuVKhWyMLH3"
        file=dataset/(sig+".json")
        if not file.exists():
            self.skipTest("Independent public historical dataset not installed")
        tx=json.loads(file.read_text(encoding="utf-8"))
        self.assertEqual(tx["transaction"]["signatures"][0],sig)
        event,=parse_pump(tx)
        self.assertEqual((event["kind"],event["wallet"],event["mint"],event["quantity"],event["decimals"],event["actor_authority"]),
                         ("sell","BwWK17cbHxwWBKZkUYvzxLcNQ1YVyaFezduWbtm2de6s",
                          "E7mYoYgc4Q8CZ2v2XSDbnSiosZXLBXYeuwdExoQ8pump",493043266565,6,"cpi"))

if __name__=="__main__":
    unittest.main()

