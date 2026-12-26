
import json
import sqlite3
from contextlib import closing
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from web_chain import PUMP, _discriminator, parse_pump
from web_store import WatchStore
from test_web_chain import ACTOR, MINT, OTHER, encode, ix, transaction
from test_catfi_regression import CREATOR_TX, MASTER, FIXTURES, FUNDING_TX, MINT as CATFI_MINT

def borsh(value):
    return len(value).to_bytes(4, "little") + value

def launch(name, symbol, tail):
    instruction = ix(PUMP, name, {0:MINT, (7 if name=="create" else 5):ACTOR}, 16)
    instruction["data"] = encode(_discriminator(name) + borsh(b"Example") + borsh(symbol) + borsh(b"https://example.invalid") + tail)
    return instruction

class SymbolTests(unittest.TestCase):
    def test_catfi_fixture(self):
        with tempfile.TemporaryDirectory() as folder:
            store=WatchStore(Path(folder)/"replay.db")
            store.add_watch(MASTER,"CATFI")
            for signature in (FUNDING_TX,CREATOR_TX):
                record=json.loads((FIXTURES/(signature+".json")).read_text(encoding="utf-8"))
                tx=record["transaction"]
                evidence=parse_pump(tx)
                if signature==CREATOR_TX:
                    self.assertEqual(next(e["symbol"] for e in evidence if e["kind"]=="launch"),"CatFi")
                stamp={"signature":signature,"slot":tx["slot"],"ts":tx["blockTime"],"tx_index":record["tx_index"]}
                from web_chain import read_transfers
                with patch("web_store.time.time",return_value=stamp["ts"]):
                    store.ingest(MASTER,stamp,read_transfers(tx),evidence,telegram=False)
            self.assertEqual(store.state(0)["tokens"][0]["symbol"],"CatFi")
            self.assertEqual(store.state(0)["tokens"][0]["mint"],CATFI_MINT)
            self.assertEqual(WatchStore(store.path).state(0)["tokens"][0]["symbol"],"CatFi")

    def test_supported_wire_variants(self):
        for name,tail in [("create",b""),("create",b"\1"*32),("create_v2",b"\1"*32+b"\0"),
                          ("create_v2",b"\1"*32+b"\0\1"),("create_v2",b"\1"*32+b"\0\0"+b"\0"*8+b"\1")]:
            with self.subTest(name=name,tail_len=len(tail)):
                self.assertEqual(parse_pump(transaction([launch(name,b"Ticker",tail)]))[0]["symbol"],"Ticker")

    def test_invalid_missing_fields_and_markup(self):
        for symbol in [b"",b"\xff",b"x"*14,b"<img src=x>",b"A B",b"A\n"]:
            self.assertIsNone(parse_pump(transaction([launch("create",symbol,b"")]))[0]["symbol"])
        self.assertIsNone(parse_pump(transaction([launch("create_v2",b"OK",b"\1"*32+b"\2")]))[0]["symbol"])
        self.assertIsNone(parse_pump(transaction([ix(PUMP,"create",{0:MINT,7:ACTOR},16)]))[0]["symbol"])

    def test_migration_and_replay_backfill(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/"legacy.db"
            with closing(sqlite3.connect(path)) as old, old:
                old.execute("CREATE TABLE launches (master TEXT NOT NULL,mint TEXT NOT NULL,creator TEXT NOT NULL,signature TEXT NOT NULL,ts INTEGER NOT NULL,slot INTEGER NOT NULL,ordinal INTEGER NOT NULL,pool TEXT,pool_slot INTEGER,pool_signature TEXT,PRIMARY KEY(master,mint))")
                old.execute("INSERT INTO launches(master,mint,creator,signature,ts,slot,ordinal) VALUES(?,?,?,?,?,?,?)",(ACTOR,MINT,ACTOR,"same",100,2,0))
            store=WatchStore(path)
            store.add_watch(ACTOR,"fixture")
            self.assertIsNone(store.state(0)["tokens"][0]["symbol"])
            evidence=parse_pump(transaction([launch("create",b"OK",b"")]))
            for signature in ("different","same"):
                store.ingest(ACTOR,{"signature":signature,"slot":2,"ts":100,"tx_index":0},[],evidence,telegram=False)
                if signature=="different":
                    self.assertIsNone(store.state(0)["tokens"][0]["symbol"])
            self.assertEqual(store.state(0)["tokens"][0]["symbol"],"OK")
            with store.write() as db:
                db.execute("UPDATE launches SET symbol='<script>'")
            self.assertIsNone(store.state(0)["tokens"][0]["symbol"])

if __name__=="__main__":
    unittest.main()
