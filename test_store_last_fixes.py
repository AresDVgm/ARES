import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from web_store import WatchStore

class LastStoreTests(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store=WatchStore(Path(self.temp.name)/"test.sqlite")
        self.master="master"
        self.store.add_watch(self.master,"Last")
        self.base=int(time.time())-120
        self.slot=0

    def transfer(self,sender,recipient,amount=1,offset=0):
        self.slot+=1
        self.store.ingest(self.master,{"slot":self.slot,"signature":f"sig{self.slot}",
            "tx_index":0,"ts":self.base+offset},
            [{"wallet":sender,"to":recipient,"amount_sol":amount,"ordinal":0}],[])
    
    def test_incoming_exact_amount_no_inferred_link(self):
        with patch("web_store.time.time",return_value=self.base+20):
            self.transfer("unknown",self.master,29.999995,0)
        events=self.store.state(0)["events"]
        self.assertEqual(len(events),1)
        self.assertEqual((events[0]["amount_sol"],events[0]["flow_role"],events[0]["confidence"]),
                         (29.999995,"inbound","unknown"))
        self.assertEqual(events[0]["detected_at"],self.base+20)
        self.assertEqual(self.store.known_wallets(self.master),[self.master])
        self.assertEqual(self.store.rows("SELECT * FROM distribution_queue"),[])
        self.transfer("unknown","unrelated",1,5)
        self.assertEqual(len(self.store.state(0)["events"]),1)

    def test_last_relay_legs_are_not_double_counted(self):
        self.transfer(self.master,"actual-funder",2,0)
        self.store.flush_distributions(now=self.base+20)
        amounts=(.011562727,.012580385,.992632841)
        for i,amount in enumerate(amounts):
            self.transfer("actual-funder",f"relay{i}",amount,25+i)
            self.transfer(f"relay{i}",f"leaf{i}",amount,26+i)
        self.store.flush_distributions(now=self.base+45)
        alerts=self.store.rows("SELECT * FROM signals WHERE kind='distribution'")
        self.assertEqual(len(alerts),1)
        self.assertEqual((alerts[0]["wallet"],alerts[0]["amount_sol"],alerts[0]["recipient_count"],
                          alerts[0]["transfer_count"],alerts[0]["confidence"]),
                         ("actual-funder",1.016775953,3,3,"weak"))
        self.assertEqual(self.store.flush_distributions(now=self.base+60),0)

    def test_return_is_recorded_without_expanding(self):
        self.transfer(self.master,"relay",2)
        self.transfer("relay",self.master,1.499995,4)
        events=self.store.state(0)["events"]
        self.assertEqual(events[0]["flow_role"],"return")
        self.assertEqual(self.store.known_wallets(self.master),[self.master,"relay"])

    def test_temporal_ancestor_required(self):
        with self.store.write() as db:
            db.execute("INSERT INTO links(master,address,parent,depth,signature,slot,tx_index,ordinal) VALUES(?,?,?,?,?,?,?,?)",
                       (self.master,"relay",self.master,1,"later",20,0,0))
            db.execute("INSERT INTO links(master,address,parent,depth,signature,slot,tx_index,ordinal) VALUES(?,?,?,?,?,?,?,?)",
                       (self.master,"leaf","relay",2,"earlier",10,0,0))
            self.assertIsNone(self.store.known(db,self.master,"leaf",
                             {"slot":30,"signature":"lookup","tx_index":0,"ordinal":0}))
        self.store.ingest(self.master,{"slot":30,"signature":"badlaunch","tx_index":0,"ts":self.base},
            [],[{"kind":"launch","mint":"mint","wallet":"leaf","ordinal":0,"venue":"pump.fun"}])
        self.assertFalse(self.store.rows("SELECT * FROM launches"))

    def test_same_slot_creator_wrong_mint_and_unlinked_excluded(self):
        def event(signature,index,transfers=(),pump=()):
            return self.store.ingest(self.master,{"slot":7,"signature":signature,"tx_index":index,
                "ts":self.base},list(transfers),list(pump))
        def buy(wallet,mint="mint",ordinal=0):
            return {"kind":"buy","mint":mint,"wallet":wallet,"ordinal":ordinal,"venue":"pump.fun",
                    "quantity":100,"decimals":0}
        event("fund",1,[{"wallet":self.master,"to":"buyer","amount_sol":1,"ordinal":0}])
        event("launch",2,pump=[{"kind":"launch","mint":"mint","wallet":self.master,
                              "ordinal":0,"venue":"pump.fun"},buy(self.master,ordinal=1)])
        self.assertEqual(event("unlinked",3,pump=[buy("unknown")]),0)
        self.assertEqual(event("wrong",4,pump=[buy("buyer","wrongmint")]),0)
        self.assertEqual(event("correct",5,pump=[buy("buyer")]),1)
        self.assertEqual(event("correct",5,pump=[buy("buyer")]),0)
        buys=self.store.rows("SELECT * FROM signals WHERE kind='buy'")
        self.assertEqual([(x["wallet"],x["mint"],x["signature"]) for x in buys],
                         [("buyer","mint","correct")])
        self.assertTrue(buys[0]["detected_at"])

    def test_graph_caps_do_not_drop_observed_outgoing_sol(self):
        self.store.ingest(self.master,{"slot":1,"signature":"cap","tx_index":0,"ts":self.base},
            [{"wallet":self.master,"to":"beyond-cap","amount_sol":2,"ordinal":0}],[],max_wallets=0)
        self.assertEqual(self.store.known_wallets(self.master),[self.master])
        events=self.store.state(0)["events"]
        self.assertEqual((len(events),events[0]["flow_role"],events[0]["confidence"]),
                         (1,"outbound_unlinked","master"))
        self.assertFalse(self.store.rows("SELECT * FROM distribution_queue"))
