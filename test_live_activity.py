import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from web_store import WatchStore

class LiveActivityTests(unittest.TestCase):
    def test_activity_is_scoped_bounded_and_independent_of_signal_page(self):
        now=1900000000
        with tempfile.TemporaryDirectory() as folder, patch("web_store.time.time",return_value=now):
            store=WatchStore(Path(folder)/"activity.sqlite")
            store.add_watch("active","Active")
            store.add_watch("paused","Paused")
            store.toggle("active",True,active_limit=1)
            with store.write() as db:
                def emit(i,kind,master="active",chain=now-5,detected=now-1,historical=False):
                    store._emit(db,f"event-{i}",kind,{"signature":f"sig-{i}","ts":chain,"slot":i,"historical":historical},master,{"wallet":master,"detected_at":detected},False)
                for i in range(220):
                    emit(i,"launch")
                emit(221,"sol")
                emit(222,"sol",chain=now-5000)
                emit(223,"launch",master="paused")
                emit(224,"launch",historical=True)
                emit(225,"launch",chain=now-350,detected=now-350)
            state=store.state(0)
            self.assertEqual(len(state["events"]),150)
            self.assertEqual(state["live_activity"]["buckets"][-1],{"launch":220,"sol":1})
            self.assertEqual(sum(sum(b.values()) for b in state["live_activity"]["buckets"]),221)
            self.assertEqual(store.state(state["last_id"])["live_activity"],state["live_activity"])
            store.toggle("active",False,active_limit=1)
            self.assertEqual(sum(sum(b.values()) for b in store.state(0)["live_activity"]["buckets"]),0)

if __name__=="__main__":
    unittest.main()
