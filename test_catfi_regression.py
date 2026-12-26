import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from web_chain import parse_pump, read_transfers
from web_store import WatchStore

MASTER='BqaWyEkh4o8au9BwgBnBD1HeNeNwfLqJ5YNR5vfAv8jq'
MINT='5AKD6AqoaHxuePTZUfSkiHM6gpCT4tJ6UMrNwDZGpump'
CREATOR_TX='4YMn7TQNt9QQ2B5BPTZ8fEoUdHqMXeCgq9gorE7zY8Xj5MV2eUHM9y48KXFpYxVYLFREDnBhPWN3w6VaNhhQjWZr'
FUNDING_TX='zKxBWYTrrSYchdVHp4FXZzZr4q5H9xwXGiBgbrTBzMRJpTsVA8DmtoQ8LkWszZTZ8qg1vLHficbq7KWwpKXJ4vB'
FIRST_BUY_TX='3nWpS52mCZcXVK3T5fksz8kPri7dbVi347xhxm9tH3b2ntgxqfdmppRn8wPUnkvCTdbKrrhmGAMiVaYcRqnj4izV'
BUYER='5ngKNaQdSq7YE1iFAm58UNsQYXQxWWT3exs7cqUSjtqN'
FIXTURES=Path(__file__).with_name('fixtures')/'catfi'


class CatfiRegression(unittest.TestCase):
    def test_first_purchase_is_other_previously_linked_wallet(self):
        with tempfile.TemporaryDirectory() as folder:
            store=WatchStore(Path(folder)/'replay.sqlite3')
            store.add_watch(MASTER,'CATFI')
            for signature in (FUNDING_TX,CREATOR_TX,FIRST_BUY_TX):
                record=json.loads((FIXTURES/(signature+'.json')).read_text(encoding='utf-8'))
                tx=record['transaction']
                stamp={'signature':signature,'slot':tx['slot'],'ts':tx['blockTime'],'tx_index':record['tx_index']}
                self.assertEqual(tx['transaction']['signatures'][0],signature)
                with patch('web_store.time.time',return_value=stamp['ts']):
                    store.ingest(MASTER,stamp,read_transfers(tx),parse_pump(tx),telegram=False)
            buys=store.rows("SELECT signature,wallet,mint,quantity,decimals FROM signals WHERE kind='buy'")
            self.assertEqual(buys,[{'signature':FIRST_BUY_TX,'wallet':BUYER,'mint':MINT,
                'quantity':'25594089097643','decimals':6}])
            self.assertEqual(len(store.matches(BUYER)),1)
            self.assertEqual(store.matches(BUYER)[0]['confidence'],'weak')
            self.assertEqual(WatchStore(store.path).rows("SELECT signature FROM signals WHERE kind='buy'"),
                [{'signature':FIRST_BUY_TX}])


if __name__=='__main__':
    unittest.main()

