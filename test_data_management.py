import unittest
import test_investigation_http as fixtures
from test_investigation_http import MASTER, RELAY, TARGET, OTHER

class DataManagementTests(unittest.TestCase):
    setUp=fixtures.InvestigationHttpTests.setUp
    request=fixtures.InvestigationHttpTests.request
    register=fixtures.InvestigationHttpTests.register

    def clear(self, action, master=None, cookie=None, **options):
        body={'action':action,'confirm':True}
        if master is not None:
            body['master']=master
        return self.request('POST','/api/data-management',body,cookie or self.c1,**options)[:2]

    def test_clear_is_isolated_and_retains_detection_state(self):
        monitor=self.tenant.get(self.gate.identity(self.c1.split('=',1)[1])['id'])
        other_monitor=self.tenant.get(self.gate.identity(self.c2.split('=',1)[1])['id'])
        other_monitor.store.add_watch(MASTER,'Other account')
        other_monitor.store.ingest(MASTER,{'signature':'other-fund','slot':101,'tx_index':1,'ts':101},
                                  [{'wallet':MASTER,'to':RELAY,'amount_sol':1.5,'ordinal':0}],[])
        self.store.toggle(MASTER,True,active_limit=1)
        self.store.advance(MASTER,RELAY,'checkpoint')
        monitor.log('sample activity')
        other_monitor.log('other activity')
        self.assertEqual(self.clear('logs')[0],200)
        self.assertEqual(monitor.state(0)['logs'],[])
        self.assertTrue(other_monitor.state(0)['logs'])
        # The same address exists in both accounts, but the clear is scoped to the session.
        self.assertEqual(self.clear('wallet',MASTER)[0],200)
        state=monitor.state(0)
        self.assertEqual(state['events'],[])
        self.assertEqual(next(c for c in state['clusters'] if c['master']==MASTER)['graph_cleared'],True)
        self.assertEqual(self.store.cluster_history(MASTER)['events'],[])
        self.assertTrue(self.store.known_wallets(MASTER))
        self.assertEqual(self.store.cursor(MASTER,RELAY),'checkpoint')
        self.assertTrue(next(w for w in self.store.watches() if w['address']==MASTER)['active'])
        self.assertEqual(len(other_monitor.state(0)['events']),1)
        self.assertEqual(len(self.store.rows('SELECT id FROM signals')),2)
        self.store.ingest(MASTER,{'signature':'new-fund','slot':102,'tx_index':1,'ts':102},
                          [{'wallet':MASTER,'to':RELAY,'amount_sol':1.6,'ordinal':0}],[])
        state=monitor.state(0)
        self.assertEqual([e['signature'] for e in state['events']],['new-fund'])
        self.assertFalse(next(c for c in state['clusters'] if c['master']==MASTER)['graph_cleared'])
        self.store.ingest(MASTER,{'signature':'test-funding-1','slot':100,'tx_index':1,'ts':100},
                          [{'wallet':MASTER,'to':RELAY,'amount_sol':1.5,'ordinal':0}],[])
        self.assertEqual([e['signature'] for e in monitor.state(0)['events']],['new-fund'])

    def test_alert_and_dashboard_scope_and_history_persistence(self):
        with self.store.write() as db:
            self.store._emit(db,'alert-key','launch',{'signature':'alert','ts':100,'slot':200,'tx_index':0},
                MASTER,{'wallet':MASTER,'ordinal':0},False)
        state=self.store.state(0)
        self.assertEqual(len(state['events']),3)
        self.assertEqual(self.clear('alerts')[0],200)
        self.assertEqual({e['kind'] for e in self.store.state(0)['events']},{'sol'})
        self.assertEqual(self.clear('dashboard')[0],200)
        state=self.store.state(0)
        self.assertEqual(state['events'],[])
        self.assertEqual(state['metrics']['signals'],0)
        self.assertEqual(len(state['watches']),2)
        self.assertEqual(len(self.store.rows('SELECT id FROM signals')),3)
        from web_store import WatchStore
        self.assertEqual(WatchStore(self.store.path).state(0)['events'],[])
        self.assertEqual(self.clear('wallet',TARGET)[0],404)
        self.assertEqual(self.request('POST','/api/data-management',{'action':'dashboard','confirm':False},self.c1)[0],400)
        self.assertEqual(self.request('POST','/api/data-management',{'action':'dashboard','confirm':True})[0],401)
        self.assertEqual(self.clear('dashboard',cookie=self.c1,csrf=False)[0],403)
        self.assertEqual(self.clear('dashboard',cookie=self.c1,origin='https://invalid.test')[0],403)
        self.assertEqual(self.request('POST','/api/data-management',{'action':'dashboard','confirm':True,'account':'other'},self.c1)[0],400)

    def test_tokens_pending_delivery_and_other_wallet_survive_scoped_clear(self):
        with self.store.write() as db:
            db.execute("INSERT INTO launches(master,mint,creator,signature,ts,slot,ordinal) VALUES(?,?,?,?,?,?,?)",
                       (MASTER,TARGET,MASTER,'token-launch',100,200,0))
            db.execute("INSERT INTO launches(master,mint,creator,signature,ts,slot,ordinal) VALUES(?,?,?,?,?,?,?)",
                       (OTHER,RELAY,OTHER,'other-launch',101,201,0))
            self.store._emit(db,'pending-alert','launch',{'signature':'pending-alert','ts':100,'slot':200,'tx_index':0},
                MASTER,{'wallet':MASTER,'mint':TARGET,'ordinal':0},True)
            self.store._emit(db,'other-alert','launch',{'signature':'other-alert','ts':101,'slot':201,'tx_index':0},
                OTHER,{'wallet':OTHER,'mint':RELAY,'ordinal':0},False)
        self.assertEqual(self.clear('wallet',MASTER)[0],200)
        state=self.store.state(0)
        self.assertEqual([x['mint'] for x in state['tokens']],[RELAY])
        self.assertEqual([x['signature'] for x in state['events']],['other-alert'])
        self.assertEqual(self.store.rows("SELECT telegram FROM signals WHERE event_key='pending-alert'")[0]['telegram'],'pending')
        self.assertEqual(len(self.store.rows('SELECT * FROM launches')),2)
        with self.store.write() as db:
            db.execute("INSERT INTO launches(master,mint,creator,signature,ts,slot,ordinal) VALUES(?,?,?,?,?,?,?)",
                       (MASTER,OTHER,MASTER,'new-launch',102,202,0))
        self.assertEqual({x['mint'] for x in self.store.state(0)['tokens']},{RELAY,OTHER})
        self.assertEqual(self.clear('dashboard')[0],200)
        self.assertEqual(self.store.state(0)['tokens'],[])
        self.assertEqual(len(self.store.rows('SELECT * FROM launches')),3)

if __name__ == '__main__':
    unittest.main()
