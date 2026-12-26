"""Authenticated beta wallet tracing with versioned RPC replies."""
import json
import unittest
import test_beta_isolation as beta
from test_exchange_boundary import INBOUND, FIXTURES, MASTER, TEST_EXCHANGE_B
from web_runtime import RpcFailure


class TraceVersionTests(unittest.TestCase):
    def test_api_trace_v1_and_boundaries(self):
        base=beta.BetaTests()
        base.setUp()
        self.addCleanup(base.doCleanups)
        cookie=base.register(beta.ACCOUNT1)
        account=base.gate.identity(cookie.split('=',1)[1])
        monitor=base.tenant.get(account['id'])
        tx=json.loads((FIXTURES/(INBOUND+'.json')).read_text(encoding='utf-8'))['transaction']
        tx=dict(tx,version=1)
        class FixtureRpc:
            urls=('https://example.invalid/',)
            requests=[]
            fail=False
            def call(self,method,params):
                self.requests.append((method,params))
                if method=='getSignaturesForAddress':
                    if params[0]!=MASTER: raise AssertionError('Crossed CEX boundary')
                    return [{'signature':INBOUND,'err':None}]
                if method=='getTransaction':
                    if params[1]['maxSupportedTransactionVersion']!=1: raise AssertionError('Missing v1')
                    if self.fail: raise RpcFailure('getTransaction: JSON-RPC -32015')
                    return tx
                raise AssertionError(method)
        rpc=FixtureRpc()
        monitor.offline=False
        monitor.rpc=rpc
        self.assertEqual(base.request('POST','/api/check',{'address':MASTER,'trace':True})[0],401)
        self.assertEqual(base.request('POST','/api/check',{'address':'invalid','trace':False},cookie)[0],400)
        status,result,_=base.request('POST','/api/check',{'address':MASTER,'trace':True},cookie)
        self.assertEqual(status,200)
        self.assertEqual(result['trace_status'],'bounded_scan')
        self.assertEqual(result['candidates'][0]['address'],TEST_EXCHANGE_B)
        self.assertEqual(result['candidates'][0]['exchange']['exchange'],'Test exchange B')
        self.assertEqual([x[0] for x in rpc.requests],['getSignaturesForAddress','getTransaction'])
        rpc.fail=True
        monitor.cache.clear()
        result=monitor.check(MASTER,True)
        self.assertEqual(result['trace_status'],'partial_rpc_error')
        self.assertEqual(result['trace_error'],'getTransaction: JSON-RPC -32015')
        self.assertEqual(result['candidates'],[])
        self.assertIsNone(monitor.store.cursor(MASTER,MASTER))
