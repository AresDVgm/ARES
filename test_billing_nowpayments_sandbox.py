from pathlib import Path
import tempfile
import unittest

from billing_entitlements import EntitlementError,EntitlementStore
from billing_nowpayments_sandbox import SandboxPayments


class ProviderFixture(SandboxPayments):
    def __init__(self,store):
        super().__init__(store,'test-only-no-network')
        self.reply=None

    def request(self,method,path,body=None):
        if method=='POST':
            return {'order_id':body['order_id'],'invoice_url':'https://sandbox.nowpayments.io/payment/test'}
        assert path=='/payment/123'
        return self.reply


class PaymentTests(unittest.TestCase):
    def setUp(self):
        temporary=tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.store=EntitlementStore(Path(temporary.name)/'billing.sqlite3',clock=lambda:100)
        self.provider=ProviderFixture(self.store)
        self.order=self.provider.invoice('customer-A')['invoice_id']
        self.provider.reply={'payment_id':123,'order_id':self.order,'payment_status':'finished',
                            'price_currency':'usd','price_amount':'20','pay_amount':'20','actually_paid':'20'}

    def test_paid_reconciliation_is_idempotent(self):
        self.provider.reconcile('customer-A',self.order,'123')
        start=self.store.entitlement('customer-A')
        self.assertEqual((start.plan,start.wallet_limit),('paid',5))
        self.provider.reconcile('customer-A',self.order,'123')
        self.assertEqual(self.store.entitlement('customer-A'),start)

    def test_underpayment_processing_and_other_account_are_rejected(self):
        for bad in ({'actually_paid':'19.999'},{'payment_status':'confirmed'},{'price_currency':'eur'},
                    {'price_amount':'19.99'},{'order_id':'some-other-order'},{'parent_payment_id':42}):
            okay=self.provider.reply
            self.provider.reply={**okay,**bad}
            with self.assertRaises(EntitlementError):
                self.provider.reconcile('customer-A',self.order,'123')
            self.provider.reply=okay
        with self.assertRaises(EntitlementError):
            self.provider.reconcile('customer-B',self.order,'123')
        self.assertEqual(self.store.entitlement('customer-A').plan,'inactive')


if __name__=='__main__':
    unittest.main()
