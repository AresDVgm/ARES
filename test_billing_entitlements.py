from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from billing_entitlements import EntitlementError, EntitlementStore, PASS_SECONDS, VerifiedSettlement


class BillingTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.now = 1000000
        self.db = Path(self.temp.name) / "billing.sqlite3"
        self.store = EntitlementStore(self.db, lambda: self.now)

    def pay(self, account="client", event="event", payment="transaction"):
        invoice = self.store.create_invoice(account, "provider")
        settlement = VerifiedSettlement("provider", event, payment, invoice.id, account, 2000, "USD")
        return settlement, self.store.record_verified_settlement(settlement)

    def test_explicit_trial_and_restart(self):
        self.assertEqual(self.store.entitlement("client").plan, "inactive")
        with self.assertRaises(EntitlementError):
            self.store.reserve("client", "one")
        t = self.store.activate_trial("client")
        self.assertEqual(t.valid_until, self.now + 3600)
        self.store.reserve("client", "one")
        self.store.reserve("client", "one")
        with self.assertRaises(EntitlementError):
            self.store.reserve("client", "two")
        self.store.release("client", "one")
        self.store.reserve("client", "two")
        self.now += 3599
        restart = EntitlementStore(self.db, lambda: self.now)
        self.assertEqual(restart.activate_trial("client"), t)
        self.assertEqual(restart.active_wallets("client")[1], ("two",))
        self.now += 1
        self.assertEqual(restart.activate_trial("client").wallet_limit, 0)
        self.assertEqual(restart.active_wallets("client")[1], ())

    def test_paid_expiry_renewal_and_no_stale_reservations(self):
        p, first = self.pay()
        self.assertEqual(first.valid_until, self.now + PASS_SECONDS)
        for i in range(5):
            self.store.reserve("client", str(i))
        with self.assertRaises(EntitlementError):
            self.store.reserve("client", "sixth")
        self.now += 1
        _, second = self.pay(event="event2", payment="transaction2")
        self.assertEqual(second.valid_until, first.valid_until + PASS_SECONDS)
        self.assertEqual(self.store.record_verified_settlement(p), second)
        self.now = second.valid_until
        _, third = self.pay(event="event3", payment="transaction3")
        self.assertEqual(third.valid_until, self.now + PASS_SECONDS)
        self.assertEqual(self.store.active_wallets("client")[1], ())

    def test_price_customer_provider_event_and_payment_match(self):
        invoice = self.store.create_invoice("client", "provider")
        p = VerifiedSettlement("provider", "event", "payment", invoice.id, "client", 2000, "USD")
        for kwargs in ({"amount_cents":1999},{"amount_cents":2000.0},{"amount_cents":2001},
                       {"currency":"USDT"},{"account_id":"other"},{"provider":"wrong"}):
            with self.assertRaises(EntitlementError):
                self.store.record_verified_settlement(replace(p, **kwargs))
        with self.assertRaises(EntitlementError):
            self.store.record_verified_settlement({})
        first = self.store.record_verified_settlement(p)
        self.assertEqual(self.store.record_verified_settlement(replace(p,event_id="second")),first)
        other = self.store.create_invoice("client", "provider")
        with self.assertRaises(EntitlementError):
            self.store.record_verified_settlement(replace(p,invoice_id=other.id,event_id="new"))
        with self.assertRaises(EntitlementError):
            self.store.record_verified_settlement(replace(p,invoice_id=other.id,payment_id="new"))
        with self.assertRaises(EntitlementError):
            self.store.record_verified_settlement(replace(p,payment_id="new",event_id="new"))

    def test_atomic_concurrency(self):
        payment, starts = self.pay()
        with ThreadPoolExecutor(max_workers=12) as pool:
            duplicate = list(pool.map(lambda _: self.store.record_verified_settlement(payment), range(12)))
        self.assertEqual(duplicate,[starts]*12)
        def reserve(i):
            try:
                self.store.reserve("client",str(i))
            except EntitlementError:
                return False
            return True
        with ThreadPoolExecutor(max_workers=12) as pool:
            count = sum(pool.map(reserve,range(20)))
        self.assertEqual(count,5)
        self.assertEqual(len(self.store.active_wallets("client")[1]),5)


if __name__ == "__main__":
    unittest.main()
