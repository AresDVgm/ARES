"""Client billing only. Requires external auth, payment verification and worker enforcement.

A month is a renewable 30-day pass, not a calendar month nor automatic billing.
The trial runs continuously for 3600 seconds starting at explicit activation.
No event from an HTTP request is trusted by this module: the provider adapter must
verify authenticity, final settlement and that the invoice belongs to our merchant.
"""
from contextlib import contextmanager, closing
from dataclasses import dataclass
from pathlib import Path
import sqlite3
import time
from uuid import uuid4

TRIAL_SECONDS = 3600
PASS_SECONDS = 30 * 24 * 3600
PRICE_CENTS = 2000
CURRENCY = "USD"


class EntitlementError(ValueError):
    pass


@dataclass(frozen=True)
class Entitlement:
    plan: str
    valid_until: int
    wallet_limit: int


@dataclass(frozen=True)
class VerifiedSettlement:
    provider: str
    event_id: str
    payment_id: str
    invoice_id: str
    account_id: str
    amount_cents: int
    currency: str


@dataclass(frozen=True)
class Invoice:
    id: str
    account_id: str
    provider: str
    amount_cents: int = PRICE_CENTS
    currency: str = CURRENCY


def _identifier(value):
    if not isinstance(value, str) or not value.strip() or len(value) > 256:
        raise EntitlementError("Invalid identifier")
    return value


class EntitlementStore:
    """Use a separate SQLite file outside any web static directory."""

    def __init__(self, path, clock=time.time):
        self.path = Path(path)
        self.clock = clock
        with closing(sqlite3.connect(self.path, timeout=10)) as db:
            db.executescript("""
              CREATE TABLE IF NOT EXISTS clients (
                account_id TEXT PRIMARY KEY, trial_started INTEGER,
                paid_until INTEGER NOT NULL DEFAULT 0
              );
              CREATE TABLE IF NOT EXISTS reservations (
                account_id TEXT NOT NULL REFERENCES clients(account_id),
                wallet TEXT NOT NULL, PRIMARY KEY (account_id,wallet)
              );
              CREATE TABLE IF NOT EXISTS invoices (
                id TEXT PRIMARY KEY, account_id TEXT NOT NULL REFERENCES clients(account_id),
                provider TEXT NOT NULL, payment_id TEXT, UNIQUE(provider,payment_id)
              );
              CREATE TABLE IF NOT EXISTS paid_events (
                provider TEXT NOT NULL, event_id TEXT NOT NULL,
                invoice_id TEXT NOT NULL REFERENCES invoices(id), payment_id TEXT NOT NULL,
                PRIMARY KEY (provider,event_id)
              );
            """)

    @contextmanager
    def _transaction(self):
        with closing(sqlite3.connect(self.path, timeout=10, isolation_level=None)) as db:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db, int(self.clock())
            except BaseException:
                db.rollback()
                raise
            else:
                db.commit()

    @staticmethod
    def _register(db, account):
        db.execute("INSERT OR IGNORE INTO clients(account_id) VALUES (?)", (_identifier(account),))

    @staticmethod
    def _plan(db, account, now):
        row = db.execute("SELECT trial_started,paid_until FROM clients WHERE account_id=?", (account,)).fetchone()
        if row:
            trial, paid = row
            if now < paid:
                return Entitlement("paid", paid, 5)
            if trial is not None and now < trial + TRIAL_SECONDS:
                return Entitlement("trial", trial + TRIAL_SECONDS, 1)
        return Entitlement("inactive", 0, 0)

    @classmethod
    def _enforce(cls, db, account, now):
        plan = cls._plan(db, account, now)
        if plan.plan == "inactive":
            db.execute("DELETE FROM reservations WHERE account_id=?", (account,))
        elif plan.plan == "trial":
            # A late payment that expired cannot leave five running under a trial.
            db.execute("""DELETE FROM reservations WHERE account_id=? AND rowid NOT IN
              (SELECT rowid FROM reservations WHERE account_id=? ORDER BY rowid LIMIT 1)""", (account, account))
        return plan

    def activate_trial(self, account):
        with self._transaction() as (db, now):
            self._register(db, account)
            plan = self._enforce(db, account, now)
            if plan.plan == "inactive":
                db.execute(
                    "UPDATE clients SET trial_started=? WHERE account_id=? AND trial_started IS NULL AND paid_until=0",
                    (now, account),
                )
            return self._plan(db, account, now)

    def entitlement(self, account):
        with self._transaction() as (db, now):
            return self._enforce(db, _identifier(account), now)

    def reserve(self, account, wallet):
        """Atomically grant a monitoring slot. Returns lease expiry, not a permanent guarantee."""
        failure = None
        with self._transaction() as (db, now):
            _identifier(account)
            _identifier(wallet)
            plan = self._enforce(db, account, now)
            if not plan.wallet_limit:
                failure = "No active trial or pass"
            else:
                rows = db.execute("SELECT wallet FROM reservations WHERE account_id=?", (account,))
                active = {row[0] for row in rows}
                if wallet not in active and len(active) >= plan.wallet_limit:
                    failure = "Concurrent wallet limit reached"
                elif wallet not in active:
                    db.execute("INSERT INTO reservations(account_id,wallet) VALUES (?,?)", (account, wallet))
        if failure is not None:
            raise EntitlementError(failure)
        return plan

    def release(self, account, wallet):
        with self._transaction() as (db, _):
            db.execute("DELETE FROM reservations WHERE account_id=? AND wallet=?", (_identifier(account), _identifier(wallet)))

    def active_wallets(self, account):
        """Authoritative worker allowlist. Worker must also stop at the returned lease expiry."""
        with self._transaction() as (db, now):
            plan = self._enforce(db, _identifier(account), now)
            wallets = tuple(row[0] for row in db.execute(
                "SELECT wallet FROM reservations WHERE account_id=? ORDER BY rowid", (account,)))
            return plan, wallets

    def create_invoice(self, account, provider):
        """Make a local invoice ID to include in a provider-side order at fixed price."""
        invoice = Invoice(uuid4().hex, _identifier(account), _identifier(provider))
        with self._transaction() as (db, _):
            self._register(db, invoice.account_id)
            db.execute("INSERT INTO invoices(id,account_id,provider) VALUES (?,?,?)",
                       (invoice.id, invoice.account_id, invoice.provider))
        return invoice

    def record_verified_settlement(self, payment):
        """For server-side adapters only, after signature and settled-payment verification.

        The DTO name is a boundary marker, not a cryptographic proof. No public
        webhook should pass raw request fields here without an actual verifier.
        """
        if not isinstance(payment, VerifiedSettlement):
            raise EntitlementError("Verified settlement required")
        p = payment
        for value in (p.provider, p.event_id, p.payment_id, p.invoice_id, p.account_id):
            _identifier(value)
        if type(p.amount_cents) is not int or p.amount_cents != PRICE_CENTS or p.currency != CURRENCY:
            raise EntitlementError("Invoice requires exactly 2000 USD cents")
        with self._transaction() as (db, now):
            invoice = db.execute("SELECT account_id,provider,payment_id FROM invoices WHERE id=?", (p.invoice_id,)).fetchone()
            if not invoice or invoice[:2] != (p.account_id, p.provider):
                raise EntitlementError("Invoice, account or provider mismatch")
            prior_event = db.execute("SELECT invoice_id,payment_id FROM paid_events WHERE provider=? AND event_id=?",
                                     (p.provider,p.event_id)).fetchone()
            if prior_event and prior_event != (p.invoice_id,p.payment_id):
                raise EntitlementError("Event already belongs to a different settlement")
            prior_payment = db.execute("SELECT id FROM invoices WHERE provider=? AND payment_id=?",
                                       (p.provider,p.payment_id)).fetchone()
            if prior_payment and prior_payment[0] != p.invoice_id:
                raise EntitlementError("Payment already belongs to a different invoice")
            if invoice[2] is not None and invoice[2] != p.payment_id:
                raise EntitlementError("Invoice was already settled")
            self._enforce(db,p.account_id,now)
            if invoice[2] is None:
                db.execute("UPDATE invoices SET payment_id=? WHERE id=?", (p.payment_id,p.invoice_id))
                db.execute("UPDATE clients SET paid_until=MAX(paid_until,?)+? WHERE account_id=?",
                           (now,PASS_SECONDS,p.account_id))
            if not prior_event:
                db.execute("INSERT INTO paid_events VALUES (?,?,?,?)", (p.provider,p.event_id,p.invoice_id,p.payment_id))
            return self._plan(db,p.account_id,now)
