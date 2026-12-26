"""NOWPayments sandbox only; no routes are mounted in the local ARES console."""
from decimal import Decimal, InvalidOperation
import json
import re
from urllib.parse import urlparse
from urllib.request import build_opener, HTTPRedirectHandler, Request

from billing_entitlements import EntitlementError, VerifiedSettlement, PRICE_CENTS, CURRENCY

PROVIDER='nowpayments-sandbox'
API='https://api-sandbox.nowpayments.io/v1'
ID=re.compile(r'[0-9]{1,30}\Z')


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):
        return None


class SandboxPayments:
    """Authenticated status lookup; never fulfills a payment based on client/browser input."""

    def __init__(self,store,api_key):
        if not api_key or not isinstance(api_key,str):
            raise EntitlementError('Sandbox API key required.')
        self.store,self.api_key=store,api_key
        self.opener=build_opener(NoRedirect())

    def request(self,method,path,body=None):
        headers={'x-api-key':self.api_key,'Content-Type':'application/json','Accept':'application/json'}
        request=Request(API+path,method=method,headers=headers,
                        data=json.dumps(body).encode() if body is not None else None)
        try:
            with self.opener.open(request,timeout=12) as response:
                payload=json.loads(response.read(256*1024),parse_float=Decimal)
        except (OSError,ValueError):
            raise EntitlementError('Sandbox payment API did not return a valid response.') from None
        if not isinstance(payload,dict):
            raise EntitlementError('Sandbox payment response is not an object.')
        return payload

    def invoice(self,account):
        order=self.store.create_invoice(account,PROVIDER)
        # Crypto currency selection stays on the provider checkout. Apply merchant limits
        # and verify minimum usable payment before opening a specific network to clients.
        receipt=self.request('POST','/invoice',{'price_amount':20,'price_currency':'usd',
            'order_id':order.id,'order_description':'ARES access for 30 days (sandbox)'})
        checkout=receipt.get('invoice_url','')
        url=urlparse(checkout)
        if (url.scheme!='https' or (url.hostname or '') not in
            {'nowpayments.io','sandbox.nowpayments.io','pay.nowpayments.io','pay-sandbox.nowpayments.io'}
            or url.username or url.password or url.port not in (443,None)):
            raise EntitlementError('Unexpected checkout address from sandbox.')
        if receipt.get('order_id')!=order.id:
            raise EntitlementError('Sandbox invoice did not match the local order.')
        return {'invoice_id':order.id,'checkout_url':checkout}

    def reconcile(self,account,invoice_id,payment_id):
        """May be called by an authenticated customer route or a reconciliation worker."""
        payment_id=str(payment_id)
        if not ID.fullmatch(payment_id):
            raise EntitlementError('Invalid sandbox payment ID.')
        payment=self.request('GET','/payment/'+payment_id)
        if str(payment.get('payment_id'))!=payment_id or payment.get('order_id')!=invoice_id:
            raise EntitlementError('Sandbox payment does not match this invoice.')
        if payment.get('payment_status')!='finished':
            raise EntitlementError('Sandbox payment has not settled.')
        if payment.get('parent_payment_id') or str(payment.get('price_currency','')).upper()!=CURRENCY:
            raise EntitlementError('Currency or split payment needs manual reconciliation.')
        try:
            quote=Decimal(str(payment['price_amount']))
            expected=Decimal(str(payment['pay_amount']))
            actual=Decimal(str(payment['actually_paid']))
            if not all(amount.is_finite() for amount in (quote,expected,actual)):
                raise InvalidOperation
        except (KeyError,InvalidOperation,ValueError):
            raise EntitlementError('Sandbox payment amounts are not verifiable.') from None
        if quote*100!=PRICE_CENTS or expected<=0 or actual<expected:
            raise EntitlementError('Sandbox payment amount did not cover the invoice.')
        return self.store.record_verified_settlement(VerifiedSettlement(
            PROVIDER,payment_id+':finished',payment_id,invoice_id,account,PRICE_CENTS,CURRENCY))
