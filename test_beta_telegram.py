import re
import time
import unittest
from pathlib import Path
import test_beta_isolation as helpers
from beta_telegram import TelegramSubscriptions,TelegramFailure
from test_catfi_regression import MASTER,BUYER

class Api:
    def __init__(self):self.sent=[];self.retry=False
    def call(self,method,body):
        if method=='getUpdates':return []
        if self.retry:self.retry=False;raise TelegramFailure(2)
        self.sent.append(body);return {'message_id':len(self.sent)}

class TelegramTests(unittest.TestCase):
    def setUp(self):
        self.base=helpers.BetaTests();self.base.setUp();self.addCleanup(self.base.doCleanups)
        self.a=self.base.register(helpers.ACCOUNT1);self.b=self.base.register(helpers.ACCOUNT2)
        self.ids=[self.base.gate.identity(c.split('=',1)[1])['id'] for c in (self.a,self.b)]
        self.now=int(time.time());self.api=Api()
        self.service=TelegramSubscriptions(Path(self.base.tmp.name)/'test-telegram.sqlite3',self.base.tenant,username='ares_example_bot',api=self.api,clock=lambda:self.now)
    def request(self,path,payload,cookie):return self.base.request('POST','/api/telegram/'+path,payload,cookie)
    def enable(self):self.base.server.personal_telegram=self.service
    def nonce(self,cookie):
        result=self.request('link',{},cookie)[1];return result['link'].split('=')[-1]
    def update(self,nonce,chat=123,kind='private'):
        self.service.process_update({'message':{'chat':{'id':chat,'type':kind},'from':{'id':chat,'is_bot':False},'text':'/start '+nonce}})
    def bind(self,cookie,chat):
        nonce=self.nonce(cookie);self.update(nonce,chat);code=re.search(r'[0-9]{8}',self.api.sent[-1]['text']).group()
        status,result,_=self.request('confirm',{'code':code},cookie);self.assertEqual(status,200);self.assertTrue(result['enabled']);self.assertNotIn('chat',result)
        return nonce,code
    def test_disabled_and_auth(self):
        self.assertEqual(self.base.request('GET','/api/telegram')[0],401)
        self.assertFalse(self.base.request('GET','/api/telegram',cookie=self.a)[1]['configured'])
        self.assertEqual(self.request('link',{},self.a)[0],400)
    def test_private_expiry_replay_and_account_isolation(self):
        self.enable();nonce=self.nonce(self.a);self.update(nonce,kind='group');self.assertEqual(self.api.sent,[])
        self.now+=601;self.update(nonce);self.assertEqual(self.api.sent,[])
        nonce,code=self.bind(self.a,123);self.update(nonce);self.assertEqual(len(self.api.sent),1)
        self.assertEqual(self.request('confirm',{'code':code},self.a)[0],400)
        self.assertEqual(self.request('confirm',{'code':code},self.b)[0],400)
        nonce=self.nonce(self.b);self.update(nonce,123);self.assertEqual(len(self.api.sent),1)
        self.assertFalse(self.base.request('GET','/api/telegram',cookie=self.b)[1]['connected'])
        self.bind(self.b,456)
        self.assertEqual(self.request('disconnect',{},self.a)[0],200)
        self.assertTrue(self.base.request('GET','/api/telegram',cookie=self.b)[1]['connected'])
    def emit(self,account,master,key):
        store=self.base.tenant.get(account).store
        if not store.watches():store.add_watch(master,'fixture');store.toggle(master,True)
        with store.write() as db:store._emit(db,key,'launch',{'ts':self.now,'signature':'fixture-signature'},master,{'wallet':master,'mint':BUYER,'venue':'pump.fun'},False)
    def test_delivery_retry_dedup_and_disable(self):
        self.enable();self.emit(self.ids[0],MASTER,'old');self.bind(self.a,123);self.bind(self.b,456)
        self.api.sent.clear();self.emit(self.ids[0],MASTER,'new');self.emit(self.ids[1],BUYER,'new')
        self.api.retry=True;self.service.delivery(self.ids[0]);self.assertEqual(self.api.sent,[])
        self.service.delivery(self.ids[1]);self.assertEqual(self.api.sent[0]['chat_id'],456)
        self.now+=3;self.service.delivery(self.ids[0]);self.assertEqual(self.api.sent[-1]['chat_id'],123)
        self.service.delivery(self.ids[0]);self.service.delivery(self.ids[1]);self.assertEqual(len(self.api.sent),2)
        self.request('settings',{'enabled':False,'types':['launch']},self.a);self.emit(self.ids[0],MASTER,'disabled');self.service.delivery(self.ids[0]);self.assertEqual(len(self.api.sent),2)

    def test_accumulation_delivered_only_to_subscriber_with_volume_split(self):
        self.enable();self.bind(self.a,123);self.bind(self.b,456)
        status,settings,_=self.request('settings',{'enabled':True,'types':['accumulation']},self.a)
        self.assertEqual(status,200);self.assertEqual(settings['types'],['accumulation'])
        self.api.sent.clear()
        store=self.base.tenant.get(self.ids[0]).store
        store.add_watch(MASTER,'fixture');store.toggle(MASTER,True)
        with store.write() as db:
            store._emit(db,'acc-signal','accumulation',{'ts':self.now,'signature':'fixture-signature'},MASTER,
                {'wallet':MASTER,'amount_sol':4.5,'linked_amount_sol':1.5,'unlinked_amount_sol':3.0,'sender_count':3},False)
        self.service.delivery(self.ids[0]);self.service.delivery(self.ids[1]);self.service.delivery(self.ids[0])
        self.assertEqual(len(self.api.sent),1)
        self.assertEqual(self.api.sent[0]['chat_id'],123)
        self.assertIn('ACCUMULATION',self.api.sent[0]['text'])
        self.assertIn('Established paths: 1.5 SOL',self.api.sent[0]['text'])
        self.assertIn('Unclassified paths: 3 SOL',self.api.sent[0]['text'])
