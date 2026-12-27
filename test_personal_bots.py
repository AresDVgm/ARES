import re
import threading
import time
import unittest
from pathlib import Path
import test_beta_isolation as helpers
from personal_bots import PersonalBotSubscriptions
from yellowstone_credentials import _crypt
from beta_telegram import TelegramFailure
from test_catfi_regression import MASTER,BUYER

TOKEN1='10001:'+'x'*35
TOKEN2='10002:'+'y'*35
BOT1='fixture_first_bot'
BOT2='fixture_second_bot'

class FakeApi:
    def __init__(self,id,username):
        self.id,self.username=id,username
        self.webhook=''
        self.sent=[]
        self.calls=[]
        self.retry=False
    def call(self,method,body):
        self.calls.append(method)
        if method=='getMe':return {'id':self.id,'username':self.username,'is_bot':True}
        if method=='getWebhookInfo':return {'url':self.webhook}
        if method=='getUpdates':return []
        if method=='sendMessage':
            if self.retry:
                self.retry=False;raise TelegramFailure(2)
            self.sent.append(body)
            return {'message_id':len(self.sent)}
        raise AssertionError('Unexpected method')

class OwnBotTests(unittest.TestCase):
    def setUp(self):
        self.base=helpers.BetaTests()
        self.base.setUp()
        self.addCleanup(self.base.doCleanups)
        self.a=self.base.register(helpers.ACCOUNT1)
        self.b=self.base.register(helpers.ACCOUNT2)
        self.ids=[self.base.gate.identity(cookie.split('=',1)[1])['id'] for cookie in (self.a,self.b)]
        self.api1,self.api2=FakeApi(10001,BOT1),FakeApi(10002,BOT2)
        self.apis={TOKEN1:self.api1,TOKEN2:self.api2}
        self.now=int(time.time())
        self.path=Path(self.base.tmp.name)/'test-own.sqlite'
        self.open_service()

    def open_service(self):
        self.service=PersonalBotSubscriptions(self.path,self.base.tenant,offline=True,cipher=_crypt,
                                              api_factory=self.apis.__getitem__,clock=lambda:self.now)
        self.base.server.personal_telegram=self.service
        self.addCleanup(self.service.close)

    def request(self,action,payload,cookie):
        return self.base.request('POST','/api/telegram/'+action,payload,cookie)

    def status(self,cookie):
        return self.base.request('GET','/api/telegram',cookie=cookie)[1]

    def configure(self,cookie,token,username):
        return self.request('configure',{'username':username,'token':token},cookie)

    def link(self,cookie,account,api,chat=123):
        status,body,_=self.request('link',{},cookie)
        self.assertEqual(status,200)
        nonce=body['link'].split('=')[-1]
        service=self.service.own[account]
        msg={'message':{'chat':{'id':chat,'type':'private'},'from':{'id':chat,'is_bot':False},'text':'/start '+nonce}}
        service.process_update(msg)
        code=re.search(r'[0-9]{8}',api.sent[-1]['text']).group()
        self.assertEqual(self.request('confirm',{'code':code},cookie)[0],200)
        return nonce,code

    def emit(self,account,master,key,active=None):
        store=self.base.tenant.get(account).store
        if not store.watches():store.add_watch(master,'fixture');store.toggle(master,True)
        if active is not None:store.toggle(master,active)
        with store.write() as db:store._emit(db,key,'launch',{'ts':self.now,'signature':'fixture'},master,
                                          {'wallet':master,'mint':BUYER,'venue':'pump.fun'},False)

    def test_validation_duplicate_webhook_encryption_and_http_redaction(self):
        self.assertEqual(self.base.request('GET','/api/telegram')[0],401)
        self.assertEqual(self.configure(self.a,TOKEN1,BOT2)[0],400)
        self.api1.webhook='https://invalid.example'
        self.assertEqual(self.configure(self.a,TOKEN1,BOT1)[0],400)
        self.api1.webhook=''
        response=self.configure(self.a,TOKEN1,BOT1.upper())
        self.assertEqual(response[0],200)
        self.assertEqual(response[1]['bot_username'],BOT1)
        self.assertEqual(response[1]['mode'],'own')
        self.assertNotIn(TOKEN1,str(response))
        self.assertNotIn(TOKEN1.encode(),self.service.registry.read_bytes())
        self.assertFalse(self.status(self.b)['configured'])
        self.assertEqual(self.configure(self.b,TOKEN1,BOT1)[0],400)
        self.assertEqual(self.configure(self.a,TOKEN2,BOT2)[0],400)
        self.assertEqual(self.configure(self.b,TOKEN2,BOT2)[0],200)
        self.assertNotIn('deleteWebhook',self.api1.calls)

    def test_per_account_private_challenges_no_replay_and_rebinding(self):
        self.configure(self.a,TOKEN1,BOT1);self.configure(self.b,TOKEN2,BOT2)
        a,b=self.ids
        status,body,_=self.request('link',{},self.a)
        nonce=body['link'].split('=')[-1]
        challenge={'message':{'chat':{'id':123,'type':'group'},'from':{'id':123,'is_bot':False},'text':'/start '+nonce}}
        self.service.own[a].process_update(challenge)
        self.assertFalse(self.api1.sent)
        self.now+=601
        challenge['message']['chat']['type']='private'
        self.service.own[a].process_update(challenge)
        self.assertFalse(self.api1.sent)
        nonce,code=self.link(self.a,a,self.api1)
        self.assertEqual(self.request('confirm',{'code':code},self.a)[0],400)
        self.assertEqual(self.request('confirm',{'code':code},self.b)[0],400)
        self.link(self.b,b,self.api2) # Same end-user chat can be linked separately to different bots.
        self.assertEqual(self.request('remove_bot',{},self.a)[0],200)
        self.assertTrue(self.status(self.b)['connected'])
        self.assertFalse(self.status(self.a)['configured'])
        self.configure(self.a,TOKEN1,BOT1)
        self.assertFalse(self.status(self.a)['connected'])
        self.service.own[a].process_update({'message':{'chat':{'id':123,'type':'private'},'from':{'id':123,'is_bot':False},'text':'/start '+nonce}})
        self.assertEqual(len(self.api1.sent),1)

    def test_delivery_active_only_no_history_retry_restart(self):
        a,b=self.ids
        self.emit(a,MASTER,'old')
        self.configure(self.a,TOKEN1,BOT1);self.configure(self.b,TOKEN2,BOT2)
        self.link(self.a,a,self.api1);self.link(self.b,b,self.api2)
        self.api1.sent.clear();self.api2.sent.clear()
        self.emit(a,MASTER,'paused',active=False)
        self.service.own[a].delivery(a)
        self.base.tenant.get(a).store.toggle(MASTER,True)
        self.service.own[a].delivery(a)
        self.assertEqual(self.api1.sent,[])
        self.emit(a,MASTER,'new')
        self.emit(b,BUYER,'other')
        self.api1.retry=True
        self.service.own[a].delivery(a)
        self.service.own[b].delivery(b)
        self.assertEqual(len(self.api2.sent),1)
        self.assertEqual(self.api1.sent,[])
        self.now+=3
        self.service.own[a].delivery(a)
        self.assertEqual(len(self.api1.sent),1)
        self.service.close()
        self.open_service()
        self.assertTrue(self.status(self.a)['connected'])
        self.service.own[a].delivery(a)
        self.assertEqual(len(self.api1.sent),1)
        self.assertIn(MASTER,self.api1.sent[0]['text'])
        self.assertIn(BUYER,self.api2.sent[0]['text'])
        self.emit(a,MASTER,'new-again')
        self.service.own[a].delivery(a)
        self.assertEqual(len(self.api1.sent),2)

    def test_verification_rate_limit_and_independent_reservation(self):
        for _ in range(5):
            self.assertEqual(self.configure(self.a,TOKEN1,BOT2)[0],400)
        self.assertIn('Wait 10 minutes',self.configure(self.a,TOKEN1,BOT1)[1]['error'])
        self.assertEqual(self.api1.calls.count('getMe'),5)
        self.now+=601
        entered=threading.Event()
        release=threading.Event()
        outcome=[]
        original=self.api1.call
        def delayed(method,body):
            if method=='getMe':
                entered.set()
                if not release.wait(5):
                    raise AssertionError('Verification test timeout')
            return original(method,body)
        self.api1.call=delayed
        thread=threading.Thread(target=lambda:outcome.append(self.configure(self.a,TOKEN1,BOT1)))
        thread.start()
        self.assertTrue(entered.wait(2))
        try:
            self.assertFalse(self.status(self.a)['configured'])
            self.assertEqual(self.configure(self.b,TOKEN1,BOT1)[0],400)
            self.assertEqual(self.configure(self.b,TOKEN2,BOT2)[0],200)
            self.assertEqual(self.request('link',{},self.a)[0],400)
        finally:
            release.set()
            thread.join(6)
        self.assertEqual(outcome[0][0],200)
        self.assertFalse(thread.is_alive())

    def test_reset_cursor_on_watch_transition_drops_unsent_and_retry(self):
        a=self.ids[0]
        self.configure(self.a,TOKEN1,BOT1)
        self.link(self.a,a,self.api1)
        self.api1.sent.clear()
        self.emit(a,MASTER,'prepause')
        self.api1.retry=True
        self.service.own[a].delivery(a)
        self.base.tenant.get(a).store.toggle(MASTER,False)
        self.service.reset_cursor(a)
        self.emit(a,MASTER,'while-paused')
        self.service.reset_cursor(a)
        self.base.tenant.get(a).store.toggle(MASTER,True)
        self.now+=3
        self.service.own[a].delivery(a)
        self.assertFalse(self.api1.sent)
        self.emit(a,MASTER,'after-restart')
        self.service.own[a].delivery(a)
        self.assertEqual(len(self.api1.sent),1)

    def test_toggle_watch_watermark_keeps_events_created_during_start(self):
        a=self.ids[0]
        self.configure(self.a,TOKEN1,BOT1)
        self.link(self.a,a,self.api1)
        self.api1.sent.clear()
        self.emit(a,MASTER,'paused',active=False)
        store=self.base.tenant.get(a).store
        original=store.toggle
        def emit_after_toggle(address,active,*,active_limit):
            changed=original(address,active,active_limit=active_limit)
            if changed and active:self.emit(a,MASTER,'new-at-start')
            return changed
        store.toggle=emit_after_toggle
        self.assertTrue(self.service.toggle_watch(a,store,MASTER,True,active_limit=1))
        store.toggle=original
        self.service.own[a].delivery(a)
        self.assertEqual(len(self.api1.sent),1)
        self.emit(a,MASTER,'repeat-start')
        self.assertTrue(self.service.toggle_watch(a,store,MASTER,True,active_limit=1))
        self.service.own[a].delivery(a)
        self.assertEqual(len(self.api1.sent),2)
        store.add_watch(BUYER,'second')
        self.emit(a,MASTER,'failed-second-start')
        with self.assertRaises(ValueError):
            self.service.toggle_watch(a,store,BUYER,True,active_limit=1)
        self.service.own[a].delivery(a)
        self.assertEqual(len(self.api1.sent),3)
        self.emit(a,MASTER,'prestop')
        self.assertTrue(self.service.toggle_watch(a,store,MASTER,False,active_limit=1))
        self.assertTrue(self.service.toggle_watch(a,store,MASTER,True,active_limit=1))
        self.service.own[a].delivery(a)
        self.assertEqual(len(self.api1.sent),3)

if __name__=='__main__':unittest.main()
