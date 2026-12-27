
"""Offline HTTP security checks for the invite-only beta."""
from contextlib import closing
import http.client
import json
import os
from pathlib import Path
import tempfile
import subprocess
import threading
import time
import unittest
from unittest.mock import patch
from urllib.parse import urlencode

from ares_beta import InviteGate, TenantMonitors, BetaServer, BetaRpc
from ares_web import COOKIE, SESSION_SECONDS
from test_web_chain import ACTOR, MINT, WALLET, encode

INVITE="synthetic-audit-invitation-2026"
PASSWORD="Synthetic-password'\"!2026"
PUBLIC_ORIGIN="https://audit.example.invalid"
PAGE=Path(__file__).with_name("web.html")


class SecurityAudit(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root=Path(self.temp.name)
        self.gate=InviteGate(root/"accounts.sqlite3",INVITE,max_users=3)
        self.tenants=TenantMonitors(root/"tenants",BetaRpc([]),offline=True)
        self.addCleanup(self.tenants.close)
        with patch.dict(os.environ,{"ARES_PERSONAL_TELEGRAM_TOKEN":"","ARES_PERSONAL_TELEGRAM_USERNAME":""}):
            self.server=BetaServer(("127.0.0.1",0),self.gate,self.tenants,PAGE,PUBLIC_ORIGIN)
        self.addCleanup(self.server.server_close)
        self.thread=threading.Thread(target=self.server.serve_forever,daemon=True)
        self.thread.start()
        self.addCleanup(self.server.shutdown)

    def request(self,method,path,body=None,cookie=None,headers=None):
        request_headers={"Host":self.server.host}
        if cookie:
            request_headers["Cookie"]=cookie
        if body is not None:
            request_headers.update({"Content-Type":"application/json","X-ARES-UI":"1","Origin":self.server.origin})
            if not isinstance(body,bytes):
                body=json.dumps(body).encode()
        if headers:
            for name,value in headers.items():
                if value is None:
                    request_headers.pop(name,None)
                else:
                    request_headers[name]=value
        with closing(http.client.HTTPConnection("127.0.0.1",self.server.server_address[1],timeout=5)) as connection:
            connection.request(method,path,body,request_headers)
            response=connection.getresponse()
            raw=response.read()
            result=json.loads(raw) if response.getheader("Content-Type","").startswith("application/json") else raw
            return response.status,result,dict(response.getheaders())

    def register(self,user,password=PASSWORD,invite=INVITE):
        return self.request("POST","/api/register",{"username":user,"password":password,"invite":invite})

    def account(self,user):
        status,body,headers=self.register(user)
        self.assertEqual(status,200)
        self.assertEqual(body["username"],user)
        return headers["Set-Cookie"].split(";")[0]

    def post(self,path,body,cookie):
        return self.request("POST",path,body,cookie)

    def test_anonymous_protected_read_and_write_routes(self):
        for path in ("/api/state","/api/telegram","/api/collections",
                     "/api/investigation?address="+ACTOR,"/api/cluster-history?master="+ACTOR):
            self.assertEqual(self.request("GET",path)[0],401,path)
        for path in ("/api/wallets","/api/wallets/start","/api/wallets/stop","/api/check",
                     "/api/holdings","/api/collections/create","/api/telegram/settings","/api/logout"):
            self.assertEqual(self.post(path,{},None)[0],401,path)
        self.assertFalse(self.request("GET","/api/session")[1]["authenticated"])

    def test_exact_origin_host_and_header_enforced(self):
        cookie=self.account("alice")
        for headers in ({"Origin":None},{"Origin":"https://evil.example.invalid"},
                        {"Origin":"null"},{"X-ARES-UI":None},{"Content-Type":"text/plain"},
                        {"Host":"localhost"},{ "Host":"audit.example.invalid.evil.example.invalid"}):
            self.assertEqual(self.request("POST","/api/wallets",{"address":ACTOR},cookie,headers)[0],403,headers)
        self.assertEqual(self.request("GET","/api/state",cookie=cookie,headers={"Origin":"https://evil.example.invalid"})[0],403)
        self.assertEqual(self.request("GET","/api/state",cookie=cookie)[1]["watches"],[])

    def test_auth_cookie_security_and_no_cache(self):
        cookie=self.account("alice")
        for path in ("/","/api/session","/api/state"):
            status,_,headers=self.request("GET",path,cookie=cookie)
            self.assertEqual(status,200)
            self.assertEqual(headers["Cache-Control"],"no-store")
            self.assertEqual(headers["X-Content-Type-Options"],"nosniff")
            self.assertEqual(headers["X-Frame-Options"],"DENY")
            self.assertEqual(headers["Referrer-Policy"],"no-referrer")
            self.assertIn("max-age=",headers["Strict-Transport-Security"])
            self.assertIn("frame-ancestors 'none'",headers["Content-Security-Policy"])
            self.assertNotIn("'unsafe-inline'"," ".join(headers["Content-Security-Policy"].split("script-src ")[1].split(";")[0].split()))
        status,_,headers=self.request("POST","/api/login",{"username":"alice","password":PASSWORD})
        self.assertEqual(status,200)
        for flag in ("Secure","HttpOnly","SameSite=Strict","Path=/","Max-Age="+str(SESSION_SECONDS)):
            self.assertIn(flag,headers["Set-Cookie"])
        self.assertNotEqual(headers["Set-Cookie"].split(";")[0],cookie)

    def test_password_invite_and_capacity(self):
        self.assertEqual(self.register("alice","123456")[0],400)
        self.assertEqual(self.register("alice","x"*241)[0],400)
        self.assertEqual(self.register("alice",invite="invalid")[0],400)
        self.account("alice")
        self.assertEqual(self.register("ALICE")[0],400)
        self.account("bravo");self.account("charlie")
        self.assertEqual(self.register("delta")[0],400)

    def test_password_quotes_literal_and_salted_digest(self):
        self.account("alice");self.account("bravo")
        self.assertEqual(self.request("POST","/api/login",{"username":"alice","password":"' OR '1'='1"})[0],401)
        self.assertEqual(self.request("POST","/api/login",{"username":"alice' OR '1'='1","password":PASSWORD})[0],401)
        self.assertEqual(self.request("POST","/api/login",{"username":"alice","password":PASSWORD})[0],200)
        with closing(self.gate.connect()) as db:
            rows=list(db.execute("SELECT salt,digest FROM accounts"))
        self.assertEqual(set(map(lambda row:len(row["salt"]),rows)),{16})
        self.assertEqual(set(map(lambda row:len(row["digest"]),rows)),{32})
        self.assertNotEqual(rows[0]["salt"],rows[1]["salt"])
        self.assertNotEqual(rows[0]["digest"],rows[1]["digest"])

    def test_session_rotation_revocation_and_expiry(self):
        old=self.account("alice")
        status,_,headers=self.request("POST","/api/login",{"username":"alice","password":PASSWORD},old)
        self.assertEqual(status,200)
        new=headers["Set-Cookie"].split(";")[0]
        self.assertNotEqual(new,old)
        self.assertEqual(self.request("GET","/api/state",cookie=old)[0],401)
        self.assertEqual(self.request("GET","/api/state",cookie=new)[0],200)
        status,_,headers=self.post("/api/logout",{},new)
        self.assertEqual(status,200)
        self.assertIn("Max-Age=0",headers["Set-Cookie"])
        self.assertEqual(self.request("GET","/api/state",cookie=new)[0],401)
        self.assertEqual(self.request("GET","/api/state",cookie=COOKIE+"=fake")[0],401)
        token=self.gate.verify("alice",PASSWORD)[0]
        with patch("ares_beta.time.monotonic",return_value=time.monotonic()+SESSION_SECONDS+1):
            self.assertFalse(self.gate.valid(token))

    def test_per_account_session_limit(self):
        self.account("alice")
        tokens=[self.gate.verify("alice",PASSWORD)[0] for _ in range(5)]
        self.assertFalse(self.gate.valid(tokens[0]))
        self.assertTrue(all(self.gate.valid(token) for token in tokens[1:]))

    def test_tenant_isolation_investigation_history_state_check(self):
        a,b=self.account("alice"),self.account("bravo")
        self.assertEqual(self.post("/api/wallets",{"address":ACTOR,"label":"alice private watch","account":"bravo","role":"admin"},a)[0],200)
        self.assertEqual(self.post("/api/wallets",{"address":MINT,"label":"bravo private watch"},b)[0],200)
        self.assertEqual([w["address"] for w in self.request("GET","/api/state",cookie=a)[1]["watches"]],[ACTOR])
        self.assertEqual([w["address"] for w in self.request("GET","/api/state",cookie=b)[1]["watches"]],[MINT])
        self.assertEqual(self.request("GET","/api/investigation?address="+ACTOR,cookie=b)[1]["matches"],[])
        self.assertEqual(self.request("GET","/api/cluster-history?master="+ACTOR,cookie=b)[0],404)
        self.assertEqual(self.request("GET","/api/cluster-history?master="+ACTOR,cookie=a)[0],200)
        self.assertEqual(self.post("/api/wallets/stop",{"address":ACTOR},b)[0],404)
        self.assertEqual(self.post("/api/holdings",{"master":ACTOR,"mint":WALLET},b)[0],400)
        self.assertEqual(self.post("/api/check",{"address":ACTOR,"trace":False,"account":"alice"},b)[1]["matches"],[])

    def test_collection_id_cross_tenant_mutations_denied(self):
        a,b=self.account("alice"),self.account("bravo")
        created=self.post("/api/collections/create",{"name":"Private collection","notes":"private notes"},a)
        self.assertEqual(created[0],200)
        item=created[1]["collections"][0]
        self.assertEqual(self.request("GET","/api/collections",cookie=b)[1],{"collections":[]})
        for action,args in (("rename",{"name":"oops"}),("delete",{}),("add",{"address":ACTOR}),("remove",{"address":ACTOR})):
            self.assertEqual(self.post("/api/collections/"+action,{"id":item["id"],**args},b)[0],404)
        self.assertEqual(self.request("GET","/api/collections",cookie=a)[1]["collections"][0]["name"],"Private collection")

    def test_sql_injection_like_names_remain_literal(self):
        cookie=self.account("alice")
        label="x'); DROP TABLE watches; --"
        self.assertEqual(self.post("/api/wallets",{"address":ACTOR,"label":label},cookie)[0],200)
        collection=self.post("/api/collections/create",{"name":label},cookie)
        self.assertEqual(collection[0],200)
        self.assertEqual(collection[1]["collections"][0]["name"],label)
        self.assertEqual(self.request("GET","/api/state",cookie=cookie)[1]["watches"][0]["label"],label)
        bad=urlencode({"master":ACTOR,"kind":"all' OR '1'='1"})
        self.assertEqual(self.request("GET","/api/cluster-history?"+bad,cookie=cookie)[0],400)

    def test_history_cursor_and_page_bounds(self):
        cookie=self.account("alice")
        self.assertEqual(self.post("/api/wallets",{"address":ACTOR},cookie)[0],200)
        for query in ("limit=0","limit=101","limit=999","kind=bogus","before=broken","master="+MINT):
            self.assertEqual(self.request("GET","/api/cluster-history?master="+ACTOR+"&"+query,cookie=cookie)[0],400)
        for cursor in ("-1","9007199254740992","NaN","x"):
            self.assertEqual(self.request("GET","/api/state?after="+cursor,cookie=cookie)[0],400)

    def test_watch_and_collection_bounds(self):
        cookie=self.account("alice")
        for i in range(1,11):
            self.assertEqual(self.post("/api/wallets",{"address":encode(bytes([i+30])*32)},cookie)[0],200)
        self.assertEqual(self.post("/api/wallets",{"address":encode(bytes([80])*32)},cookie)[0],400)
        self.assertEqual(self.post("/api/wallets",{"address":"invalid"},cookie)[0],400)
        self.assertEqual(self.post("/api/collections/create",{"name":"x"*49},cookie)[0],400)
        self.assertEqual(self.post("/api/collections/create",{"name":"x","notes":"x"*513},cookie)[0],400)
        for i in range(20):
            self.assertEqual(self.post("/api/collections/create",{"name":"series-"+str(i)},cookie)[0],200)
        self.assertEqual(self.post("/api/collections/create",{"name":"overflow"},cookie)[0],400)

    def test_body_bounds_and_generic_error(self):
        cookie=self.account("alice")
        for body in (b"{}",b"[]" ,b"not-json",b"{" + b"x"*9000+b"}"):
            self.assertEqual(self.post("/api/wallets",body,cookie)[0],400)
        self.assertEqual(self.post("/api/wallets",{"address":ACTOR,"label":"bad\x01"},cookie)[0],400)
        self.assertEqual(self.request("POST","/api/wallets",{"address":ACTOR},cookie,{"Transfer-Encoding":"chunked"})[0],400)
        self.assertEqual(self.request("GET","/unknown",cookie=cookie)[0],404)

    def test_login_and_lookup_rate_limit(self):
        cookie=self.account("alice")
        for _ in range(8):
            self.assertEqual(self.request("POST","/api/login",{"username":"alice","password":"incorrect"})[0],401)
        self.assertEqual(self.request("POST","/api/login",{"username":"alice","password":"incorrect"})[0],429)
        for _ in range(6):
            self.post("/api/check",{"address":ACTOR,"trace":True},cookie)
        self.assertEqual(self.post("/api/check",{"address":ACTOR,"trace":True},cookie)[0],429)

    def test_state_read_rate_limit_is_per_profile_and_session_independent(self):
        a,b=self.account("alice"),self.account("bravo")
        for _ in range(25):
            self.assertEqual(self.request("GET","/api/state",cookie=a)[0],200)
        self.assertEqual(self.request("GET","/api/state",cookie=a)[0],429)
        self.assertEqual(self.request("GET","/api/state",cookie=b)[0],200)
        login=self.request("POST","/api/login",{"username":"alice","password":PASSWORD})
        self.assertEqual(login[0],200)
        new_cookie=login[2]["Set-Cookie"].split(";")[0]
        self.assertEqual(self.request("GET","/api/state",cookie=new_cookie)[0],429)
        self.assertEqual(self.request("GET","/api/collections",cookie=a)[0],200)

    def test_investigation_reads_share_per_profile_budget(self):
        a,b=self.account("alice"),self.account("bravo")
        self.assertEqual(self.post("/api/wallets",{"address":ACTOR},a)[0],200)
        routes=["/api/collections","/api/investigation?address="+ACTOR,"/api/cluster-history?master="+ACTOR]
        for _ in range(10):
            for path in routes:
                self.assertEqual(self.request("GET",path,cookie=a)[0],200)
        self.assertEqual(self.request("GET","/api/collections",cookie=a)[0],429)
        self.assertEqual(self.request("GET","/api/investigation?address="+ACTOR,cookie=a)[0],429)
        self.assertEqual(self.request("GET","/api/collections",cookie=b)[0],200)
        self.assertEqual(self.request("GET","/api/state",cookie=a)[0],200)

    def test_global_auth_throttle_can_block_unrelated_account(self):
        self.account("alice")
        # This is an availability limitation, not an auth bypass or security success.
        for i in range(60):
            self.request("POST","/api/login",{"username":"fake-user-"+str(i),"password":"invalid"})
        self.assertEqual(self.request("POST","/api/login",{"username":"alice","password":PASSWORD})[0],429)

    def test_rpc_failure_redacts_synthetic_credentials(self):
        from web_runtime import Rpc, RpcFailure
        from urllib.error import URLError
        sentinel="fixture-private-secret-never-print"
        rpc=Rpc(["https://mainnet.helius-rpc.com/?api-key="+sentinel],interval=.35)
        with patch.object(rpc,"_request",side_effect=URLError("failure "+sentinel)):
            with self.assertRaises(RpcFailure) as failure:
                rpc.call("getSlot",[])
        self.assertNotIn(sentinel,str(failure.exception))

    def test_loopback_only_and_no_short_passwords_public(self):
        with self.assertRaises(ValueError):
            BetaServer(("0.0.0.0",0),self.gate,self.tenants,PAGE)
        with self.assertRaises(ValueError):
            BetaServer(("127.0.0.1",0),self.gate,self.tenants,PAGE,"http://bad.example.invalid")
        local=InviteGate(Path(self.temp.name)/"local.sqlite3",INVITE,password_min_length=6)
        with self.assertRaises(ValueError):
            BetaServer(("127.0.0.1",0),local,self.tenants,PAGE,PUBLIC_ORIGIN)

    def test_offline_browser_xss_logout_and_tenant_switch(self):
        node_home=Path.home()/".cache/codex-runtimes/codex-primary-runtime/dependencies/node"
        node=node_home/"bin/node.exe"
        chrome=Path(r"C:\Program Files\Google\Chrome\Application\chrome.exe")
        if not node.is_file() or not chrome.is_file():
            self.skipTest("Bundled Chromium/Playwright unavailable")
        a,b=self.account("alice"),self.account("bravo")
        marker='<img src=x onerror=alert(1)>'
        self.post("/api/wallets",{"address":ACTOR,"label":marker},a)
        self.post("/api/wallets",{"address":MINT,"label":"bravo-only-watch"},b)
        with patch.dict(os.environ,{"ARES_PERSONAL_TELEGRAM_TOKEN":"","ARES_PERSONAL_TELEGRAM_USERNAME":""}):
            local=BetaServer(("127.0.0.1",0),self.gate,self.tenants,PAGE)
        self.addCleanup(local.server_close)
        thread=threading.Thread(target=local.serve_forever,daemon=True);thread.start()
        self.addCleanup(local.shutdown)
        script=r"""
const assert=require('node:assert/strict');
const {chromium}=require(process.argv[1]);
const origin=process.argv[2],password=process.argv[3],marker=process.argv[4];
(async()=>{const browser=await chromium.launch({executablePath:process.argv[5],headless:true,
args:['--disable-gpu','--disable-background-networking','--no-default-browser-check']});
try {
 const context=await browser.newContext({reducedMotion:'reduce'}),page=await context.newPage();
 let dialogs=0;page.on('dialog',d=>{dialogs++;void d.dismiss()});
 await context.route('**/*',r=>r.request().url().startsWith(origin+'/')?r.continue():r.abort());
 async function login(name){await page.getByLabel('Username',{exact:true}).fill(name);
  await page.getByLabel('Password',{exact:true}).fill(password);
  await page.locator('#auth-submit').click();
  await page.waitForFunction(()=>auth&&snapshot.watches.length===1);}
 await page.goto(origin+'/');await login('alice');
 await page.evaluate(()=>go('wallets'));
 await page.getByText(marker,{exact:true}).first().waitFor();
 assert.equal(await page.locator('img[src="x"]').count(),0);
 assert.equal(dialogs,0);
 await page.locator('#logout').click();
 await page.waitForFunction(()=>!auth);
 assert.equal(await page.evaluate(()=>snapshot.watches.length),0);
 assert.equal(await page.getByText(marker,{exact:true}).count(),0);
 await login('bravo');await page.evaluate(()=>go('wallets'));
 await page.getByText('bravo-only-watch',{exact:true}).first().waitFor();
 assert.equal(await page.getByText(marker,{exact:true}).count(),0);
 assert.equal(dialogs,0);
} finally { await browser.close(); }
})().catch(error=>{console.error(error.message);process.exit(1)});
"""
        process=subprocess.run([str(node),"-e",script,str(node_home/"node_modules/playwright"),
                                local.origin,PASSWORD,marker,str(chrome)],
                               capture_output=True,text=True,timeout=35)
        self.assertEqual(process.returncode,0,process.stderr[:500])

    def test_personal_bot_token_binding_and_database_tamper_fail_closed(self):
        from personal_bots import PersonalBotSubscriptions
        from yellowstone_credentials import _crypt
        from test_personal_bots import FakeApi, TOKEN1, TOKEN2, BOT1, BOT2
        if os.name!="nt":
            self.skipTest("DPAPI fixture targets Windows")
        a,b=self.account("alice"),self.account("bravo")
        ids=[self.gate.identity(cookie.split("=",1)[1])["id"] for cookie in (a,b)]
        apis={TOKEN1:FakeApi(10001,BOT1),TOKEN2:FakeApi(10002,BOT2)}
        root=Path(self.temp.name)/"audit-personal"
        service=PersonalBotSubscriptions(root/"shared.sqlite3",self.tenants,offline=True,
                                         cipher=_crypt,api_factory=apis.__getitem__)
        self.addCleanup(service.close)
        self.server.personal_telegram=service
        for cookie,token,username,other in ((a,TOKEN1,BOT1,ids[1]),(b,TOKEN2,BOT2,ids[0])):
            response=self.post("/api/telegram/configure",{"username":username,"token":token,"account":other},cookie)
            self.assertEqual(response[0],200)
            self.assertNotIn(token,str(response))
        self.assertEqual(self.request("GET","/api/telegram",cookie=a)[1]["bot_username"],BOT1)
        self.assertEqual(self.request("GET","/api/telegram",cookie=b)[1]["bot_username"],BOT2)
        for token in (TOKEN1,TOKEN2):
            self.assertNotIn(token.encode(),service.registry.read_bytes())
        # Copying another account's encrypted row cannot open its credential.
        service.own.clear()
        with service.db() as db:
            first=db.execute("SELECT ciphertext FROM bots WHERE account=?",(ids[0],)).fetchone()[0]
            db.execute("UPDATE bots SET ciphertext=? WHERE account=?",(first,ids[1]))
        outcome=self.request("GET","/api/telegram",cookie=b)
        self.assertEqual(outcome[0],200)
        self.assertFalse(outcome[1]["configured"])
        self.assertNotIn(TOKEN1,str(outcome))
        self.assertEqual(self.request("GET","/api/telegram",cookie=a)[1]["bot_username"],BOT1)

    def test_dashboard_source_safe_dom_and_epoch(self):
        text=PAGE.read_text(encoding="utf-8-sig")
        self.assertNotIn("innerHTML",text)
        self.assertNotIn("insertAdjacentHTML",text)
        self.assertIn("function signedOut(){epoch++;auth=false",text)
        self.assertIn("main.replaceChildren()",text)
        self.assertIn("if(generation!==epoch)return",text)
        self.assertIn("cache:'no-store'",text)


if __name__=="__main__":
    unittest.main()

