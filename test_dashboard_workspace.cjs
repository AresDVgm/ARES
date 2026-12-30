const assert=require('node:assert/strict'),path=require('node:path'),fs=require('node:fs'),crypto=require('node:crypto');
const {chromium,devices}=require('playwright');
const origin='http://127.0.0.1:29996',file=path.join(__dirname,'web.html');
const html=fs.readFileSync(file,'utf8').replace(/\r\n/g,'\n');const script=html.match(/<script>([\s\S]+?)<\/script>/)[1];
const policy="default-src 'none'; script-src 'sha256-"+crypto.createHash('sha256').update(script).digest('base64')+"'; style-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; font-src 'self' data:; media-src data:";
(async()=>{const browser=await chromium.launch({executablePath:process.env.ARES_TEST_CHROME || undefined,headless:true,args:['--disable-gpu']});
for(const [width,height] of [[1440,900],[390,844],[320,568]]){
 const now=Math.floor(Date.now()/1000),master='3'.repeat(44),other='4'.repeat(44),newWallet='5'.repeat(44),sig='2'.repeat(88),mint='6'.repeat(44);
 const watches=[{label:'Primary watch',address:master,active:true,status:'running'},{label:'Research watch',address:other,active:false,status:'paused'}];
 const events=[];let id=1;const values=[1,4,2,7,5,11,3,8,7,12,8,15],types=['sol','sol','distribution','launch','buy','sell'];
 for(let bucket=0;bucket<12;bucket++)for(let n=0;n<values[bucket];n++){const kind=types[(n+bucket)%types.length];events.push({id:id++,kind,ts:now-(12-bucket)*7200+(n+1)*120,detected_at:now-(12-bucket)*7200+(n+1)*120+2,master,cluster:'Primary watch',wallet:other,to:master,signature:sig,mint:kind==='sol'?null:mint,amount_sol:kind==='sol'?1.5:null,quantity:'1000000',decimals:6,confidence:'corroborated',venue:'pump.fun',telegram:'off',live:bucket===11});}
 const live_activity={from_ts:now-299,to_ts:now,interval_sec:20,buckets:Array.from({length:15},(_,i)=>i===14?{launch:3,buy:1}: {})};
 const state={watches,events,live_activity,tokens:[],clusters:[],logs:[{ts:now,level:'info',message:'Yellowstone confirmed stream connected.'},{ts:now-16,level:'info',message:'Wallet subscriptions updated.'},{ts:now-25,level:'info',message:'Historical recovery completed.'},{ts:now-40,level:'info',message:'Funding evidence recorded.'},{ts:now-64,level:'info',message:'Monitor started.'}],metrics:{wallets:21,clusters:2,tokens:13,signals:events.length},last_id:id,stream_status:'connected',monitor_health:{worker_alive:true,backlog_entries:0,oldest_pending_age_sec:null,commitment:'confirmed'}};
 const mobile=width<600,ctx=await browser.newContext({...(mobile?{...devices['iPhone 13'],defaultBrowserType:undefined}:{}),viewport:{width,height},reducedMotion:'reduce'}),page=await ctx.newPage(),errors=[];let auth=false;const calls=[];
 page.on('pageerror',e=>errors.push(String(e)));page.on('console',m=>{if(m.type()==='error')errors.push(m.text())});
 await page.route(origin+'/**',async route=>{
  const u=new URL(route.request().url());if(u.pathname==='/')return route.fulfill({path:file,contentType:'text/html',headers:{'Content-Security-Policy':policy}});
  if(u.pathname==='/api/session')return route.fulfill({json:{authenticated:auth,username:auth?'preview':'',registration_enabled:true,beta:true,watch_limit:1,saved_limit:10,password_min_length:6,password_max_length:240}});
  if(u.pathname==='/api/login'){auth=true;return route.fulfill({json:{ok:true}})}
  if(u.pathname==='/api/state')return route.fulfill({json:state});
  if(u.pathname==='/api/wallets'){const b=route.request().postDataJSON();calls.push(['add',b]);watches.push({label:b.label||'New watch',address:b.address,active:false,status:'paused'});return route.fulfill({json:{ok:true}})}
  if(['/api/wallets/start','/api/wallets/stop'].includes(u.pathname)){const b=route.request().postDataJSON(),watch=watches.find(w=>w.address===b.address);calls.push([u.pathname,b]);watch.active=u.pathname.endsWith('/start');watch.status=watch.active?'running':'paused';return route.fulfill({json:{ok:true}})}
  return route.fulfill({status:404,json:{error:'Unexpected '+u.pathname}});
 });
 await page.goto(origin);await page.getByLabel('Username',{exact:true}).fill('preview');await page.getByLabel('Password',{exact:true}).fill('123456');await page.locator('#auth-submit').click();
 await page.locator('.dash-chart-count').waitFor();await page.waitForFunction(()=>document.querySelector('.dash-chart-count')?.textContent.includes('83')||document.querySelector('.metric[data-key=signals] b')?.textContent!=='Unknown');await page.waitForTimeout(300);
 assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
 assert.equal(await page.locator('.metric[data-key=tokens] b').textContent(),'13');
 assert.equal(await page.locator('.dash-stream').textContent(),'Yellowstone connected');
 assert.deepEqual(await page.locator('#nav button').allTextContents(),['Dashboard','Connections','Tokens','Clusters','Investigation','Cluster history','Check wallet','Watchlists','Settings','User Guide']);
 assert.deepEqual(await page.locator('#mobile-nav option').allTextContents(),['Dashboard','Connections','Tokens','Clusters','Inspect','History','Check','Watchlists','Settings','Guide']);
 assert.deepEqual(await page.locator('#mobile-dock button').allTextContents(),['Dashboard','Inspect','History','Lists']);

 assert.equal(await page.locator('.dash-chart-count').textContent(),'4live events');
 // Mark the screenshots, not the application, as a synthetic preview.
 await page.evaluate(()=>{const crumb=document.querySelector('#crumb');crumb.textContent='Dashboard · Sample data';});
 await page.locator('#dashboard-wallet-address').fill(newWallet);
 await page.getByLabel('Label',{exact:true}).fill('Test watch');
 // Live refresh must not clear input even while signal data changes.
 state.logs.unshift({ts:now+1,level:'info',message:'Preview refresh.'});await page.waitForTimeout(1200);
 assert.equal(await page.locator('#dashboard-wallet-address').inputValue(),newWallet);
 await page.getByRole('button',{name:'Add wallet',exact:true}).click();
 await page.waitForFunction((id)=>document.querySelector('#dashboard-saved-wallet')?.value===id,newWallet);
 assert.deepEqual(calls[0],['add',{address:newWallet,label:'Test watch'}]);assert.equal(await page.locator('#dashboard-wallet-address').inputValue(),'');
 await page.locator('#dashboard-saved-wallet').selectOption(master);await page.locator('#dashboard-watch-toggle').click();await page.waitForFunction(()=>document.querySelector('#dashboard-watch-toggle')?.textContent==='Start monitoring');
 await page.locator('#dashboard-saved-wallet').selectOption(newWallet);await page.locator('#dashboard-watch-toggle').click();await page.waitForFunction(()=>document.querySelector('#dashboard-watch-toggle')?.textContent==='Pause monitoring');
 assert.equal(calls[1][0],'/api/wallets/stop');assert.equal(calls[2][0],'/api/wallets/start');
 await page.locator('#dashboard-wallet-address').fill('7'.repeat(44));
 await page.locator('.event-table button').first().click();assert.equal(await page.locator('#dashboard-wallet-address').inputValue(),'7'.repeat(44));assert.ok((await page.locator('#event-detail').textContent()).includes('Chain time (UTC)'));
 state.events.push({...state.events.at(-1),id:999,kind:'launch',ts:now,detected_at:now,cluster:'Live update test'});state.metrics.signals++;state.last_id=999;state.live_activity.buckets[14].launch++;
 await page.waitForFunction(()=>document.querySelector('.event-table tbody tr')?.textContent.includes('Live update test'));
 assert.equal(await page.locator('#dashboard-wallet-address').inputValue(),'7'.repeat(44));
 assert.equal(await page.locator('.dash-chart-count').textContent(),'5live events');
 assert.equal(await page.locator('#alert-stack .alert-pop').count(),1);
 assert.equal(await page.locator('#alert-stack').locator('.mint-address').count(),0);
 assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
 assert.deepEqual(errors,[]);await ctx.close();console.log(width+'px: add, pause, start, live refresh, signal detail, no horizontal overflow PASS');
}
await browser.close()})().catch(err=>{console.error(err);process.exit(1)});
