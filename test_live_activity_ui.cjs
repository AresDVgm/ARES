const assert=require('node:assert/strict'),path=require('node:path'),fs=require('node:fs'),crypto=require('node:crypto');
const {chromium,devices}=require('playwright');
const origin='http://127.0.0.1:29995',file=path.join(__dirname,'web.html');
const html=fs.readFileSync(file,'utf8').replace(/\r\n/g,'\n'),script=html.match(/<script>([\s\S]+?)<\/script>/)[1];
const policy="default-src 'none'; script-src 'sha256-"+crypto.createHash('sha256').update(script).digest('base64')+"'; style-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; font-src 'self' data:; media-src data:";
(async()=>{
 const browser=await chromium.launch({executablePath:process.env.ARES_TEST_CHROME || undefined,headless:true,args:['--disable-gpu']});
 try{for(const [width,height] of [[1440,900],[390,844],[320,568]]){
  const n=Math.floor(Date.now()/1000),master='3'.repeat(44),sender='4'.repeat(44),sig='2'.repeat(88);
  const event=(id,kind,live=true,label='BABY')=>({id,kind,ts:n,detected_at:n,master,cluster:label,wallet:sender,to:master,signature:sig,amount_sol:0.048,transfer_count:192,sender_count:99,recipient_count:12,evidence:[{signature:sig}],confidence:'weak',telegram:'off',live,historical:!live});
  const events=[event(1,'accumulation',false,'Initial signal')],buckets=Array.from({length:15},()=>({}));let auth=false;const errors=[];
  const ctx=await browser.newContext({...(width<600?{...devices['iPhone 13'],defaultBrowserType:undefined}:{}),viewport:{width,height},reducedMotion:'reduce'}),page=await ctx.newPage();
  page.on('pageerror',e=>errors.push(String(e)));
  await page.route(origin+'/**',async route=>{
   const u=new URL(route.request().url()),after=Number(u.searchParams.get('after')||0);
   if(u.pathname==='/')return route.fulfill({path:file,contentType:'text/html',headers:{'Content-Security-Policy':policy}});
   if(u.pathname==='/api/session')return route.fulfill({json:{authenticated:auth,username:auth?'tester':'',registration_enabled:true,beta:true,watch_limit:1,saved_limit:10,password_min_length:6,password_max_length:240}});
   if(u.pathname==='/api/login'){auth=true;return route.fulfill({json:{ok:true}})}
   if(u.pathname==='/api/state')return route.fulfill({json:{watches:[{address:master,label:'BABY',active:true,status:'running'}],events:events.filter(e=>e.id>after).reverse(),last_id:events.at(-1).id,live_activity:{from_ts:n-299,to_ts:n,interval_sec:20,buckets},tokens:[],clusters:[],logs:[],metrics:{wallets:1,clusters:1,tokens:0,signals:events.length},stream_status:'connected'}});
   return route.fulfill({status:404,json:{error:'Unexpected '+u.pathname}});
  });
  await page.goto(origin);await page.getByLabel('Username',{exact:true}).fill('tester');await page.getByLabel('Password',{exact:true}).fill('123456');await page.locator('#auth-submit').click();
  await page.locator('#event-detail').getByText('Initial signal',{exact:true}).waitFor();assert.equal(await page.locator('#alert-stack').isVisible(),false);
  for(let id=2;id<=12;id++)events.push(event(id,id%2?'accumulation':'distribution'));
  events.push(event(13,'launch',false,'Historical launch'));buckets[14]={accumulation:5,distribution:6,sol:12};
  await page.waitForFunction(()=>document.querySelector('.dash-chart-count')?.textContent==='23live events');
  const popup=page.locator('#alert-stack .alert-pop');await popup.waitFor();assert.equal(await popup.count(),1);
  assert.match(await popup.textContent(),/11 new signals/);assert.match(await popup.textContent(),/BABY/);
  assert.ok(!(await popup.textContent()).includes('Connection evidence'));assert.ok(!(await popup.textContent()).includes(sig));
  assert.ok((await popup.boundingBox()).height<180);
  await popup.screenshot({path:path.join(__dirname,'alert-compact-'+width+'.png')});
  await popup.getByRole('button',{name:'Details',exact:true}).click();
  await page.locator('#event-detail').getByText('BABY',{exact:true}).waitFor();
  assert.equal(await page.locator('#alert-stack').isVisible(),false);
  assert.equal(await page.locator('.event-table tbody tr').count(),13);
  events.push(event(14,'accumulation'));buckets[14].accumulation++;
  await popup.waitFor();assert.equal(await popup.count(),1);
  await page.mouse.move(10,10);await page.waitForTimeout(9000);
  assert.equal(await page.locator('#alert-stack').isVisible(),false);
  assert.equal(await page.locator('.event-table tbody tr').count(),14);assert.deepEqual(errors,[]);
  await ctx.close();console.log(width+'px: auto details, live chart, burst + historical suppression, one compact alert, auto dismiss PASS');
 }}finally{await browser.close()}
})().catch(err=>{console.error(err);process.exit(1)});
