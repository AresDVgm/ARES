
const assert=require('node:assert/strict');
const path=require('node:path');
const fs=require('node:fs');
const {chromium,devices}=require('playwright');
const origin=process.env.ARES_TEST_ORIGIN;
const out=path.join(__dirname,'output','playwright','final-polish');fs.mkdirSync(out,{recursive:true});
const pages=[['overview','Dashboard'],['connections','Connections'],['tokens','Tokens'],['graph','Clusters'],['investigation','Investigation'],['history','Cluster history'],['checkWallet','Check wallet'],['collections','Watchlists'],['settings','Settings'],['guide','User Guide']];
(async()=>{
 const browser=await chromium.launch({executablePath:process.env.ARES_TEST_CHROME,headless:true,args:['--disable-gpu']});
 try{
 for(const [width,height] of [[1440,900],[1280,720],[1024,768],[390,844],[320,568]]){
  const mobile=width<600,ctx=await browser.newContext({...(mobile?{...devices['iPhone 13'],defaultBrowserType:undefined}:{}),viewport:{width,height},reducedMotion:'reduce'}),page=await ctx.newPage(),errors=[];
  page.on('pageerror',e=>errors.push(String(e)));
  const capture=async (name,selector)=>{
    const m=await page.evaluate(selector=>{
      const root=document.querySelector(selector);
      const rect=root?.getBoundingClientRect();
      const shown=e=>{const b=e.getBoundingClientRect(),s=getComputedStyle(e);return b.width>0&&b.height>0&&s.visibility!=='hidden'&&s.display!=='none'&&!e.closest('[hidden]')};
      const controls=[...root.querySelectorAll('button,input,select,textarea')].filter(shown);
      const unlabeled=controls.filter(e=>!(e.getAttribute('aria-label')||e.getAttribute('aria-labelledby')||e.labels?.length||e.textContent?.trim()||e.title||e.placeholder)).map(e=>e.id||e.className||e.tagName);
      const small=controls.filter(e=>{const b=e.getBoundingClientRect();return b.width<24||b.height<24}).map(e=>e.textContent?.trim()||e.id||e.className);
      return {viewport:innerWidth,document:document.documentElement.scrollWidth,body:document.body.scrollWidth,rootWidth:rect?.width,rootScroll:root.scrollWidth,unlabeled,small};
    },selector);
    console.log(JSON.stringify({width,name,...m}));
    if([1440,390].includes(width))await page.screenshot({path:path.join(out,(process.env.ARES_POLISH_AFTER==='1'?'after-':'before-')+width+'-'+name+'.png')});
  };
  await page.goto(origin);await page.locator('#auth-submit').waitFor();
  await capture('home','#front');
  await page.goto(origin+'/#docs');await page.locator('#docs-page').getByRole('heading',{name:'Documentation',exact:true}).waitFor();await capture('docs','#docs-page');
  await page.locator('#docs-page').getByRole('link',{name:'Back to home',exact:true}).click();
  await page.getByLabel('Username',{exact:true}).fill('rpc_fixture');await page.getByLabel('Password',{exact:true}).fill('fixture-password');await page.locator('#auth-submit').click();await page.locator('#dashboard-wallet-address').waitFor();
  for(const [name,label] of pages){
   if(mobile)await page.locator('#mobile-nav').selectOption(name);else await page.locator('#nav').getByRole('button',{name:label,exact:true}).click();
   await page.locator('#workspace[data-section="'+name+'"]').waitFor();if(name==='connections')await page.locator('#personal-connections').getByRole('button',{name:'Verify and connect RPC',exact:true}).waitFor();
   await page.waitForTimeout(120);
   if(name==='tokens'&&process.env.ARES_POLISH_AFTER==='1'){
     const inspect=await page.getByRole('button',{name:'Inspect launch',exact:true}).first().boundingBox();
     assert.ok(inspect&&inspect.x+inspect.width<=width,'Inspect launch outside viewport');
   }
   if(name==='graph'&&process.env.ARES_POLISH_AFTER==='1'){
     const nodes=page.locator('.detailgraph [data-node-address]');
     assert.ok(await nodes.count()>1);
     const extent=await nodes.evaluateAll(es=>Math.max(...es.map(e=>Number(e.getAttribute('cx'))))-Math.min(...es.map(e=>Number(e.getAttribute('cx')))));
     assert.ok(extent>=200,'Sparse graph is cramped');
   }
   if(name==='checkWallet'&&process.env.ARES_POLISH_AFTER==='1'){
     const label=page.locator('.trace-toggle');
     const size=await label.boundingBox();assert.ok(size.height>=44);
     await label.click();assert.equal(await label.locator('input').isChecked(),true);
     await label.click();assert.equal(await label.locator('input').isChecked(),false);
   }
   await capture(name,'#workspace');
  }
  if(width===1440||width===390){
    for(const theme of ['red','neon','pink','green']){
      await page.locator('#workspace-theme-select').selectOption(theme);
      assert.equal(await page.locator('body').getAttribute('data-workspace-theme'),theme);
      if(mobile)await page.locator('#mobile-nav').selectOption('overview');else await page.locator('#nav').getByRole('button',{name:'Dashboard',exact:true}).click();
      await capture('theme-'+theme,'#workspace');
    }
  }
  console.log('ERRORS',width,JSON.stringify(errors));
  assert.deepEqual(errors,[]);
  await ctx.close();
 }
 }finally{await browser.close()}
})().catch(err=>{console.error(err);process.exitCode=1});
