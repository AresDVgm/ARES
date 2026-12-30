
const assert=require('node:assert/strict');
const {chromium,devices}=require('playwright');
const origin=process.env.ARES_TEST_ORIGIN;
(async()=>{
 const browser=await chromium.launch({executablePath:process.env.ARES_TEST_CHROME,headless:true,args:['--disable-gpu']});
 try{
 for(const [width,height] of [[1440,900],[390,844],[320,568]]){
  const mobile=width<600,ctx=await browser.newContext({...(mobile?{...devices['iPhone 13'],defaultBrowserType:undefined}:{}),viewport:{width,height},reducedMotion:'reduce'}),page=await ctx.newPage(),errors=[];
  page.on('pageerror',e=>errors.push(String(e)));
  await page.goto(origin+'/#docs');
  const docs=page.locator('#docs-page');
  await docs.getByRole('heading',{name:'Launch evidence and funding history',exact:true}).waitFor();
  await docs.getByRole('heading',{name:'4. Inspect a launch',exact:true}).waitFor();
  await docs.getByRole('heading',{name:'Does Inspect launch include every buyer?',exact:true}).waitFor();
  assert.ok((await docs.locator('[data-doc-language="en"]').textContent()).includes('do not prove that the same capital was reused'));
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
  await docs.getByRole('link',{name:'Back to home',exact:true}).click();
  await page.getByLabel('Username',{exact:true}).fill('launch_fixture');
  await page.getByLabel('Password',{exact:true}).fill('fixture-password');
  await page.locator('#auth-submit').click();await page.locator('#dashboard-wallet-address').waitFor();
  if(mobile)await page.locator('#mobile-nav').selectOption('guide');
  else await page.locator('#nav').getByRole('button',{name:'User Guide',exact:true}).click();
  await page.getByRole('heading',{name:'5. Use investigation tools',exact:true}).waitFor();
  await page.getByText('Inspect launch',{exact:true}).waitFor();
  assert.ok((await page.locator('.guide-content').textContent()).includes('Reopen Inspect launch to refresh the profile'));
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
  assert.deepEqual(errors,[]);
  console.log(width+'px: public documentation, in-app guide, accurate scope, no overflow PASS');
  await ctx.close();
 }
 }finally{await browser.close()}
})().catch(err=>{console.error(err);process.exitCode=1});
