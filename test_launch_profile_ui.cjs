
const assert=require('node:assert/strict');
const {chromium,devices}=require('playwright');
const origin=process.env.ARES_TEST_ORIGIN;
(async()=>{
const browser=await chromium.launch({executablePath:process.env.ARES_TEST_CHROME,headless:true,args:['--disable-gpu']});
try {
 for(const [width,height] of [[1440,900],[390,844],[320,568]]){
  const mobile=width<600,ctx=await browser.newContext({...(mobile?{...devices['iPhone 13'],defaultBrowserType:undefined}:{}),viewport:{width,height},reducedMotion:'reduce'}),page=await ctx.newPage(),errors=[];
  page.on('pageerror',e=>errors.push(String(e)));
  const login=async user=>{
    await page.getByLabel('Username',{exact:true}).fill(user);
    await page.getByLabel('Password',{exact:true}).fill('fixture-password');
    await page.locator('#auth-submit').click();
    await page.locator('#dashboard-wallet-address').waitFor();
  };
  const tokens=async()=>{if(mobile)await page.locator('#mobile-nav').selectOption('tokens');else await page.locator('#nav').getByRole('button',{name:'Tokens',exact:true}).click()};
  await page.goto(origin);await login('launch_fixture');await tokens();
  await page.getByRole('button',{name:'Inspect launch',exact:true}).first().click();
  await page.getByText('Linked buyers within 5 minutes: 2',{exact:true}).waitFor();
  await page.getByText('Shared funding sources before launch: 1',{exact:true}).waitFor();
  await page.getByText('Previous observed launches by this creator: 1',{exact:true}).waitFor();
  assert.equal(await page.locator('.launch-profile details').count(),2);
  await page.locator('.launch-profile details summary').first().click();
  assert.equal(await page.locator('.launch-profile details[open]').count(),1);
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
  await page.getByRole('button',{name:'Close',exact:true}).click();
  assert.equal(await page.locator('.launch-profile').count(),0);
  await page.getByRole('button',{name:'Inspect launch',exact:true}).first().click();
  await page.getByText('Linked buyers within 5 minutes: 2',{exact:true}).waitFor();
  await page.locator('#logout').click();
  await login('empty_fixture');await tokens();
  assert.equal(await page.locator('.launch-profile').count(),0);
  assert.equal(await page.getByRole('button',{name:'Inspect launch',exact:true}).count(),0);
  assert.deepEqual(errors,[]);
  console.log(width+'px: real HTTP, evidence, expanded path, close, logout and tenant switch PASS');
  await ctx.close();
 }
} finally {await browser.close()}
})().catch(err=>{console.error(err);process.exitCode=1});
