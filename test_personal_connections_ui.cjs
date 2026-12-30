
const assert=require('node:assert/strict');
const {chromium,devices}=require('playwright');
const origin=process.env.ARES_TEST_ORIGIN;
(async()=>{
const browser=await chromium.launch({executablePath:process.env.ARES_TEST_CHROME,headless:true,args:['--disable-gpu']});
try {
 for(const [width,height] of [[1440,900],[390,844],[320,568]]){
  const mobile=width<600,ctx=await browser.newContext({...(mobile?{...devices['iPhone 13'],defaultBrowserType:undefined}:{}),viewport:{width,height},reducedMotion:'reduce'}),page=await ctx.newPage(),errors=[];
  page.on('pageerror',e=>errors.push(String(e)));
  const login=async name=>{await page.getByLabel('Username',{exact:true}).fill(name);await page.getByLabel('Password',{exact:true}).fill('fixture-password');await page.locator('#auth-submit').click();await page.locator('#dashboard-wallet-address').waitFor()};
  const settings=async()=>{if(mobile)await page.locator('#mobile-nav').selectOption('connections');else await page.locator('#nav').getByRole('button',{name:'Connections',exact:true}).click()};
  await page.goto(origin);await login('rpc_fixture');
  const theme=page.locator('#workspace-theme-select');
  await theme.selectOption('pink');
  assert.equal(await page.locator('body').getAttribute('data-workspace-theme'),'pink');
  if(mobile)await page.locator('#mobile-nav').selectOption('settings');else await page.locator('#nav').getByRole('button',{name:'Settings',exact:true}).click();
  assert.equal(await page.locator('#personal-connections').count(),0);
  assert.equal(await page.locator('.theme-option').count(),0);
  assert.equal(await theme.inputValue(),'pink');
  await settings();
  const panel=page.locator('#personal-connections');
  await panel.getByRole('button',{name:'Verify and connect RPC',exact:true}).waitFor();
  await panel.getByLabel('RPC API key or URL',{exact:true}).fill('fixture-key-1234567890');
  await panel.getByLabel('Request budget',{exact:true}).selectOption('4');
  await panel.getByRole('button',{name:'Verify and connect RPC',exact:true}).click();
  await panel.getByText('Configured: Helius | 4 requests/s',{exact:true}).waitFor();
  assert.equal(await panel.getByLabel('RPC API key or URL',{exact:true}).inputValue(),'');
  await panel.getByText('How to connect free Yellowstone gRPC',{exact:true}).click();
  await panel.getByRole('link',{name:'PublicNode Tokens',exact:true}).waitFor();
  assert.equal(await panel.getByLabel('Mainnet gRPC endpoint',{exact:true}).inputValue(),'solana-yellowstone-grpc.publicnode.com:443');
  await panel.getByLabel('Stream provider',{exact:true}).selectOption('helius');
  await panel.getByLabel('Mainnet gRPC endpoint',{exact:true}).fill('laserstream-mainnet-fra.helius-rpc.com:443');
  await panel.getByLabel('Stream API token',{exact:true}).fill('fixture-stream-token-123456');
  await panel.getByRole('button',{name:'Verify and connect stream',exact:true}).click();
  await panel.getByText('Configured provider: Helius LaserStream | Ready to start',{exact:true}).waitFor();
  assert.equal(await panel.getByLabel('Stream API token',{exact:true}).inputValue(),'');
  assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
  await page.locator('#logout').click();await login('empty_fixture');assert.equal(await theme.inputValue(),'green');await settings();
  await panel.getByText('Using shared RPC.',{exact:true}).waitFor();
  assert.equal(await panel.getByLabel('Stream API token',{exact:true}).inputValue(),'');
  assert.equal(await panel.getByRole('button',{name:'Use shared stream',exact:true}).count(),0);
  assert.deepEqual(errors,[]);
  await page.locator('#logout').click();await login('rpc_fixture');assert.equal(await theme.inputValue(),'pink');await settings();
  await panel.getByRole('button',{name:'Use shared stream',exact:true}).click();
  await panel.getByText(/Using shared stream when available/).waitFor();
  await panel.getByRole('button',{name:'Use shared RPC',exact:true}).click();
  await panel.getByText('Using shared RPC.',{exact:true}).waitFor();
  console.log(width+'px: RPC and paid stream forms, free guide, secret clearing, tenant switch and removal PASS');
  await ctx.close();
 }
}finally{await browser.close()}
})().catch(err=>{console.error(err);process.exitCode=1});
