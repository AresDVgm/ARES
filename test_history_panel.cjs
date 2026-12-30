const assert=require('node:assert/strict'),path=require('node:path'),fs=require('node:fs'),crypto=require('node:crypto');
const {chromium,devices}=require('playwright');
const origin='http://127.0.0.1:29996',file=path.join(__dirname,'web.html');
const html=fs.readFileSync(file,'utf8').replace(/\r\n/g,'\n'),script=html.match(/<script>([\s\S]+?)<\/script>/)[1];
const policy="default-src 'none'; script-src 'sha256-"+crypto.createHash('sha256').update(script).digest('base64')+"'; style-src 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; font-src 'self' data:; media-src data:";
(async()=>{const browser=await chromium.launch({executablePath:process.env.ARES_TEST_CHROME || undefined,headless:true,args:['--disable-gpu']});
try{for(const [width,height] of [[1440,900],[390,844],[320,568]]){
 const mobile=width<600,now=Math.floor(Date.now()/1000),master='3'.repeat(44);let auth=false;const actions=[];
 const event={id:1,kind:'accumulation',flow_role:'accumulation',ts:now-5,master,cluster:'Flow sample',wallet:master,to:master,signature:'2'.repeat(88),amount_sol:999.96,net_amount_sol:999.96,amount_semantics:'direct_ingress_gross',linked_amount_sol:29.9988,unlinked_amount_sol:969.9612,sender_count:4000,linked_count:120,unknown_count:3880,live:false,historical:true,confidence:'master',telegram:'off'};
 const state={watches:[{address:master,label:'Flow sample',active:true,status:'running'}],events:[event],tokens:[],clusters:[{master,cluster:'Flow sample',wallets:[{address:master,depth:0}],evidence_summary:{observed_edge_count:8000,observed_address_count:4001},observed_edges:[{sender:master,recipient:'4'.repeat(44),signature:'2'.repeat(88),amount_sol:0.25,sender_linked:true,recipient_linked:false}]}],logs:[],metrics:{wallets:1,clusters:1,tokens:0,signals:1},last_id:1,monitor_health:{worker_alive:true,backlog_entries:0,historical_scan:{window_sec:3600,jobs:[{master,address:master,status:'scanning',from_ts:now-3600,to_ts:now,processed:16,failed_skipped:984,pending:12,covered_from:null,covered_to:null}]}}};
 const ctx=await browser.newContext({...(mobile?{...devices['iPhone 13'],defaultBrowserType:undefined}:{}),viewport:{width,height},reducedMotion:'reduce'}),page=await ctx.newPage(),errors=[];page.on('pageerror',e=>errors.push(String(e)));
 await page.route(origin+'/**',async route=>{const u=new URL(route.request().url());if(u.pathname==='/')return route.fulfill({path:file,contentType:'text/html',headers:{'Content-Security-Policy':policy}});
 if(u.pathname==='/api/session')return route.fulfill({json:{authenticated:auth,username:auth?'tester':'',registration_enabled:true,beta:true,watch_limit:1,saved_limit:10,password_min_length:6,password_max_length:240}});
 if(u.pathname==='/api/login'){auth=true;return route.fulfill({json:{ok:true}})}
 if(u.pathname==='/api/state')return route.fulfill({json:{...state,events:Number(u.searchParams.get('after')||0)?[]:state.events}});
 if(u.pathname==='/api/history-control'){const b=route.request().postDataJSON();actions.push(b);const job=state.monitor_health.historical_scan.jobs[0];job.status=b.action==='pause'?'paused':b.action==='resume'?'scanning':'queued';return route.fulfill({json:{ok:true}})}
 if(u.pathname==='/api/telegram')return route.fulfill({json:{configured:false,connected:false,enabled:false,types:['accumulation']}});
 if(u.pathname==='/api/cluster-history')return route.fulfill({json:{master,events:[event],next_before:null}});
 return route.fulfill({status:404,json:{error:'Unexpected '+u.pathname}});});
 const nav=async(name,value)=>{if(mobile)await page.locator('#mobile-nav').selectOption(value);else await page.locator('#nav').getByRole('button',{name,exact:true}).click()};
 await page.goto(origin);await page.getByLabel('Username',{exact:true}).fill('tester');await page.getByLabel('Password',{exact:true}).fill('123456');await page.locator('#auth-submit').click();await page.locator('#dashboard-signals tbody tr').first().waitFor();
 await page.getByText('History: 0/1 completed | 16 processed',{exact:true}).waitFor();
 await page.locator('#dashboard-signals tbody tr').first().getByText(/Accumulation.*History/i).waitFor();
 await page.locator('.dashboard-log').getByRole('button',{name:'View all',exact:true}).click();
 await page.getByRole('heading',{name:'Historical scan',exact:true}).waitFor();
 await page.getByText('Coverage: Not yet established',{exact:true}).waitFor();
 await page.getByText('16 processed | 984 failed skipped | 12 pending',{exact:true}).waitFor();
 const pause=page.getByRole('button',{name:'Pause history',exact:true});await pause.click();
 await page.getByRole('button',{name:'Resume history',exact:true}).waitFor();
 assert.deepEqual(actions[0],{master,action:'pause'});
 await page.getByRole('button',{name:'Resume history',exact:true}).click();await page.getByRole('button',{name:'Pause history',exact:true}).waitFor();
 assert.deepEqual(actions[1],{master,action:'resume'});
 const job=state.monitor_health.historical_scan.jobs[0];Object.assign(job,{status:'partial',covered_from:now-600,covered_to:now});
 await page.getByText(/coverage incomplete/).waitFor();await page.getByRole('button',{name:'Extend history by 1 hour',exact:true}).click();
 await page.getByRole('button',{name:'Pause history',exact:true}).waitFor();assert.deepEqual(actions[2],{master,action:'extend'});
 assert.equal(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth),true);
 assert.deepEqual(errors,[]);await ctx.close();console.log(width+'px: historical scan progress, pause/resume/extend, no horizontal overflow PASS');
}}finally{await browser.close()}})().catch(e=>{console.error(e);process.exitCode=1});
