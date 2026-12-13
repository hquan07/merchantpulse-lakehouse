/* Live, read-only browser checks. Requires an existing Playwright installation. */
const assert = require('node:assert/strict');
const { chromium } = require(process.env.PLAYWRIGHT_MODULE_PATH || 'playwright');
(async () => {
 const browser = await chromium.launch({headless:true, executablePath:process.env.CHROME_PATH || '/opt/google/chrome/chrome',args:['--no-sandbox']});
 const page = await browser.newPage({viewport:{width:1366,height:900}});
 const errors=[];page.on('pageerror',e=>errors.push(e.message));
 page.on('console',m=>{if(m.type()==='error'&&m.text().includes('Content Security Policy'))errors.push(m.text());});
 const origin=process.env.DASHBOARD_TEST_URL||'http://127.0.0.1:8091';
 async function ready(){await page.locator('#export').waitFor();await page.waitForFunction(()=>document.querySelector('#kpis button')&&!document.querySelector('#status.error')&&document.querySelector('#status').className!=='loading',null,{timeout:60000});}
 async function tab(name){await page.locator(`[data-tab="${name}"]`).click();await ready();}
 async function metric(name){await page.locator(`[data-metric="${name}"]`).click();}
 await page.goto(origin);await ready();
 const overviewKeys=await page.locator('[data-metric]').evaluateAll(es=>es.map(e=>e.dataset.metric));
 assert.deepEqual(overviewKeys,['revenue','txn_count','success_rate','failed_txn_count','pos_txn_count','qr_txn_count']);
 assert.equal(await page.locator('.kpi-group').count(),2);
 await metric('pos_txn_count');assert.match(await page.locator('#metric-detail').innerText(),/PAYMENT thành công qua POS/);
 await metric('txn_count');await page.locator('[data-day]').first().focus();
 assert.match(await page.locator('#point-detail').innerText(),/GD thành công/);
 await page.locator('[data-day]').first().press('Enter');await ready();
 let url=new URL(page.url());assert.equal(url.searchParams.get('start'),url.searchParams.get('end'));
 assert.equal(url.searchParams.get('period_type'),'D');
 await page.goBack();await ready();assert.equal(new URL(page.url()).searchParams.get('end'),'2026-11-30');
 await page.goForward();await ready();assert.equal(new URL(page.url()).searchParams.get('period_type'),'D');
 await page.goto(origin);await ready();await tab('pos');
 await metric('exception_count');await ready();assert.equal(new URL(page.url()).searchParams.get('recon_status'),'EXCEPTIONS');
 assert(!await page.locator('#tbody').innerText().then(t=>/(^|\s)MATCHED(\s|$)/.test(t)));
 await metric('core_amount');assert.match(await page.locator('#chart-extra').innerText(),/Tiền Core/);
 await page.locator('[data-bar]').first().press('Enter');await ready();
 assert.notEqual(new URL(page.url()).searchParams.get('recon_status'),'EXCEPTIONS');
 await page.goto(origin+'/?tab=region');await ready();
 await metric('txn_count');assert.match(await page.locator('#chart [data-bar]').first().getAttribute('aria-label'),/Xem khu vực/);
 await page.locator('[data-bar]').first().click();await ready();
 assert.equal(new URL(page.url()).searchParams.get('geo_level'),'DISTRICT');
 await page.locator('[data-bar]').first().click();await ready();assert(new URL(page.url()).searchParams.has('geo_code'));
 await page.goto(origin+'/?tab=merchant');await ready();await page.locator('[data-bar]').first().click();
 assert.equal(await page.locator('tr[data-selected="true"]').count(),1);
 await page.locator('#open-selected-profile').click();await page.locator('#profile .profile-grid').waitFor({timeout:60000});
 await page.goto(origin+'/?tab=sales');await ready();
 const salesKeys=await page.locator('[data-metric]').evaluateAll(es=>es.map(e=>e.dataset.metric));
 assert.deepEqual(salesKeys,['revenue','net_revenue','avg_ticket','refund_amount','refund_count','refund_rate']);
 assert.equal(await page.locator('.kpi-group').count(),2);
 await metric('refund_count');assert.match(await page.locator('#metric-detail').innerText(),/giao dịch hoàn thành công/);
 await metric('net_revenue');
 const day=await page.locator('[data-day]').first().getAttribute('data-day');await page.locator('[data-day]').first().click();await ready();
 assert.equal(new URL(page.url()).searchParams.get('start'),day);assert.equal(new URL(page.url()).searchParams.get('period_type'),'D');
 await page.reload();await ready();assert.equal(new URL(page.url()).searchParams.get('start'),day);
 const downloadPromise=page.waitForEvent('download');await page.locator('#export').click();const download=await downloadPromise;
 const stream=await download.createReadStream();let csv='';for await(const chunk of stream)csv+=chunk.toString();
 const rows=await page.locator('#tbody tr').count();assert(rows<=25);assert(csv.includes('store_id'));assert(csv.split('\r\n').length<=26);
 await page.setViewportSize({width:820,height:1180});assert(await page.locator('#kpis').evaluate(e=>e.getBoundingClientRect().right<=innerWidth));
 await page.screenshot({path:'/tmp/merchantpulse-interactive-tablet.png',fullPage:true});
 assert.deepEqual(errors,[]);await browser.close();console.log('PASS live browser: five tabs, keyboard, KPI, drill-down, URL reload, CSV, tablet bounds, no JS/CSP errors');
})().catch(e=>{console.error(e);process.exit(1);});
