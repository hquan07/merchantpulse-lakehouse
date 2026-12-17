import { chromium } from '@playwright/test';
import fs from 'node:fs';
const browser=await chromium.launch({headless:true});
try {
 const page=await browser.newPage({viewport:{width:1440,height:1000}});
 const errors=[];
 page.on('pageerror',e=>errors.push(e.message));
 await page.goto('http://127.0.0.1:8097/insights');
 await page.getByText('merchant có tín hiệu cần kiểm tra trong snapshot đã publish.',{exact:false}).waitFor({timeout:60000});
 await page.getByRole('table').waitFor();
 await page.screenshot({path:'/tmp/insights-desktop.png',fullPage:true});
 const desktopRows=await page.locator('tbody tr').count();
 await page.getByLabel('Nội dung').selectOption('segments');
 await page.getByText('Quy mô nhóm tại snapshot').waitFor();
 await page.getByRole('table').waitFor();
 await page.locator('tbody tr a').first().click();
 await page.getByRole('heading',{name:'Insight merchant',exact:true}).waitFor();
 await page.getByLabel('Merchant insights').getByText('Đang tải insight…').waitFor({state:'hidden'});
 await page.screenshot({path:'/tmp/insights-merchant.png',fullPage:true});
 await page.setViewportSize({width:390,height:844});
 await page.goto('http://127.0.0.1:8097/insights');
 await page.getByRole('table').waitFor();
 await page.screenshot({path:'/tmp/insights-mobile.png',fullPage:true});
 const overflow=await page.evaluate(()=>document.documentElement.scrollWidth>window.innerWidth);
 if(errors.length||overflow||desktopRows!==50) throw Error(JSON.stringify({errors,overflow,desktopRows}));
 fs.writeFileSync('../tools/insights/evidence/i4-browser.json',JSON.stringify({desktopRows,mobileOverflow:overflow,errors,merchantDrilldown:true},null,2)+'\n');
} finally {await browser.close();}
