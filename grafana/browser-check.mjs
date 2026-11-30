// Optional real-browser check. Install Playwright in a local scratch directory;
// supply its index.mjs path through NETPROBE_PLAYWRIGHT, never vendor node_modules.
import fs from 'node:fs';
import assert from 'node:assert/strict';
const { chromium } = await import(process.env.NETPROBE_PLAYWRIGHT);
const base = process.env.NETPROBE_GRAFANA_URL;
const work = process.env.NETPROBE_GRAFANA_WORK;
const browser = await chromium.launch({headless:true, args:['--no-sandbox'], ...(process.env.NETPROBE_CHROMIUM ? {executablePath:process.env.NETPROBE_CHROMIUM}: {})});
try {
  const context = await browser.newContext({viewport:{width:1440,height:1100}});
  const login = await context.request.post(base+'/login', {data:{user:'admin',password:'local-admin-only'}});
  assert.equal(login.status(),200,await login.text());
  const page = await context.newPage();
  const errors=[]; const queries=[];
  const scrollDashboard = async () => {
    for(let i=0;i<3;i++) {
      await page.evaluate(()=>{for(const el of document.querySelectorAll('*')){if(el.clientWidth>800 && el.scrollHeight>el.clientHeight+100)el.scrollTop=el.scrollHeight;}});
      await page.waitForTimeout(400);
    }
  };
  page.on('pageerror',e=>errors.push(String(e)));
  page.on('response',async response=>{
    if(response.url().includes('/api/ds/query')) {
      try { const body=await response.json(); queries.push(body); for(const entry of Object.values(body.results||{})){if(entry.error)errors.push(entry.error);} } catch(e){errors.push(String(e));}
    }
  });
  for (const uid of ['netprobe-overview','netprobe-latency','netprobe-distribution','netprobe-matrix']) {
    const before=queries.length;
    await page.goto(`${base}/d/${uid}?from=1796036400000&to=1796040000000`, {waitUntil:'networkidle'});
    await page.waitForFunction(()=>document.body.innerText.includes('Reading this dashboard'));
    const close=page.getByRole('button',{name:'Close',exact:true});
    if(await close.count()) await close.first().click();
    await page.keyboard.press('Escape');
    // Grafana lazy-loads panels below the visible fold.
    await page.screenshot({path:`${work}/${uid}-top.png`,fullPage:true});
    await scrollDashboard();
    await page.waitForTimeout(800);
    assert.ok(queries.length>before,uid+' issued no datasource queries');
    const text=await page.locator('body').innerText();
    if(uid==='netprobe-latency') { assert.ok(text.includes('Actual IP transitions'), 'last detail panel did not render'); assert.ok(text.includes('::2'),'address transition did not render'); }
    fs.writeFileSync(`${work}/${uid}.txt`,text);
    await page.screenshot({path:`${work}/${uid}.png`,fullPage:true});
    assert.ok(!text.includes('An unexpected error happened'),text);
    console.log(uid,'browser query responses=',queries.length-before);
  }
  const selectedBefore=queries.length;
  await page.goto(`${base}/d/netprobe-latency?from=1796036400000&to=1796040000000&var-node=hk&var-region=west%27edge`,{waitUntil:'networkidle'});
  const close=page.getByRole('button',{name:'Close',exact:true});
  if(await close.count()) await close.first().click();
  await page.keyboard.press('Escape');
  await scrollDashboard();
  await page.waitForTimeout(500);
  let selectedRows=0;
  for(const response of queries.slice(selectedBefore))for(const entry of Object.values(response.results||{}))for(const frame of entry.frames||[]){
    const fields=frame.schema?.fields||[]; const index=fields.findIndex(f=>f.name==='region');
    if(index>=0){const values=frame.data.values[index];assert.ok(values.every(v=>v==="west'edge"));selectedRows+=values.length;}
  }
  assert.ok(selectedRows>0,'selected region with apostrophe produced no summary rows');
  console.log('browser selected-node and quoted-region interpolation passed');
  fs.writeFileSync(`${work}/browser-queries.json`,JSON.stringify(queries));
  fs.writeFileSync(`${work}/browser-errors.json`,JSON.stringify(errors));
  assert.deepEqual(errors,[]);
  console.log('browser rendering and template interpolation passed');
} finally { await browser.close(); }
