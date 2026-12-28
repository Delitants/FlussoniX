import {test,expect} from '@playwright/test';
import dgram from 'node:dgram';
import fs from 'node:fs';
import path from 'node:path';

test.beforeEach(async({page})=>{await page.goto('/admin/');await page.getByLabel('Username').fill(process.env.FLUSSONIX_ADMIN_USER||'admin');await page.getByLabel('Password',{exact:true}).fill(process.env.FLUSSONIX_ADMIN_PASSWORD!);await page.getByRole('button',{name:'Sign in',exact:true}).click();await expect(page.getByRole('heading',{name:'Streams',exact:true})).toBeVisible();});
test('named balancers have friendly direct and staged Cluster controls',async({page})=>{
 let balancers:any[]=[];
 const peer={hostname:'ui-test-cdn',api_url:'https://api.example.invalid',public_payload_url:'https://cdn.example.invalid'};
 await page.route('**/streamer/api/v3/config?full=true',async route=>{
  await route.fulfill({status:200,json:{streams:[],templates:[],sources:[],peers:[peer],auth_backends:[],balancers}});
 });
 await page.route('**/streamer/api/v3/cluster/balancers**',async route=>{
  const url=new URL(route.request().url()),method=route.request().method();
  if(method==='GET')return route.fulfill({status:200,json:{balancers}});
  const name=decodeURIComponent(url.pathname.split('/').at(-1)||'');
  if(method==='PUT'){const row=route.request().postDataJSON();delete row.$reset;
   balancers=[...balancers.filter(item=>item.name!==name),{...row,name}];
   return route.fulfill({status:200,json:{...row,name}})}
  if(method==='DELETE'){balancers=balancers.filter(item=>item.name!==name);return route.fulfill({status:204});}
  return route.fulfill({status:405});
 });
 await page.route('**/streamer/api/v3/config',async route=>{
  if(route.request().method()==='PUT')balancers=route.request().postDataJSON().balancers||[];
  await route.fulfill({status:200,json:{}});
 });
 await page.getByRole('button',{name:'Cluster',exact:true}).click();
 await page.getByRole('button',{name:'Balancers',exact:true}).click();
 await page.getByRole('button',{name:'Add balancer',exact:true}).click();
 await page.getByLabel('Balancer name',{exact:true}).fill('lb-ui');
 await page.getByLabel('Selection mode',{exact:true}).selectOption('usage');
 await page.getByLabel('CDN server 1',{exact:true}).selectOption('ui-test-cdn');
 await page.getByLabel('Maximum bitrate 1',{exact:true}).fill('41943040');
 await expect(page.getByRole('dialog').locator('textarea')).toHaveCount(0);
 await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('cell',{name:'lb-ui',exact:true})).toBeVisible();
 await expect(page.getByRole('row').filter({has:page.getByRole('cell',{name:'lb-ui',exact:true})})).toContainText('Lowest uplink usage');
 await expect(page.getByRole('region',{name:'Named HTTP routing'})).toContainText('Unavailable or stale peer measurements exclude that CDN');
 expect(balancers[0]).toMatchObject({name:'lb-ui',mode:'usage',servers:[{name:'ui-test-cdn',max_bitrate:41943040}]});
 await page.getByRole('button',{name:'Config',exact:true}).click();
 await page.getByRole('button',{name:'Balancers',exact:true}).click();
 const row=page.getByRole('row').filter({has:page.getByRole('cell',{name:'lb-ui',exact:true})});
 await row.getByRole('button',{name:'Edit',exact:true}).click();
 await page.getByLabel('Selection mode',{exact:true}).selectOption('clients');
 await page.getByLabel('Countries 1',{exact:true}).fill('SE');
 await page.getByLabel('Default country fallback 1',{exact:true}).check();
 await expect(page.getByText('Country rules require a local GeoIP Country or City database configured at startup.')).toBeVisible();
 await page.getByRole('button',{name:'Stage changes',exact:true}).click();
 expect(balancers[0].mode).toBe('usage');
 await page.getByRole('button',{name:'Validate',exact:true}).click();
 await page.getByRole('button',{name:'Save & apply',exact:true}).click();
 await expect(page.locator('.notice[role=status]')).toContainText('saved and applied');
 expect(balancers[0]).toMatchObject({mode:'clients',servers:[{countries:['SE'],countries_default:true}]});
 await page.getByRole('button',{name:'Cluster',exact:true}).click();
 await page.getByRole('button',{name:'Balancers',exact:true}).click();
 page.once('dialog',dialog=>dialog.accept());
 await page.getByRole('row').filter({has:page.getByRole('cell',{name:'lb-ui',exact:true})}).getByRole('button',{name:'Delete',exact:true}).click();
 await expect(page.getByRole('cell',{name:'lb-ui',exact:true})).toHaveCount(0);
 expect(balancers).toEqual([]);
});
test('view role sees balancer policy without edit actions or peer keys',async({page})=>{
 await page.route('**/flussonix/api/v1/node',async route=>{
  await route.fulfill({status:200,json:{name:'owned-node',role:'lb',management_role:'view'}});
 });
 await page.route('**/streamer/api/v3/config?full=true',async route=>{
  await route.fulfill({status:200,json:{streams:[],templates:[],sources:[],auth_backends:[],
   peers:[{hostname:'ui-view-cdn',api_url:'https://api.example.invalid',public_payload_url:'https://cdn.example.invalid',cluster_key:'owned-private-peer-key'}],
   balancers:[{name:'lb-view',mode:'clients',servers:[{name:'ui-view-cdn'}]}]}});
 });
 await page.getByRole('button',{name:'Cluster',exact:true}).click();
 await page.getByRole('button',{name:'Balancers',exact:true}).click();
 await expect(page.getByRole('cell',{name:'lb-view',exact:true})).toBeVisible();
 await expect(page.getByRole('button',{name:'Add balancer',exact:true})).toHaveCount(0);
 await expect(page.getByRole('button',{name:'Edit',exact:true})).toHaveCount(0);
 await expect(page.getByRole('button',{name:'Delete',exact:true})).toHaveCount(0);
 await expect(page.locator('main')).not.toContainText('owned-private-peer-key');
 await page.getByRole('button',{name:'Config',exact:true}).click();
 await page.getByRole('button',{name:'Balancers',exact:true}).click();
 await expect(page.getByRole('cell',{name:'lb-view',exact:true})).toBeVisible();
 await expect(page.getByRole('button',{name:'Add balancer',exact:true})).toHaveCount(0);
 await expect(page.getByRole('button',{name:'Stage changes',exact:true})).toHaveCount(0);
 await expect(page.getByRole('button',{name:'Save & apply',exact:true})).toHaveCount(0);
 await expect(page.getByRole('button',{name:'Edit',exact:true})).toHaveCount(0);
 await expect(page.getByRole('button',{name:'Remove',exact:true})).toHaveCount(0);
});
test('named balancer form persists through the real management API',async({page,request})=>{
 const suffix=Date.now().toString(36),peer='ui-named-cdn-'+suffix,name='ui-named-lb-'+suffix;
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const peerUrl='/streamer/api/v3/cluster/peers/'+peer,balancerUrl='/streamer/api/v3/cluster/balancers/'+name;
 try{
  const created=await request.put(peerUrl,{headers,data:{$reset:true,api_url:'http://127.0.0.1:1',public_payload_url:'https://cdn.example.invalid'}});
  expect(created.ok(),await created.text()).toBeTruthy();
  await page.getByRole('button',{name:'Cluster',exact:true}).click();
  await expect(page.getByRole('cell',{name:peer,exact:true})).toBeVisible();
  await page.getByRole('button',{name:'Balancers',exact:true}).click();
  await page.getByRole('button',{name:'Add balancer',exact:true}).click();
  await page.getByLabel('Balancer name',{exact:true}).fill(name);
  await page.getByLabel('Selection mode',{exact:true}).selectOption('usage');
  await page.getByLabel('CDN server 1',{exact:true}).selectOption(peer);
  await page.getByLabel('Maximum bitrate 1',{exact:true}).fill('0');
  await expect(page.getByRole('dialog').locator('textarea')).toHaveCount(0);
  await page.getByRole('button',{name:'Save',exact:true}).click();
  await expect(page.getByRole('cell',{name,exact:true})).toBeVisible();
  let saved=await(await request.get(balancerUrl,{headers})).json();
  expect(saved).toMatchObject({name,mode:'usage',servers:[{name:peer,max_bitrate:0}]});
  await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
  await page.getByLabel('Selection mode',{exact:true}).selectOption('clients');
  await page.getByRole('button',{name:'Save',exact:true}).click();
  await expect(page.getByRole('dialog')).toHaveCount(0);
  saved=await(await request.get(balancerUrl,{headers})).json();
  expect(saved.mode).toBe('clients');
 }finally{
  await request.delete(balancerUrl,{headers});
  await request.delete(peerUrl,{headers});
 }
});
test('IPTV forms create packages and subscribers without JSON fields',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const suffix=Date.now().toString(36),channel='ui-iptv-channel-'+suffix,pack='ui-iptv-package-'+suffix,subscriber='ui-iptv-subscriber-'+suffix;
 await request.put('/streamer/api/v3/iptv',{headers,data:{}});await request.delete('/streamer/api/v3/iptv',{headers});
 expect((await request.put('/streamer/api/v3/streams/'+channel,{headers,data:{$reset:true,static:false,inputs:[{url:'testsrc://'}],on_play:'iptv://'}})).ok()).toBeTruthy();
 await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'IPTV',exact:true}).click();
 await page.getByRole('button',{name:'Enable IPTV',exact:true}).click();
 await page.getByRole('button',{name:'Add package',exact:true}).click();await page.getByLabel('Package name',{exact:true}).fill(pack);
 await page.getByLabel(channel,{exact:true}).check();await expect(page.getByRole('dialog').locator('textarea')).toHaveCount(0);
 await page.getByRole('button',{name:'Save package',exact:true}).click();await expect(page.getByRole('cell',{name:pack,exact:true})).toBeVisible();
 await page.getByRole('button',{name:'Subscribers',exact:true}).click();await page.getByRole('button',{name:'Add subscriber',exact:true}).click();
 await page.getByLabel('Subscriber name',{exact:true}).fill(subscriber);await page.getByLabel(pack,{exact:true}).check();
 await page.getByLabel('Maximum sessions on this node',{exact:true}).fill('2');await page.getByLabel('Expires at (UTC)',{exact:true}).fill('2099-01-01T00:00');
 await expect(page.getByRole('dialog').locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Save subscriber',exact:true}).click();
 await expect(page.getByRole('dialog')).toHaveCount(0);
 const saved=await(await request.get('/streamer/api/v3/iptv/subscribers/'+subscriber,{headers})).json();
 expect(saved.packages).toEqual([pack]);expect(saved.max_sessions).toBe(2);expect(saved.flussonix_expires_at).toBe('2099-01-01T00:00:00Z');expect(saved.token.length).toBeGreaterThanOrEqual(32);
 const row=page.getByRole('row').filter({has:page.getByRole('cell',{name:subscriber,exact:true})});await expect(row).toContainText('••••');await expect(row).not.toContainText(saved.token);
 expect(await row.evaluate(element=>element.outerHTML)).not.toContain(saved.token);
 await row.getByRole('button',{name:'Reveal token',exact:true}).click();await expect(row).toContainText(saved.token);
 await page.getByRole('button',{name:'Packages',exact:true}).click();await page.getByRole('button',{name:'Subscribers',exact:true}).click();await expect(row).not.toContainText(saved.token);
 await row.getByRole('button',{name:'Reveal token',exact:true}).click();await expect(row).toContainText(saved.token);
 await row.getByRole('button',{name:'Hide token',exact:true}).click();await expect(row).not.toContainText(saved.token);
 await page.context().grantPermissions(['clipboard-read','clipboard-write']);await row.getByRole('button',{name:'Copy token',exact:true}).click();
 expect(await page.evaluate(()=>navigator.clipboard.readText())).toBe(saved.token);
 await row.getByRole('button',{name:'Copy playlist link',exact:true}).click();expect(await page.evaluate(()=>navigator.clipboard.readText())).toContain('/tv/playlists/'+subscriber+'?token='+encodeURIComponent(saved.token));
 await expect(page.getByText('Limits apply separately on each node.')).toBeVisible();
 await row.getByRole('button',{name:'Edit',exact:true}).click();await expect(page.getByLabel('Subscriber token',{exact:true})).toHaveValue('');
 await page.getByRole('button',{name:'Generate new token on save',exact:true}).click();await page.getByRole('button',{name:'Save subscriber',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
 const rotated=await(await request.get('/streamer/api/v3/iptv/subscribers/'+subscriber,{headers})).json();expect(rotated.token).not.toBe(saved.token);
 page.once('dialog',dialog=>dialog.accept());await row.getByRole('button',{name:'Delete',exact:true}).click();await expect(row).toHaveCount(0);await expect(page.getByRole('status')).toContainText('viewers');
});
test('IPTV HA keeps unsaved package fields after a revision conflict',async({page})=>{
 await page.route('**/flussonix/api/v1/node',async route=>{
  const response=await route.fetch();const node=await response.json();
  node.iptv_cluster={mode:'authority',backend:'postgresql',ready:true,database_ready:true,catalog_revision:1,
   capacity:{active_sessions:0,max_sessions:100000,operation_count:0,max_operations:200000},export_healthy:false};
  await route.fulfill({response,json:node});
 });
 let revision=1,attempts=0;const headersSeen:string[]=[];let packages:{name:string;channels:string[]}[]=[];
 await page.route('**/streamer/api/v3/iptv**',async route=>{
  const request=route.request(),url=new URL(request.url()),method=request.method();
  const etag=`"${revision}"`;const base='/streamer/api/v3/iptv';
  if(url.pathname===base&&method==='GET')return route.fulfill({status:200,headers:{etag},json:{}});
  if(url.pathname===base+'/packages'&&method==='GET')return route.fulfill({status:200,headers:{etag},json:{packages}});
  if(url.pathname===base+'/subscribers'&&method==='GET')return route.fulfill({status:200,headers:{etag},json:{subscribers:[]}});
  if(url.pathname.startsWith(base+'/packages/')&&method==='PUT'){
   headersSeen.push(request.headers()['if-match']||'');attempts++;
   if(attempts===1){revision=2;return route.fulfill({status:412,headers:{etag:'"2"'},json:{errors:[{message:'IPTV catalog revision changed'}]}})}
   if(request.headers()['if-match']!==`"${revision}"`)return route.fulfill({status:428,json:{errors:[{message:'IPTV catalog revision required'}]}});
   const name=decodeURIComponent(url.pathname.slice((base+'/packages/').length));const body=request.postDataJSON();
   packages=[{name,channels:body.channels}];revision++;
   return route.fulfill({status:200,headers:{etag:`"${revision}"`},json:packages[0]});
  }
  return route.fulfill({status:404,json:{errors:[{message:'unknown IPTV request'}]}});
 });
 await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'IPTV',exact:true}).click();
 await expect(page.getByText('Local export needs attention')).toBeVisible();
 await page.getByRole('button',{name:'Add package',exact:true}).click();await page.getByLabel('Package name',{exact:true}).fill('kept-package');
 await page.getByRole('button',{name:'Save package',exact:true}).click();
 await expect(page.getByRole('dialog')).toBeVisible();await expect(page.getByLabel('Package name',{exact:true})).toHaveValue('kept-package');
 await expect(page.getByRole('dialog').getByRole('alert')).toContainText('Catalog changed');
 await page.getByRole('button',{name:'Refresh catalog to retry',exact:true}).click();
 await page.getByRole('button',{name:'Save package',exact:true}).click();
 await expect(page.getByRole('dialog')).toHaveCount(0);await expect(page.getByRole('cell',{name:'kept-package',exact:true})).toBeVisible();
 expect(headersSeen).toEqual(['"1"','"2"']);
});
test('IPTV HA live authority protects a concurrent editor and masks view-role tokens',async({page,request,browser})=>{
 test.skip(!process.env.FLUSSONIX_HA_UI_READY_FILE,'Separate owned PostgreSQL authority fixture is not running');
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const root=await request.get('/streamer/api/v3/iptv',{headers});expect(root.status()).toBe(404);
 expect(root.headers()['etag']).toBe('"0"');
 const enable=await request.put('/streamer/api/v3/iptv',{headers:{...headers,'If-Match':'"0"'},data:{}});expect(enable.ok()).toBeTruthy();
 const channel='ha-ui-channel-'+Date.now(),pack='ha-ui-package-'+Date.now(),subscriber='ha-ui-subscriber-'+Date.now();
 expect((await request.put('/streamer/api/v3/streams/'+channel,{headers,data:{$reset:true,static:false,inputs:[{url:'testsrc://'}]}})).ok()).toBeTruthy();
 const created=await request.put('/streamer/api/v3/iptv/packages/'+pack,{headers:{...headers,'If-Match':'"1"'},data:{channels:[]}});
 expect(created.ok()).toBeTruthy();expect(created.headers()['etag']).toBe('"2"');
 await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'IPTV',exact:true}).click();
 await expect(page.getByRole('region',{name:'IPTV HA health'})).toContainText('Catalog revision');
 const row=page.getByRole('row').filter({has:page.getByRole('cell',{name:pack,exact:true})});
 await row.getByRole('button',{name:'Edit',exact:true}).click();await page.getByLabel(channel,{exact:true}).check();
 const other=await request.put('/streamer/api/v3/iptv/packages/'+pack,{headers:{...headers,'If-Match':'"2"'},data:{channels:[]}});
 expect(other.ok()).toBeTruthy();expect(other.headers()['etag']).toBe('"3"');
 await page.getByRole('button',{name:'Save package',exact:true}).click();
 await expect(page.getByRole('dialog').getByRole('alert')).toContainText('Catalog changed');
 await expect(page.getByLabel(channel,{exact:true})).toBeChecked();
 await page.getByRole('button',{name:'Refresh catalog to retry',exact:true}).click();
 await page.getByRole('button',{name:'Save package',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
 const saved=await request.get('/streamer/api/v3/iptv/packages/'+pack,{headers});expect((await saved.json()).channels).toEqual([channel]);
 const member=await request.put('/streamer/api/v3/iptv/subscribers/'+subscriber,{headers:{...headers,'If-Match':'"4"'},data:{packages:[pack],token:'ha-ui-owned-secret-token'}});
 expect(member.ok()).toBeTruthy();
 const view=await browser.newPage();try{
  await view.goto('/admin/');await view.getByLabel('Username').fill(process.env.FLUSSONIX_VIEW_USER||'viewer');
  await view.getByLabel('Password',{exact:true}).fill(process.env.FLUSSONIX_VIEW_PASSWORD!);
  await view.getByRole('button',{name:'Sign in',exact:true}).click();
  await view.getByRole('button',{name:'Config',exact:true}).click();await view.getByRole('button',{name:'IPTV',exact:true}).click();
  await view.getByRole('button',{name:'Subscribers',exact:true}).click();
  const viewerRow=view.getByRole('row').filter({has:view.getByRole('cell',{name:subscriber,exact:true})});
  await expect(viewerRow).toContainText('[redacted]');await expect(viewerRow).not.toContainText('ha-ui-owned-secret-token');
  await expect(viewerRow.getByRole('button',{name:'Reveal token',exact:true})).toHaveCount(0);
 }finally{await view.close();}
});
test('stream editor offers the built-in IPTV viewer policy',async({page,request})=>{
 const name='ui-iptv-policy-'+Date.now();
 await page.getByRole('button',{name:'Add stream',exact:true}).click();await page.getByLabel('Stream name',{exact:true}).fill(name);
 await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');await page.getByLabel('Authorization policy',{exact:true}).selectOption('iptv');
 await expect(page.getByLabel('Callback URL',{exact:true})).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(saved.on_play.url||saved.on_play).toBe('iptv://');
});
test('IPTV subscriber fields validate inline and disabling explains viewer revocation',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 await request.put('/streamer/api/v3/iptv',{headers,data:{}});
 await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'IPTV',exact:true}).click();
 await page.getByRole('button',{name:'Subscribers',exact:true}).click();await page.getByRole('button',{name:'Add subscriber',exact:true}).click();
 await page.getByLabel('Subscriber name',{exact:true}).fill('ui-invalid-'+Date.now());await page.getByLabel('Maximum sessions on this node',{exact:true}).fill('0');
 await page.getByRole('button',{name:'Save subscriber',exact:true}).click();await expect(page.getByRole('dialog').getByRole('alert')).toContainText('positive');
 await page.getByRole('button',{name:'Cancel',exact:true}).click();
 await page.getByRole('button',{name:'Disable IPTV',exact:true}).click();await expect(page.getByRole('status')).toContainText('viewers');
 expect((await request.get('/streamer/api/v3/iptv',{headers})).status()).toBe(404);
 await page.getByRole('button',{name:'Enable IPTV',exact:true}).click();
});
test('IPTV view role cannot reveal redacted subscriber tokens',async({page,request,browser})=>{
 test.skip(!process.env.FLUSSONIX_VIEW_PASSWORD,'Owned fixture has no view-role account');
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const pack='ui-view-package-'+Date.now(),subscriber='ui-view-subscriber-'+Date.now();
 await request.put('/streamer/api/v3/iptv',{headers,data:{}});await request.put('/streamer/api/v3/iptv/packages/'+pack,{headers,data:{channels:[]}});
 await request.put('/streamer/api/v3/iptv/subscribers/'+subscriber,{headers,data:{packages:[pack],token:'ui-view-secret-'+Date.now()}});
 const view=await browser.newPage();try{
  await view.goto('/admin/');await view.getByLabel('Username').fill(process.env.FLUSSONIX_VIEW_USER||'viewer');await view.getByLabel('Password',{exact:true}).fill(process.env.FLUSSONIX_VIEW_PASSWORD!);
  await view.getByRole('button',{name:'Sign in',exact:true}).click();await view.getByRole('button',{name:'Config',exact:true}).click();await view.getByRole('button',{name:'IPTV',exact:true}).click();
  await view.getByRole('button',{name:'Subscribers',exact:true}).click();const row=view.getByRole('row').filter({has:view.getByRole('cell',{name:subscriber,exact:true})});
  await expect(row).toContainText('[redacted]');await expect(row.getByRole('button',{name:'Reveal token',exact:true})).toHaveCount(0);await expect(row.getByRole('button',{name:'Copy token',exact:true})).toHaveCount(0);await expect(row.getByRole('button',{name:'Edit',exact:true})).toHaveCount(0);
 }finally{await view.close();}
});
test('IPTV playlist action is absent without a configured public origin',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const pack='ui-no-origin-package-'+Date.now(),subscriber='ui-no-origin-subscriber-'+Date.now();
 await request.put('/streamer/api/v3/iptv',{headers,data:{}});await request.put('/streamer/api/v3/iptv/packages/'+pack,{headers,data:{channels:[]}});
 await request.put('/streamer/api/v3/iptv/subscribers/'+subscriber,{headers,data:{packages:[pack],token:'ui-no-origin-secret-'+Date.now()}});
 await page.route('**/flussonix/api/v1/node',async route=>{const response=await route.fetch();const node=await response.json();node.iptv_public_origin=null;await route.fulfill({response,json:node})});
 await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'IPTV',exact:true}).click();
 await page.getByRole('button',{name:'Subscribers',exact:true}).click();const row=page.getByRole('row').filter({has:page.getByRole('cell',{name:subscriber,exact:true})});
 await expect(row).toBeVisible();await expect(row.getByRole('button',{name:'Copy playlist link',exact:true})).toHaveCount(0);
 await expect(page.getByText('Set the IPTV public origin at startup')).toBeVisible();
});
test('IPTV remains reachable from mobile Configuration',async({page})=>{
 test.setTimeout(12000);
 await page.setViewportSize({width:375,height:800});await page.getByRole('button',{name:'Config',exact:true}).click();
 await page.getByRole('button',{name:'IPTV',exact:true}).click();await expect(page.getByRole('heading',{name:'IPTV',exact:true})).toBeVisible();
});
test('IPTV screen warns when a CDN lacks cluster authority',async({page})=>{
 await page.route('**/flussonix/api/v1/node',async route=>{
  const response=await route.fetch();const node=await response.json();
  node.iptv_cluster={mode:'missing_authority',configured:false,ready:false,reason:'IPTV authority is required for cluster session limits'};
  await route.fulfill({response,json:node});
 });
 await page.getByRole('button',{name:'Config',exact:true}).click();
 await page.getByRole('button',{name:'IPTV',exact:true}).click();
 await expect(page.getByRole('alert')).toContainText('authority is required');
 await expect(page.getByRole('button',{name:'Enable IPTV',exact:true})).toHaveCount(0);
});
test('IPTV HA client shows each authority state without local catalog edits',async({page})=>{
 await page.route('**/flussonix/api/v1/node',async route=>{
  const response=await route.fetch();const node=await response.json();
  node.iptv_cluster={mode:'client',configured:true,ready:true,connected:true,origins:[
   {origin:'https://authority-one.example/',reachable:false,ready:false,refused:false},
   {origin:'https://authority-two.example/',reachable:true,ready:true,refused:false}
  ]};await route.fulfill({response,json:node});
 });
 await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'IPTV',exact:true}).click();
 await expect(page.getByRole('region',{name:'IPTV authority origins'})).toContainText('authority-one.example');
 await expect(page.getByRole('region',{name:'IPTV authority origins'})).toContainText('authority-two.example');
 await expect(page.getByRole('button',{name:'Add package',exact:true})).toHaveCount(0);
});
test('View IPTV health distinguishes hidden authority slots without exposing URLs',async({page})=>{
 const duplicateKeys:string[]=[];
 page.on('console',message=>{if(message.type()==='error'&&message.text().includes('same key'))duplicateKeys.push(message.text())});
 await page.route('**/flussonix/api/v1/node',async route=>{
  const response=await route.fetch();const node=await response.json();
  node.management_role='view';
  node.iptv_cluster={mode:'client',configured:true,ready:true,connected:true,origins:[
   {origin:'https://[redacted]',reachable:false,ready:false,refused:false},
   {origin:'https://[redacted]',reachable:true,ready:true,refused:false}
  ]};await route.fulfill({response,json:node});
 });
 await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'IPTV',exact:true}).click();
 const health=page.getByRole('region',{name:'IPTV authority origins'});
 await expect(health.locator('p')).toHaveCount(2);
 await expect(health.locator('p').nth(0)).toContainText('Authority 1 · Unreachable');
 await expect(health.locator('p').nth(1)).toContainText('Authority 2 · Ready');
 await expect(health).not.toContainText('https://[redacted]');
 expect(duplicateKeys).toEqual([]);
});
test('status strip reports the running server version and follows node status updates',async({page,request})=>{
 const health=await(await request.get('/health')).json();
 expect(typeof health.version).toBe('string');expect(health.version.length).toBeGreaterThan(0);
 await expect(page.locator('.status-strip .right')).toContainText(`v${health.version}`);
 let version:string|undefined='9.8.7-rc.2';
 await page.route('**/flussonix/api/v1/node',async route=>{
  const response=await route.fetch();const data=await response.json();
  if(version===undefined)delete data.version;else data.version=version;
  await route.fulfill({response,json:data});
 });
 await page.getByRole('button',{name:'Config',exact:true}).click();
 await expect(page.locator('.status-strip .right')).toContainText('v9.8.7-rc.2');
 version=undefined;
 await page.getByRole('button',{name:'Cluster',exact:true}).click();
 await expect(page.locator('.status-strip .right')).toContainText('Version unavailable');
 await expect(page.locator('.status-strip .right')).not.toContainText('v9.8.7-rc.2');
});
test('Config shows actual HTTP and HTTPS listeners with startup guidance',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const node=await(await request.get('/flussonix/api/v1/node',{headers})).json();
 await page.getByRole('button',{name:'Config',exact:true}).click();
 const delivery=page.getByRole('region',{name:'HTTP delivery'});
 await expect(delivery).toBeVisible();
 await expect(delivery).toContainText(node.http_delivery?.http||'Not enabled');
 await expect(delivery).toContainText(node.http_delivery?.https||'Not enabled');
 await expect(delivery).toContainText('startup options');
 await expect(delivery.locator('input,textarea')).toHaveCount(0);
});
test('Config shows readable SRT playback state without exposing startup secrets',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const node=await(await request.get('/flussonix/api/v1/node',{headers})).json();
 await page.getByRole('button',{name:'Config',exact:true}).click();
 const playback=page.getByRole('region',{name:'SRT playback',exact:true});await expect(playback).toBeVisible();
 await expect(playback).toContainText(node.srt_playback?.listen||'Not enabled');await expect(playback).toContainText('startup options');await expect(playback).toContainText('Ticket playback');await expect(playback).toContainText('Direct tokens');await expect(playback.locator('input,textarea')).toHaveCount(0);
 if(node.srt_playback?.enabled){await expect(playback).toContainText(node.srt_playback.encrypted?'Encrypted':'Plaintext');await expect(playback).toContainText(`${node.srt_playback.latency_ms} ms`);}
 await page.route('**/flussonix/api/v1/node',async route=>{const response=await route.fetch();const data=await response.json();data.srt_playback={enabled:false,listen:null,encrypted:false,passphrase:'owned-never-rendered-secret'};await route.fulfill({response,json:data});});
 await expect(playback).toContainText('Not enabled');await expect(playback).toContainText('Needs encrypted SRT listener');await expect(page.getByText('owned-never-rendered-secret',{exact:false})).toHaveCount(0);
});
test('Config explains SRT ticket readiness and explicit direct-token exposure',async({page})=>{
 await page.route('**/flussonix/api/v1/node',async route=>{const response=await route.fetch();const data=await response.json();data.http_delivery={http:'127.0.0.1:18210',https:'127.0.0.1:18443'};data.srt_playback={enabled:true,listen:'0.0.0.0:9998',public_url:'srt://cdn.example:9998',encrypted:true,direct_tokens_allowed:true,latency_ms:120,client_limit:128,clients:0,passphrase:'owned-never-rendered-secret'};await route.fulfill({response,json:data});});
 await page.getByRole('button',{name:'Config',exact:true}).click();const playback=page.getByRole('region',{name:'SRT playback',exact:true});
 await expect(playback).toContainText('srt://cdn.example:9998');await expect(playback).toContainText('Ticket playback');await expect(playback).toContainText('Ready');await expect(playback).toContainText('Direct tokens');await expect(playback).toContainText('Allowed');await expect(playback).toContainText('--srt-play-allow-direct-token');await expect(playback).not.toContainText('owned-never-rendered-secret');
});
test('Config marks wildcard SRT listener without public URL as ticket unavailable',async({page})=>{
 await page.route('**/flussonix/api/v1/node',async route=>{const response=await route.fetch();const data=await response.json();data.http_delivery={http:'127.0.0.1:18210',https:'127.0.0.1:18443'};data.srt_playback={enabled:true,listen:'[::]:9998',public_url:null,encrypted:true,direct_tokens_allowed:false,latency_ms:120,client_limit:128,clients:0};await route.fulfill({response,json:data});});
 await page.setViewportSize({width:393,height:852});await page.getByRole('button',{name:'Config',exact:true}).click();const playback=page.getByRole('region',{name:'SRT playback',exact:true});
 await expect(playback).toContainText('Needs public SRT URL');await expect(playback).toContainText('--srt-play-public-url');await expect(playback).toContainText('Off');expect(await page.evaluate(()=>document.documentElement.scrollWidth>window.innerWidth)).toBe(false);
});
test('SRT playback status remains visible in mobile Config',async({page})=>{
 await page.addStyleTag({content:':root{font-family:"DejaVu Sans",sans-serif}'});
 await page.setViewportSize({width:393,height:852});await page.getByRole('button',{name:'Config',exact:true}).click();
 const playback=page.getByRole('region',{name:'SRT playback',exact:true});await expect(playback).toBeVisible();await expect(playback).toContainText('startup options');
 expect(await page.evaluate(()=>document.documentElement.scrollWidth>window.innerWidth)).toBe(false);
});
for (const width of [1440,901,900,393,320]) for (const ipv6 of [false,true]) {
 test(`Config sidebar values remain readable at ${width}px with ${ipv6?'IPv6':'disabled listeners'}`,async({page},testInfo)=>{
  const address='[2001:db8:1234:5678:9abc:def0:1234:5678]';
  await page.route('**/flussonix/api/v1/node',async route=>{
   const response=await route.fetch();const data=await response.json();
   data.http_delivery={http:ipv6?`${address}:18210`:'127.0.0.1:18210',https:ipv6?`${address}:443`:null,https_only:false};
   data.srt_playback={enabled:ipv6,listen:ipv6?`${address}:9998`:null,public_url:ipv6?`srt://${address}:9998`:null,encrypted:ipv6,direct_tokens_allowed:false,latency_ms:120,client_limit:128,clients:0};
   data.fxlink={...data.fxlink,enabled:ipv6,listen:ipv6?`${address}:55000`:null};
   await route.fulfill({response,json:data});
  });
  await page.setViewportSize({width,height:1100});
  await page.getByRole('button',{name:'Config',exact:true}).click();
  const sidebar=page.locator('.config-layout aside');
  await expect(sidebar.getByRole('region',{name:'HTTP delivery',exact:true}).locator('dd')).toHaveText([
   ipv6?`${address}:18210`:'127.0.0.1:18210',ipv6?`${address}:443`:'Not enabled',ipv6?'HTTP and HTTPS':'HTTP',
  ]);
  await expect(sidebar.getByRole('region',{name:'SRT playback',exact:true}).locator('dd')).toHaveText([
   ipv6?`${address}:9998`:'Not enabled',ipv6?'Encrypted':'—',ipv6?'120 ms':'—',ipv6?'128':'—',ipv6?'0':'—',ipv6?`srt://${address}:9998`:'Not configured',ipv6?'Ready':'Needs encrypted SRT listener','Off',
  ]);
  await expect(sidebar.getByRole('region',{name:'FXLink transport',exact:true}).locator('dd')).toHaveText([
   ipv6?`${address}:55000`:'Not enabled','TLS + Reed–Solomon FEC','1,000 ms',
  ]);
  await page.evaluate(()=>document.fonts.ready);
  const values=await sidebar.locator('dd').evaluateAll(elements=>elements.map(element=>{
   const range=document.createRange();range.selectNodeContents(element);
   const box=element.getBoundingClientRect();const panel=element.closest('aside')!.getBoundingClientRect();
   return {label:element.previousElementSibling?.textContent,text:element.textContent||'',lines:range.getClientRects().length,left:box.left,right:box.right,panelLeft:panel.left,panelRight:panel.right,scrollWidth:element.scrollWidth,width:element.clientWidth};
  }));
  await testInfo.attach('sidebar-values',{body:JSON.stringify(values,null,2),contentType:'application/json'});
  await page.screenshot({path:testInfo.outputPath('config.png'),fullPage:true});
  for(const value of values){
   expect(value.lines,`${value.text} should remain readable`).toBeLessThanOrEqual(value.label==='Public SRT URL'||value.text.startsWith('[')?3:value.label==='Ticket playback'||value.label==='Protection'?2:1);
   expect(value.left).toBeGreaterThanOrEqual(value.panelLeft);
   expect(value.right).toBeLessThanOrEqual(value.panelRight);
   expect(value.scrollWidth).toBeLessThanOrEqual(value.width+1);
  }
  expect(await page.evaluate(()=>document.documentElement.scrollWidth)).toBeLessThanOrEqual(width);
 });
}
test('SRT ticket Output uses an IPv6 endpoint and tokenless handshake without saved secrets',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 expect((await request.put('/streamer/api/v3/streams/srt-ui-playback',{headers,data:{inputs:[{url:'testsrc://'}],static:false}})).ok()).toBeTruthy();
 await page.route('**/flussonix/api/v1/node',async route=>{const response=await route.fetch();const data=await response.json();data.http_delivery={http:'127.0.0.1:18210',https:'[::1]:18443'};data.srt_playback={enabled:true,listen:'[::1]:28567',public_url:'srt://[::1]:28567',encrypted:true,direct_tokens_allowed:false,latency_ms:120,client_limit:128,clients:0,passphrase:'owned-never-rendered-secret'};await route.fulfill({response,json:data});});
 await page.getByRole('button',{name:'Streams',exact:true}).click();await page.getByRole('button',{name:'srt-ui-playback',exact:true}).click();await page.getByRole('button',{name:'Output',exact:true}).click();
 const playback=page.getByRole('region',{name:'SRT playback URL',exact:true});await expect(playback).toBeVisible();await expect(playback).toContainText('srt://[::1]:28567');await expect(playback).toContainText('POST /flussonix/api/v1/srt-ticket');await expect(playback).toContainText('#!::r=srt-ui-playback,m=request,u=YOUR_TOKEN');await expect(playback).toContainText('flussonix_ticket=');await expect(playback).toContainText('five seconds');await expect(playback).toContainText('client passphrase');await expect(playback).not.toContainText('owned-never-rendered-secret');await expect(playback.getByText(/flussonix_ticket=/)).not.toContainText('u=YOUR_TOKEN');await expect(page.locator('textarea')).toHaveCount(0);
 await page.addStyleTag({content:':root{font-family:"DejaVu Sans",sans-serif}'});
 await page.setViewportSize({width:393,height:852});await expect(playback).toBeVisible();expect(await page.evaluate(()=>document.documentElement.scrollWidth>window.innerWidth)).toBe(false);
});

test('saved SRT input summary hides query and fragment credentials',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-srt-secret-summary-'+Date.now().toString(36);
 const url='srt://127.0.0.1:19990?streamid=owned-query-secret#passphrase=owned-fragment-secret-123';
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,disabled:true,static:false,inputs:[{url}]}})).ok()).toBeTruthy();
 try{
  await page.reload();await page.getByLabel('Username').fill(process.env.FLUSSONIX_ADMIN_USER||'admin');await page.getByLabel('Password',{exact:true}).fill(process.env.FLUSSONIX_ADMIN_PASSWORD!);await page.getByRole('button',{name:'Sign in',exact:true}).click();
  await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Input',exact:true}).click();
  await expect(page.locator('body')).toContainText('srt://127.0.0.1:19990');
  await expect(page.locator('body')).not.toContainText('owned-query-secret');
  await expect(page.locator('body')).not.toContainText('owned-fragment-secret-123');
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});}
});
test('create owned stream and show persisted operational state',async({page})=>{await page.getByRole('button',{name:'Add stream'}).click();await page.getByLabel('Stream name',{exact:true}).fill('ui-test');await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name:'ui-test',exact:true})).toBeVisible();await page.getByRole('button',{name:'← Streams'}).click();await expect(page.getByRole('button',{name:'ui-test',exact:true})).toBeVisible();await page.screenshot({path:'../.runtime/screenshots/streams.png',fullPage:true});});
test('configuration edits can be validated without applying',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'Add stream',exact:true}).click();
 await page.getByLabel('Stream name',{exact:true}).fill('staged-stream');await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');
 await page.getByRole('button',{name:'Stage changes',exact:true}).click();await page.getByRole('button',{name:'Validate',exact:true}).click();
 await expect(page.locator('.notice[role=status]')).toContainText('Saved state has not changed');
 expect((await request.get('/streamer/api/v3/streams/staged-stream',{headers})).status()).toBe(404);
 await page.getByRole('button',{name:'Save & apply',exact:true}).click();await expect(page.locator('.notice[role=status]')).toContainText('saved and applied');
 expect((await request.get('/streamer/api/v3/streams/staged-stream',{headers})).ok()).toBeTruthy();
 await expect(page.locator('textarea')).toHaveCount(0);
});
test('Config edits use full saved state while runtime stats change',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-config-full-'+Date.now().toString(36),reads:string[]=[];
 page.on('request',r=>{const url=new URL(r.url());if(r.method()==='GET'&&url.pathname==='/streamer/api/v3/config')reads.push(url.search);});
 try{
  await page.getByRole('button',{name:'Config',exact:true}).click();
  await page.getByRole('button',{name:'Add stream',exact:true}).click();
  await page.getByLabel('Stream name',{exact:true}).fill(name);
  await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');
  await page.getByRole('button',{name:'Stage changes',exact:true}).click();
  await page.waitForTimeout(1200);
  await page.getByRole('button',{name:'Save & apply',exact:true}).click();
  await expect(page.locator('.notice[role=status]')).toContainText('saved and applied');
  expect(reads.length).toBeGreaterThan(1);
  expect(reads.every(query=>new URLSearchParams(query).get('full')==='true')).toBeTruthy();
  expect((await request.get('/streamer/api/v3/streams/'+name,{headers})).ok()).toBeTruthy();
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});}
});
test('Config displays validation details returned by the server',async({page})=>{
 await page.route('**/streamer/api/v3/config*',async route=>{
  if(route.request().method()==='POST')await route.fulfill({status:400,contentType:'application/json',body:JSON.stringify({error:'unknown_key',detail:'server option unsupported_feature is not implemented',path:['server_config','unsupported_feature'],config:{unsupported_feature:true}})});
  else await route.continue();
 });
 await page.getByRole('button',{name:'Config',exact:true}).click();
 await page.getByRole('button',{name:'Validate',exact:true}).click();
 await expect(page.getByRole('alert')).toContainText('unsupported_feature');
});
test('Config validation error survives a background refresh that finishes afterward',async({page})=>{
 const initial=page.waitForResponse(response=>response.url().includes('/streamer/api/v3/config?full=true')&&response.request().method()==='GET');
 await page.getByRole('button',{name:'Config',exact:true}).click();
 await initial;
 let beginRefresh!:()=>void;
 let releaseRefresh!:()=>void;
 const refreshing=new Promise<void>(resolve=>{beginRefresh=resolve});
 const held=new Promise<void>(resolve=>{releaseRefresh=resolve});
 await page.route('**/streamer/api/v3/config*',async route=>{
  if(route.request().method()==='POST'){
   await route.fulfill({status:400,contentType:'application/json',body:JSON.stringify({error:'unknown_key',detail:'server option unsupported_feature is not implemented'})});
  }else{
   const response=await route.fetch();
   beginRefresh();
   await held;
   await route.fulfill({response});
  }
 });
 await refreshing;
 await page.getByRole('button',{name:'Validate',exact:true}).click();
 await expect(page.getByRole('alert')).toContainText('unsupported_feature');
 const finished=page.waitForResponse(response=>response.url().includes('/streamer/api/v3/config?full=true')&&response.request().method()==='GET');
 releaseRefresh();
 await finished;
 await page.waitForTimeout(250);
 await expect(page.getByRole('alert')).toContainText('unsupported_feature');
});
test('Config shows refresh errors beneath action errors and dismisses each source',async({page})=>{
 const initial=page.waitForResponse(response=>response.url().includes('/streamer/api/v3/config?full=true')&&response.request().method()==='GET');
 await page.getByRole('button',{name:'Config',exact:true}).click();
 await initial;
 await page.route('**/streamer/api/v3/config*',async route=>{
  if(route.request().method()==='POST'){
   await route.fulfill({status:400,contentType:'application/json',body:JSON.stringify({detail:'server option unsupported_feature is not implemented'})});
  }else{
   await route.fulfill({status:503,contentType:'application/json',body:JSON.stringify({detail:'refresh unavailable'})});
  }
 });
 await page.waitForResponse(response=>response.url().includes('/streamer/api/v3/config?full=true')&&response.request().method()==='GET'&&response.status()===503);
 await expect(page.getByRole('alert')).toContainText('refresh unavailable');
 await page.getByRole('button',{name:'Validate',exact:true}).click();
 await expect(page.getByRole('alert')).toContainText('unsupported_feature');
 await expect(page.getByRole('alert')).toHaveCount(1);
 await page.getByRole('button',{name:'Dismiss error'}).click();
 await expect(page.getByRole('alert')).toContainText('refresh unavailable');
 await page.getByRole('navigation').getByRole('button',{name:/^Media/}).click();
 await expect(page.getByRole('alert')).toHaveCount(0);
});
test('Config clears an old validation error when a later validation succeeds',async({page})=>{
 let attempts=0;
 await page.route('**/streamer/api/v3/config*',async route=>{
  if(route.request().method()==='POST'&&++attempts===1){
   await route.fulfill({status:400,contentType:'application/json',body:JSON.stringify({detail:'server option unsupported_feature is not implemented'})});
  }else await route.continue();
 });
 await page.getByRole('button',{name:'Config',exact:true}).click();
 await page.getByRole('button',{name:'Validate',exact:true}).click();
 await expect(page.getByRole('alert')).toContainText('unsupported_feature');
 await page.getByRole('button',{name:'Validate',exact:true}).click();
 await expect(page.getByRole('status')).toContainText('Configuration is valid');
 await expect(page.getByRole('alert')).toHaveCount(0);
 expect(attempts).toBe(2);
});
test('cluster and template screens use configured data',async({page})=>{await page.getByRole('button',{name:'Templates',exact:true}).click();await expect(page.getByRole('heading',{name:'Templates',exact:true})).toBeVisible();await page.getByRole('button',{name:'Cluster',exact:true}).click();await expect(page.getByText('Viewer entry point',{exact:true})).toBeVisible();await page.getByRole('button',{name:'Source servers',exact:true}).click();await expect(page.getByText('No sources configured')).toBeVisible();await page.screenshot({path:'../.runtime/screenshots/cluster.png',fullPage:true});});
test('editing a title preserves template inheritance',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-inheritance',stream='ui-inherited';
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{static:false,inputs:[{url:'testsrc://'}]}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+stream,{headers,data:{$reset:true,template}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name:stream,exact:true})).toBeVisible();
 await page.getByRole('button',{name:stream,exact:true}).click(); await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 await page.getByLabel('Title',{exact:true}).fill('A title edit');
 await expect(page.getByLabel('Input URL',{exact:true})).toHaveCount(0);
 await page.getByRole('button',{name:'Save',exact:true}).click(); await expect(page.getByRole('heading',{name:'A title edit',exact:true})).toBeVisible();
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{inputs:[{url:'hls://example.net/updated.m3u8'}]}})).ok()).toBeTruthy();
 const effective=await (await request.get('/streamer/api/v3/streams/'+stream,{headers})).json(); expect(effective.inputs[0].url).toBe('hls://example.net/updated.m3u8'); expect(effective.config_on_disk.inputs).toBeUndefined();
});
test('auth tab reauthorizes and closes an actual viewer session',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-session-'+Date.now();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,static:false,inputs:[{url:'testsrc://'}]}})).ok()).toBeTruthy();
 const media=await request.get('/'+name+'/index.m3u8?token=browser-viewer');expect(media.status()).toBe(200);
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Auth',exact:true}).click();
 await expect(page.getByRole('heading',{name:'Viewer sessions',exact:true})).toBeVisible();
 await expect(page.getByRole('cell',{name:'hls',exact:true})).toBeVisible();
 await page.getByRole('button',{name:'Reauthorize sessions',exact:true}).click();await expect(page.getByRole('status')).toContainText('Reauthorized 1 session');
 await page.getByRole('button',{name:'Close session',exact:true}).click();await expect(page.getByRole('status')).toContainText('Session closed');
 await expect(page.getByText('No active viewer sessions', {exact:true})).toBeVisible();
 expect((await request.get('/'+name+'/index.m3u8?token=browser-viewer')).status()).toBe(403);
});

test('template and backend editors use labeled fields without JSON',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();
 await page.getByLabel('Template name',{exact:true}).fill('friendly-defaults');await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');
 await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');await page.getByLabel('Transcoding',{exact:true}).selectOption('libx264');
 await page.getByLabel('Video bitrate (kb/s)',{exact:true}).fill('1200');await expect(page.locator('textarea')).toHaveCount(0);
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('cell',{name:'friendly-defaults',exact:true})).toBeVisible();
 const t=await (await request.get('/streamer/api/v3/templates/friendly-defaults',{headers})).json();expect(t.transcoder.vb).toBe(1200);expect(t.static).toBe(false);
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Auth backends',exact:true}).click();
 await page.getByRole('button',{name:'Add auth backend',exact:true}).click();await page.getByLabel('Backend name',{exact:true}).fill('friendly-auth');
 await page.getByLabel('Authorization URL',{exact:true}).fill('http://127.0.0.1:19999/check');await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('cell',{name:'friendly-auth',exact:true})).toBeVisible();
 expect((await request.get('/streamer/api/v3/auth_backends/friendly-auth',{headers})).ok()).toBeTruthy();
});
test('cluster source fields preserve endpoints and mask the peer key',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();
 await page.getByRole('button',{name:'Add source',exact:true}).click();await page.getByLabel('Node name',{exact:true}).fill('friendly-source');
 await page.getByLabel('Management URL',{exact:true}).fill('http://127.0.0.1:19998');await page.getByLabel('Private media URL',{exact:true}).fill('http://127.0.0.1:19998');
 await page.getByLabel('Source transport',{exact:true}).selectOption('m4f');await page.getByLabel('Cluster key',{exact:true}).fill('owned-test-peer-key');await expect(page.getByLabel('Cluster key',{exact:true})).toHaveAttribute('type','password');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('cell',{name:'friendly-source',exact:true})).toBeVisible();
 const source=await (await request.get('/streamer/api/v3/cluster/sources/friendly-source',{headers})).json();expect(source.private_payload_url).toBe('http://127.0.0.1:19998');expect(source.flussonix_transport).toBe('m4f');
 await expect(page.locator('textarea')).toHaveCount(0);
});

test('cluster MPEG-TS source transport is editable without JSON',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-ts-source';
 expect((await request.put(`/streamer/api/v3/cluster/sources/${name}`,{headers,data:{api_url:'https://source.example/control',private_payload_url:'https://source.example/lan',cluster_key:'owned-ts-source-key'}})).ok()).toBeTruthy();
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();
 await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
 await page.getByLabel('Source transport',{exact:true}).selectOption('mpegts');
 await expect(page.locator('textarea')).toHaveCount(0);
 await page.getByRole('button',{name:'Save',exact:true}).click();
 const saved=await(await request.get(`/streamer/api/v3/cluster/sources/${name}`,{headers})).json();
 expect(saved.flussonix_transport).toBe('mpegts');expect(saved.private_payload_url).toBe('https://source.example/lan');expect(saved.cluster_key).toBe('owned-ts-source-key');
 await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
 await expect(page.getByLabel('Source transport',{exact:true})).toHaveValue('mpegts');
 await page.getByRole('button',{name:'Cancel',exact:true}).click();
 await request.delete(`/streamer/api/v3/cluster/sources/${name}`,{headers});
});

test('changing authorization mode preserves the existing session limits and identity',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-auth-policy';
 expect((await request.put('/streamer/api/v3/auth_backends/ui-policy-backend',{headers,data:{url:'http://127.0.0.1:19999/check'}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,static:false,inputs:[{url:'testsrc://'}],on_play:{url:'auth://ui-policy-backend',max_sessions:3,session_keys:['name','proto','token','token']}}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 await page.getByLabel('Authorization policy',{exact:true}).selectOption('url');await page.getByLabel('Callback URL',{exact:true}).fill('http://127.0.0.1:19999/new-check');
 await expect(page.getByLabel('Maximum viewer sessions',{exact:true})).toHaveValue('3');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('status')).toContainText('Saved.');
 const result=await (await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(result.on_play.max_sessions).toBe(3);expect(result.on_play.session_keys).toEqual(['name','proto','token','token']);
});

test('token-bound callback session is required before saving a stream',async({page})=>{
 await page.getByRole('button',{name:'Add stream',exact:true}).click();
 await page.getByLabel('Stream name',{exact:true}).fill('ui-token-bound-callback');
 await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');
 await page.getByLabel('Authorization policy',{exact:true}).selectOption('url');
 await page.getByLabel('Callback URL',{exact:true}).fill('https://auth.example/check');
 const identity=page.locator('details.form-details').filter({hasText:'Session identity'});
 await identity.locator('summary').click();
 await identity.getByRole('button',{name:'Remove',exact:true}).last().click();
 await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('dialog').getByRole('alert')).toContainText('callback session_keys must include token');
});

test('media timeout forms preserve template inheritance and explicit overrides',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-recovery-template',name='ui-recovery-timeout';
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{static:false,inputs:[{url:'testsrc://'}],flussonix_input_timeout:30}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,template}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 const field=page.getByLabel('Media stall timeout (seconds)',{exact:true});await expect(field).toHaveValue('');await field.fill('42');
 await page.getByRole('button',{name:'Save',exact:true}).click();
 let state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.flussonix_input_timeout).toBe(42);expect(state.config_on_disk.inputs).toBeUndefined();
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await field.fill('');await page.getByRole('button',{name:'Save',exact:true}).click();
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{flussonix_input_timeout:50}})).ok()).toBeTruthy();
 state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.flussonix_input_timeout).toBe(50);expect(state.config_on_disk.flussonix_input_timeout).toBeUndefined();
});

test('HLS viewer resumes across an owned packaging-worker failure',async({page,request})=>{
 test.setTimeout(60000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-recovery-browser';
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,static:false,inputs:[{url:'testsrc://'}]}})).ok()).toBeTruthy();
 await page.setContent('<video muted autoplay playsinline></video>');await page.addScriptTag({path:'node_modules/hls.js/dist/hls.min.js'});
 await page.evaluate(({name})=>{
  const w=window as any;w.recoveryPlayback={fragments:0,lastSequence:0,endSequence:0,lastGeneration:null,initialGeneration:null,oldBufferEnd:0,fatal:[]};
  const hls=new w.Hls({maxBufferLength:6});const video=document.querySelector('video')!;
  hls.on(w.Hls.Events.FRAG_BUFFERED,(_:unknown,d:any)=>{w.recoveryPlayback.fragments++;w.recoveryPlayback.lastSequence=d.frag.sn;const generation=d.frag.url.match(/\/(g[0-9a-f]{32})_/)?.[1];w.recoveryPlayback.initialGeneration??=generation;w.recoveryPlayback.lastGeneration=generation;if(generation===w.recoveryPlayback.initialGeneration)w.recoveryPlayback.oldBufferEnd=Math.max(w.recoveryPlayback.oldBufferEnd,d.frag.start+d.frag.duration)});
  hls.on(w.Hls.Events.LEVEL_LOADED,(_:unknown,d:any)=>{w.recoveryPlayback.endSequence=d.details.endSN});
  hls.on(w.Hls.Events.ERROR,(_:unknown,d:any)=>{if(d.fatal)w.recoveryPlayback.fatal.push(d.details)});
  hls.attachMedia(video);hls.loadSource('/'+name+'/index.m3u8');video.play().catch(()=>{});
 },{name});
 await page.waitForFunction(()=>document.querySelector('video')!.currentTime>1);
 const before=await page.evaluate(()=>({...((window as any).recoveryPlayback),time:document.querySelector('video')!.currentTime,bufferEnd:document.querySelector('video')!.buffered.end(document.querySelector('video')!.buffered.length-1)}));
 const state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.stats.status).toBe('running');
 const {execFileSync}=await import('node:child_process');execFileSync('kill',['-KILL',String(state.stats.pid)]);
 await expect.poll(async()=>{const s=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();return s.stats.restart_count},{timeout:30000}).toBeGreaterThan(0);
 await page.waitForFunction((previous)=>{const w=window as any;const video=document.querySelector('video')!;return w.recoveryPlayback.fragments>previous.fragments+2&&w.recoveryPlayback.lastSequence>previous.endSequence&&w.recoveryPlayback.lastGeneration!==previous.lastGeneration&&video.currentTime>Math.max(previous.bufferEnd,w.recoveryPlayback.oldBufferEnd)+2&&!video.paused},before,{timeout:30000});
 const resumedAt=await page.evaluate(()=>document.querySelector('video')!.currentTime);
 await page.waitForTimeout(5000);
 const advanced=await page.evaluate(()=>document.querySelector('video')!.currentTime)-resumedAt;
 expect(advanced).toBeGreaterThan(3);expect(advanced).toBeLessThan(8);
 const result=await page.evaluate(()=>(window as any).recoveryPlayback);expect(result.fatal).toEqual([]);
 await request.delete('/streamer/api/v3/streams/'+name,{headers});
});

test('content identity inherits through friendly forms and sources persist failover groups',async({page,request})=>{
 test.setTimeout(20000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-content-template',name='ui-content-stream';
 await request.delete('/streamer/api/v3/cluster/sources/ui-replica-primary',{headers});
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{static:false,inputs:[{url:'testsrc://'}],flussonix_content_id:'news-v1'}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,template}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 const identity=page.getByLabel('Content identity',{exact:true});await expect(identity).toHaveValue('');await identity.fill('invalid identity');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog').getByRole('alert')).toContainText('Content identity must contain');await identity.fill('stream-override');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
 let stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.flussonix_content_id).toBe('stream-override');expect(stream.config_on_disk.inputs).toBeUndefined();
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await identity.fill('');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
 stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.flussonix_content_id).toBe('news-v1');expect(stream.config_on_disk.flussonix_content_id).toBeUndefined();
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();await page.getByRole('button',{name:'Add source',exact:true}).click();
 await page.getByLabel('Node name',{exact:true}).fill('ui-replica-primary');await page.getByLabel('Management URL',{exact:true}).fill('http://127.0.0.1:19994');await page.getByLabel('Private media URL',{exact:true}).fill('http://127.0.0.1:19995');await page.getByLabel('Failover group',{exact:true}).fill('ui-replicas');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('cell',{name:'ui-replica-primary',exact:true})).toBeVisible();expect((await(await request.get('/streamer/api/v3/cluster/sources/ui-replica-primary',{headers})).json()).flussonix_source_group).toBe('ui-replicas');
 await expect(page.getByRole('heading',{name:'Active source pulls',exact:true})).toBeVisible();await expect(page.locator('textarea')).toHaveCount(0);
});

test('RTSP input transport uses a friendly selector and clears UDP when changing protocol',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-rtsp-transport';
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,static:false,inputs:[{url:'rtsp://127.0.0.1:19990/camera'}]}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 const transport=page.getByLabel('RTSP transport',{exact:true});await expect(transport).toHaveValue('tcp');await transport.selectOption('udp');await page.getByRole('button',{name:'Save',exact:true}).click();
 let state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].rtp).toBe('udp');
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await expect(transport).toHaveValue('udp');await transport.selectOption('tcp');await page.getByRole('button',{name:'Save',exact:true}).click();
 state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].rtp).toBeUndefined();
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await transport.selectOption('udp');await page.getByLabel('Input URL',{exact:true}).fill('hls://example.net/camera/index.m3u8');await expect(transport).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();
 state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].rtp).toBeUndefined();await expect(page.locator('textarea')).toHaveCount(0);
 await request.delete('/streamer/api/v3/streams/'+name,{headers});
});

test('RTSP startup mode saves a single-admission hint and clears it for other protocols',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-rtsp-startup-'+Date.now();
 try{
  expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,static:false,inputs:[{url:'rtsp://127.0.0.1:19990/camera'}]}})).ok()).toBeTruthy();
  await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
  const mode=page.getByLabel('RTSP startup',{exact:true});await expect(mode).toHaveValue('auto');await mode.selectOption('h264');await page.getByRole('button',{name:'Save',exact:true}).click();
  let state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].flussonix_rtsp_startup).toBe('h264');
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await expect(mode).toHaveValue('h264');await mode.selectOption('conservative');await page.getByRole('button',{name:'Save',exact:true}).click();
  state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].flussonix_rtsp_startup).toBe('conservative');
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await mode.selectOption('auto');await page.getByRole('button',{name:'Save',exact:true}).click();
  state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].flussonix_rtsp_startup).toBeUndefined();
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await mode.selectOption('h264');await page.getByLabel('Input URL',{exact:true}).fill('hls://example.net/camera/index.m3u8');await expect(mode).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();
  state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].flussonix_rtsp_startup).toBeUndefined();await expect(page.locator('textarea')).toHaveCount(0);
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});}
});

test('RTSP startup mode is editable in Templates and visible to inherited streams',async({page,request})=>{
 test.setTimeout(45000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-rtsp-startup-template-'+Date.now(),name='ui-rtsp-startup-child-'+Date.now();
 try{
  expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{$reset:true,inputs:[{url:'rtsps://localhost:19990/camera'}]}})).ok()).toBeTruthy();
  await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('row').filter({has:page.getByRole('cell',{name:template,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
  const mode=page.getByLabel('RTSP startup',{exact:true});await expect(mode).toHaveValue('auto');await mode.selectOption('h264');await page.getByRole('button',{name:'Save',exact:true}).click();
  const saved=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();expect(saved.inputs[0].flussonix_rtsp_startup).toBe('h264');
  expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,template,static:false}})).ok()).toBeTruthy();
  await page.getByRole('button',{name:'Streams',exact:true}).click();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Input',exact:true}).click();
  await expect(page.getByText(/H\.264 startup · no probe/)).toBeVisible();
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers});}
});


test('RTSPS trust uses a friendly CA path field and clears it when changing protocol',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};const name='ui-rtsps-trust';
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,static:false,inputs:[{url:'rtsp://127.0.0.1:19990/camera'}]}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Input URL',{exact:true}).fill('rtsps://localhost:19990/camera');
 const ca=page.getByLabel('Trusted CA file',{exact:true});await expect(ca).toBeVisible();await expect(page.getByLabel('RTSP transport',{exact:true})).toHaveCount(0);await ca.fill('relative.pem');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByText('Trusted CA file must be an absolute server path.',{exact:true})).toBeVisible();
 await ca.fill(process.env.FLUSSONIX_TEST_CA_FILE!);await page.getByRole('button',{name:'Save',exact:true}).click();let state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].flussonix_tls_ca).toBe(process.env.FLUSSONIX_TEST_CA_FILE);
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await expect(ca).toHaveValue(process.env.FLUSSONIX_TEST_CA_FILE!);await ca.fill('');await page.getByRole('button',{name:'Save',exact:true}).click();state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].flussonix_tls_ca).toBeUndefined();
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await ca.fill(process.env.FLUSSONIX_TEST_CA_FILE!);await page.getByLabel('Input URL',{exact:true}).fill('hls://example.net/camera/index.m3u8');await expect(ca).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].flussonix_tls_ca).toBeUndefined();await expect(page.locator('textarea')).toHaveCount(0);await request.delete('/streamer/api/v3/streams/'+name,{headers});
});

test('Streams edit approved RTSPS redirects as origin rows and clear them on protocol change',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-rtsps-redirect-'+Date.now();
 try{
  expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,static:false,inputs:[{url:'rtsps://localhost:19990/camera'}]}})).ok()).toBeTruthy();
  await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
  await expect(page.getByText('Allowed RTSPS redirects',{exact:true})).toBeVisible();
  await page.getByRole('button',{name:'Add allowed RTSPS redirect',exact:true}).click();
  const root=page.getByLabel('Allowed RTSPS redirect 1',{exact:true});
  for(const invalid of ['rtsps://cdn.example/live','rtsps://cdn.example/live/..','rtsps://cdn.example/%2e','rtsps://cdn.example?','rtsps://cdn.example#']){
   await root.fill(invalid);await page.getByRole('button',{name:'Save',exact:true}).click();
   await expect(page.getByText('Allowed RTSPS redirects must be RTSPS origin roots without paths or credentials.',{exact:true})).toBeVisible();
  }
  await root.fill('rtsps://cdn.example:8322');await page.getByRole('button',{name:'Save',exact:true}).click();
  let saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(saved.config_on_disk.inputs[0].flussonix_rtsps_redirect_origins).toEqual(['rtsps://cdn.example:8322']);
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await expect(root).toHaveValue('rtsps://cdn.example:8322');
  await page.getByRole('button',{name:'Remove allowed RTSPS redirect 1',exact:true}).click();await page.getByRole('button',{name:'Save',exact:true}).click();
  saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(saved.config_on_disk.inputs[0].flussonix_rtsps_redirect_origins).toBeUndefined();
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByRole('button',{name:'Add allowed RTSPS redirect',exact:true}).click();await root.fill('rtsps://cdn.example:8322');
  await page.getByLabel('Input URL',{exact:true}).fill('hls://example.net/camera/index.m3u8');await expect(page.getByText('Allowed RTSPS redirects',{exact:true})).toHaveCount(0);
  await page.getByRole('button',{name:'Save',exact:true}).click();saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(saved.config_on_disk.inputs[0].flussonix_rtsps_redirect_origins).toBeUndefined();
  await expect(page.locator('textarea')).toHaveCount(0);
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});}
});

test('Templates persist approved RTSPS redirects for inheriting streams',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-rtsps-redirect-template-'+Date.now(),name='ui-rtsps-redirect-child-'+Date.now();
 try{
  expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{$reset:true,inputs:[{url:'rtsps://localhost:19990/camera'}]}})).ok()).toBeTruthy();
  await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('row').filter({has:page.getByRole('cell',{name:template,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
  await page.getByRole('button',{name:'Add allowed RTSPS redirect',exact:true}).click();await page.getByLabel('Allowed RTSPS redirect 1',{exact:true}).fill('rtsps://cdn.example:8322');
  await page.getByRole('button',{name:'Save',exact:true}).click();
  const saved=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();expect(saved.inputs[0].flussonix_rtsps_redirect_origins).toEqual(['rtsps://cdn.example:8322']);
  expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,template,static:false}})).ok()).toBeTruthy();
  const child=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(child.inputs[0].flussonix_rtsps_redirect_origins).toEqual(['rtsps://cdn.example:8322']);
  await page.getByRole('row').filter({has:page.getByRole('cell',{name:template,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
  await expect(page.getByLabel('Allowed RTSPS redirect 1',{exact:true})).toHaveValue('rtsps://cdn.example:8322');
  await page.getByRole('button',{name:'Remove allowed RTSPS redirect 1',exact:true}).click();await page.getByRole('button',{name:'Save',exact:true}).click();
  const cleared=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();expect(cleared.inputs[0].flussonix_rtsps_redirect_origins).toBeUndefined();
  await expect(page.locator('textarea')).toHaveCount(0);
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers});}
});

test('publication forms expose masked publisher credentials and preserve template inheritance',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-publish-template',name='ui-publish-stream';
 await page.route('**/streamer/api/v3/templates/'+template,async route=>{if(route.request().method()==='PUT')await new Promise(resolve=>setTimeout(resolve,250));await route.continue()});
 const save=async(kind:string,id:string)=>{const saved=page.waitForResponse(r=>r.request().method()==='PUT'&&new URL(r.url()).pathname==='/streamer/api/v3/'+kind+'/'+id);await page.getByRole('button',{name:'Save',exact:true}).click();expect((await saved).ok()).toBeTruthy();await expect(page.getByRole('dialog')).toHaveCount(0)};
 await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();await page.getByLabel('Template name',{exact:true}).fill(template);
 await page.getByLabel('Input mode',{exact:true}).selectOption('publish');await expect(page.getByLabel('Input URL',{exact:true})).toHaveCount(0);await expect(page.getByLabel('Publication URL',{exact:true})).toHaveCount(0);await expect(page.getByText('Create a stream using this template, then publish to that stream’s publication URL.',{exact:true})).toBeVisible();
 const password=page.getByLabel('Publisher password',{exact:true});await expect(password).toHaveAttribute('type','password');await password.fill('owned-browser-publisher');await page.getByLabel('Publisher authorization',{exact:true}).selectOption('url');await page.getByLabel('Publisher callback URL',{exact:true}).fill('http://127.0.0.1:19999/publish');await save('templates',template);
 const t=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();expect(t.inputs).toEqual([{url:'publish://'}]);expect(t.password).toBe('owned-browser-publisher');expect(t.on_publish).toBe('http://127.0.0.1:19999/publish');
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,template}})).ok()).toBeTruthy();await page.getByRole('button',{name:'Streams',exact:true}).click();await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 await expect(page.getByLabel('Publication URL',{exact:true})).toHaveValue(new URL('/'+name+'/mpegts',process.env.FLUSSONIX_TEST_URL||'http://127.0.0.1:18210').href);await expect(password).toHaveValue('');await page.getByLabel('Title',{exact:true}).fill('Published channel');await save('streams',name);
 let s=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(s.password).toBe('owned-browser-publisher');expect(s.config_on_disk.password).toBeUndefined();expect(s.config_on_disk.inputs).toBeUndefined();
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await password.fill('override-publisher');await save('streams',name);s=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(s.password).toBe('override-publisher');await expect(page.getByText('override-publisher',{exact:true})).toHaveCount(0);
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await password.fill('');await save('streams',name);s=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(s.password).toBe('owned-browser-publisher');await expect(page.locator('textarea')).toHaveCount(0);
 await request.delete('/streamer/api/v3/streams/'+name,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers});
});
test('subtitle track controls inherit, override and restore template policy without JSON',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-subtitle-template',stream='ui-subtitle-stream';
 const save=async()=>{await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);};
 await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();
 await page.getByLabel('Template name',{exact:true}).fill(template);await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');
 await page.getByLabel('Original subtitle tracks',{exact:true}).selectOption('preserve');
 await save();
 const savedTemplate=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();expect(savedTemplate.flussonix_subtitle_tracks).toBe('preserve');
 expect((await request.put('/streamer/api/v3/streams/'+stream,{headers,data:{$reset:true,template,static:false}})).ok()).toBeTruthy();
 await page.getByRole('button',{name:'Streams',exact:true}).click();await page.getByRole('button',{name:stream,exact:true}).click();
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 await expect(page.getByLabel('Original subtitle tracks',{exact:true})).toHaveValue('inherit');
 await expect(page.getByRole('dialog')).toContainText('Enhanced/non-Latin teletext remains pending');
 await expect(page.getByRole('dialog').locator('textarea')).toHaveCount(0);
 await page.getByLabel('Title',{exact:true}).fill('Subtitle policy inherited');await save();
 let cfg=await(await request.get('/streamer/api/v3/streams/'+stream,{headers})).json();expect(cfg.flussonix_subtitle_tracks).toBe('preserve');expect(cfg.config_on_disk.flussonix_subtitle_tracks).toBeUndefined();
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Original subtitle tracks',{exact:true}).selectOption('drop');await save();
 cfg=await(await request.get('/streamer/api/v3/streams/'+stream,{headers})).json();expect(cfg.flussonix_subtitle_tracks).toBe('drop');expect(cfg.config_on_disk.flussonix_subtitle_tracks).toBe('drop');
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Original subtitle tracks',{exact:true}).selectOption('inherit');await save();
 cfg=await(await request.get('/streamer/api/v3/streams/'+stream,{headers})).json();expect(cfg.flussonix_subtitle_tracks).toBe('preserve');expect(cfg.config_on_disk.flussonix_subtitle_tracks).toBeUndefined();
 await page.getByRole('button',{name:'Transcoder',exact:true}).click();await expect(page.getByText('Keep in compatible outputs',{exact:true})).toBeVisible();
});

test('HLS subtitle controls pass through, convert, filter and inherit without JSON',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-hls-caption-template',stream='ui-hls-caption-stream';const save=async()=>{await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);};
 try{
 await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();await page.getByLabel('Template name',{exact:true}).fill(template);await page.getByLabel('Input mode',{exact:true}).selectOption('publish');await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');
 await expect(page.getByLabel('HLS subtitles',{exact:true})).toBeVisible();await page.getByLabel('HLS subtitles',{exact:true}).selectOption('convert');await page.getByLabel('Caption language 1',{exact:true}).fill('en');await page.getByLabel('Caption name 1',{exact:true}).fill('English');await page.getByRole('button',{name:'Add caption channel',exact:true}).click();await page.getByLabel('Caption channel 2',{exact:true}).selectOption('3');await page.getByLabel('Caption language 2',{exact:true}).fill('es');await page.getByLabel('Caption name 2',{exact:true}).fill('Español');await save();
 let t=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();expect(t.flussonix_hls_captions.map((s:any)=>s.channel)).toEqual([1,3]);expect(t.flussonix_hls_subtitles).toBe('convert');
 expect((await request.put('/streamer/api/v3/streams/'+stream,{headers,data:{$reset:true,template}})).ok()).toBeTruthy();await page.getByRole('button',{name:'Streams',exact:true}).click();await expect(page.getByRole('button',{name:stream,exact:true})).toBeVisible();await page.getByRole('button',{name:stream,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();await expect(page.getByLabel('HLS subtitles',{exact:true})).toHaveValue('inherit');await expect(page.getByRole('dialog')).toContainText('Enhanced/non-Latin teletext remains pending');await expect(page.getByRole('dialog').locator('textarea')).toHaveCount(0);await page.getByLabel('Title',{exact:true}).fill('Inherited HLS captions');await save();
 const get=async()=>await(await request.get('/streamer/api/v3/streams/'+stream,{headers})).json();let cfg=await get();expect(cfg.config_on_disk.flussonix_hls_captions).toBeUndefined();expect(cfg.flussonix_hls_captions).toEqual(t.flussonix_hls_captions);
 for(const mode of ['passthrough','drop']){await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('HLS subtitles',{exact:true}).selectOption(mode);await save();cfg=await get();expect(cfg.flussonix_hls_subtitles).toBe(mode);expect(cfg.config_on_disk.flussonix_hls_captions).toBeUndefined();}
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('HLS subtitles',{exact:true}).selectOption('convert');await page.getByLabel('Caption name 1',{exact:true}).fill('Overridden captions');await save();cfg=await get();expect(cfg.config_on_disk.flussonix_hls_captions[0].name).toBe('Overridden captions');
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('HLS subtitles',{exact:true}).selectOption('inherit');await save();cfg=await get();expect(cfg.config_on_disk.flussonix_hls_subtitles).toBeUndefined();expect(cfg.config_on_disk.flussonix_hls_captions).toBeUndefined();expect(cfg.flussonix_hls_subtitles).toBe('convert');await page.getByRole('button',{name:'Transcoder',exact:true}).click();await expect(page.getByText('CC1 · English · en',{exact:true})).toBeVisible();
 }finally{await request.delete('/streamer/api/v3/streams/'+stream,{headers}).catch(()=>{});await request.delete('/streamer/api/v3/templates/'+template,{headers}).catch(()=>{});}
});
test('digital caption format controls preserve typed selectors and inheritance',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-708-template',stream='ui-708-stream';
 const save=async()=>{await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);};
 try{
  await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();await page.getByLabel('Template name',{exact:true}).fill(template);await page.getByLabel('Input mode',{exact:true}).selectOption('publish');await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');await page.getByLabel('HLS subtitles',{exact:true}).selectOption('convert');
  await expect(page.getByLabel('Caption format 1',{exact:true})).toBeVisible();await page.getByLabel('Caption format 1',{exact:true}).selectOption('708');await page.getByLabel('Caption service 1',{exact:true}).fill('63');await page.getByLabel('Caption name 1',{exact:true}).fill('Digital English');await page.getByRole('button',{name:'Add caption channel',exact:true}).click();await page.getByLabel('Caption name 2',{exact:true}).fill('Analog English');await save();
  const getTemplate=async()=>await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();let cfg=await getTemplate();expect(cfg.flussonix_hls_captions).toEqual([{service:63,language:'en',name:'Digital English'},{channel:1,language:'en',name:'Analog English'}]);
  expect((await request.put('/streamer/api/v3/streams/'+stream,{headers,data:{$reset:true,template}})).ok()).toBeTruthy();await page.getByRole('button',{name:'Streams',exact:true}).click();await page.getByRole('button',{name:stream,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('HLS subtitles',{exact:true}).selectOption('convert');await expect(page.getByLabel('Caption format 1',{exact:true})).toHaveValue('708');await expect(page.getByLabel('Caption service 1',{exact:true})).toHaveValue('63');await expect(page.getByRole('dialog').locator('textarea')).toHaveCount(0);
  await page.getByLabel('Caption format 2',{exact:true}).selectOption('708');await page.getByLabel('Caption service 2',{exact:true}).fill('63');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toContainText('distinct caption');await page.getByLabel('Caption format 2',{exact:true}).selectOption('608');await expect(page.getByLabel('Caption service 2',{exact:true})).toHaveCount(0);await save();
  const getStream=async()=>await(await request.get('/streamer/api/v3/streams/'+stream,{headers})).json();cfg=await getStream();expect(cfg.config_on_disk.flussonix_hls_captions[1]).toEqual({channel:1,language:'en',name:'Analog English'});
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('HLS subtitles',{exact:true}).selectOption('inherit');await save();cfg=await getStream();expect(cfg.config_on_disk.flussonix_hls_captions).toBeUndefined();expect(cfg.flussonix_hls_captions[0].service).toBe(63);
 }finally{await request.delete('/streamer/api/v3/streams/'+stream,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers});}
});
test('teletext page controls validate mixed selectors and preserve inheritance without JSON',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-teletext-template',stream='ui-teletext-stream';
 const save=async()=>{await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);};
 try{
  await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();await page.getByLabel('Template name',{exact:true}).fill(template);await page.getByLabel('Input mode',{exact:true}).selectOption('publish');await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');await page.getByLabel('HLS subtitles',{exact:true}).selectOption('convert');
  await expect(page.getByLabel('Caption format 1',{exact:true}).locator('option[value=teletext]')).toHaveCount(1);await page.getByLabel('Caption format 1',{exact:true}).selectOption('teletext');await expect(page.getByLabel('Teletext page 1',{exact:true})).toHaveValue('888');await page.getByLabel('Caption language 1',{exact:true}).fill('de');await page.getByLabel('Caption name 1',{exact:true}).fill('German');
  for(const invalid of ['99','900']){await page.getByLabel('Teletext page 1',{exact:true}).fill(invalid);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toContainText('100 to 899');}
  await page.getByLabel('Teletext page 1',{exact:true}).fill('899');await page.getByRole('button',{name:'Add caption channel',exact:true}).click();await page.getByLabel('Caption format 2',{exact:true}).selectOption('708');await page.getByLabel('Caption service 2',{exact:true}).fill('1');await page.getByLabel('Caption name 2',{exact:true}).fill('Digital English');await page.getByRole('button',{name:'Add caption channel',exact:true}).click();await page.getByLabel('Caption name 3',{exact:true}).fill('Analog English');await save();
  const t=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();expect(t.flussonix_hls_captions).toEqual([{teletext_page:899,language:'de',name:'German'},{service:1,language:'en',name:'Digital English'},{channel:1,language:'en',name:'Analog English'}]);
  expect((await request.put('/streamer/api/v3/streams/'+stream,{headers,data:{$reset:true,template}})).ok()).toBeTruthy();await page.getByRole('button',{name:'Streams',exact:true}).click();await page.getByRole('button',{name:stream,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();await expect(page.getByLabel('HLS subtitles',{exact:true})).toHaveValue('inherit');await page.getByLabel('HLS subtitles',{exact:true}).selectOption('convert');await expect(page.getByLabel('Teletext page 1',{exact:true})).toHaveValue('899');await expect(page.getByRole('dialog').locator('textarea')).toHaveCount(0);
  await page.getByLabel('Caption format 2',{exact:true}).selectOption('teletext');await page.getByLabel('Teletext page 2',{exact:true}).fill('899');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toContainText('distinct caption');
  await page.getByLabel('Caption format 2',{exact:true}).selectOption('608');await expect(page.getByLabel('Teletext page 2',{exact:true})).toHaveCount(0);await expect(page.getByLabel('Caption service 2',{exact:true})).toHaveCount(0);await page.getByLabel('Caption channel 2',{exact:true}).selectOption('2');await page.getByLabel('Teletext page 1',{exact:true}).fill('100');await save();
  const get=async()=>await(await request.get('/streamer/api/v3/streams/'+stream,{headers})).json();let s=await get();expect(s.config_on_disk.flussonix_hls_captions[0]).toEqual({teletext_page:100,language:'de',name:'German'});expect(s.config_on_disk.flussonix_hls_captions[1]).toEqual({channel:2,language:'en',name:'Digital English'});
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('HLS subtitles',{exact:true}).selectOption('inherit');await save();s=await get();expect(s.config_on_disk.flussonix_hls_captions).toBeUndefined();expect(s.flussonix_hls_captions).toEqual(t.flussonix_hls_captions);await page.getByRole('button',{name:'Transcoder',exact:true}).click();await expect(page.getByText('Teletext page 899 · German · de',{exact:true})).toBeVisible();
 }finally{await request.delete('/streamer/api/v3/streams/'+stream,{headers}).catch(()=>{});await request.delete('/streamer/api/v3/templates/'+template,{headers}).catch(()=>{});}
});
test('DVB page and recognition controls validate mixed formats and inherit without JSON',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-dvb-template',stream='ui-dvb-stream';const save=async()=>{await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);};
 try{
  await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();await page.getByLabel('Template name',{exact:true}).fill(template);await page.getByLabel('Input mode',{exact:true}).selectOption('publish');await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');await page.getByLabel('HLS subtitles',{exact:true}).selectOption('convert');
  await expect(page.getByLabel('Caption format 1',{exact:true}).locator('option[value=dvb]')).toHaveCount(1);await page.getByLabel('Caption format 1',{exact:true}).selectOption('dvb');await expect(page.getByLabel('DVB page 1',{exact:true})).toHaveValue('1');await expect(page.getByLabel('Recognition language 1',{exact:true})).toHaveValue('eng');
  for(const invalid of ['-1','65536']){await page.getByLabel('DVB page 1',{exact:true}).fill(invalid);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toContainText('0 to 65535');}
  await page.getByLabel('DVB page 1',{exact:true}).fill('65535');await page.getByLabel('Recognition language 1',{exact:true}).fill('../eng');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toContainText('recognition language');
  await page.getByLabel('Recognition language 1',{exact:true}).fill('eng+deu');await page.getByLabel('Caption language 1',{exact:true}).fill('de');await page.getByLabel('Caption name 1',{exact:true}).fill('Bitmap German');
  await page.getByRole('button',{name:'Add caption channel',exact:true}).click();await page.getByLabel('Caption format 2',{exact:true}).selectOption('708');await page.getByLabel('Caption name 2',{exact:true}).fill('Digital');
  await page.getByRole('button',{name:'Add caption channel',exact:true}).click();await page.getByLabel('Caption format 3',{exact:true}).selectOption('teletext');await page.getByLabel('Caption name 3',{exact:true}).fill('Teletext');
  await page.getByRole('button',{name:'Add caption channel',exact:true}).click();await page.getByLabel('Caption name 4',{exact:true}).fill('Analog');await expect(page.getByRole('button',{name:'Add caption channel',exact:true})).toBeDisabled();await expect(page.getByRole('dialog').locator('textarea')).toHaveCount(0);await save();
  const t=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();expect(t.flussonix_hls_captions[0]).toEqual({dvb_page:65535,ocr_language:'eng+deu',language:'de',name:'Bitmap German'});expect(t.flussonix_hls_captions[1].ocr_language).toBeUndefined();
  expect((await request.put('/streamer/api/v3/streams/'+stream,{headers,data:{$reset:true,template}})).ok()).toBeTruthy();await page.getByRole('button',{name:'Streams',exact:true}).click();await page.getByRole('button',{name:stream,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('HLS subtitles',{exact:true}).selectOption('convert');await expect(page.getByLabel('DVB page 1',{exact:true})).toHaveValue('65535');await expect(page.getByLabel('Recognition language 1',{exact:true})).toHaveValue('eng+deu');
  await page.getByLabel('Caption format 2',{exact:true}).selectOption('dvb');await page.getByLabel('DVB page 2',{exact:true}).fill('65535');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toContainText('distinct caption');
  await page.getByLabel('Caption format 2',{exact:true}).selectOption('608');await expect(page.getByLabel('Recognition language 2',{exact:true})).toHaveCount(0);await expect(page.getByLabel('DVB page 2',{exact:true})).toHaveCount(0);await page.getByLabel('Caption channel 2',{exact:true}).selectOption('2');await page.getByLabel('DVB page 1',{exact:true}).fill('0');await save();
  const get=async()=>await(await request.get('/streamer/api/v3/streams/'+stream,{headers})).json();let s=await get();expect(s.config_on_disk.flussonix_hls_captions[0].dvb_page).toBe(0);expect(s.config_on_disk.flussonix_hls_captions[1].ocr_language).toBeUndefined();
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('HLS subtitles',{exact:true}).selectOption('inherit');await save();s=await get();expect(s.config_on_disk.flussonix_hls_captions).toBeUndefined();expect(s.flussonix_hls_captions).toEqual(t.flussonix_hls_captions);await page.getByRole('button',{name:'Transcoder',exact:true}).click();await expect(page.getByText('DVB page 65535 · Bitmap German · de · eng+deu',{exact:true})).toBeVisible();
 }finally{await request.delete('/streamer/api/v3/streams/'+stream,{headers}).catch(()=>{});await request.delete('/streamer/api/v3/templates/'+template,{headers}).catch(()=>{});}
});
test('native text controls retain full track IDs and template inheritance without JSON',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-native-template',stream='ui-native-stream';const save=async()=>{await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);};
 try{
  await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();await page.getByLabel('Template name',{exact:true}).fill(template);await page.getByLabel('Input URL',{exact:true}).fill('m4s://127.0.0.1:9/owned');await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');await page.getByLabel('HLS subtitles',{exact:true}).selectOption('convert');
  await expect(page.getByLabel('Caption format 1',{exact:true}).locator('option[value=native]')).toHaveCount(1);await page.getByLabel('Caption format 1',{exact:true}).selectOption('native');
  for(const invalid of ['0','4294967296']){await page.getByLabel('Native track ID 1',{exact:true}).fill(invalid);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toContainText('1 to 4294967295');}
  await page.getByLabel('Native track ID 1',{exact:true}).fill('4294967295');await page.getByLabel('Caption language 1',{exact:true}).fill('de');await page.getByLabel('Caption name 1',{exact:true}).fill('Native German');
  await page.getByRole('button',{name:'Add caption channel',exact:true}).click();await page.getByLabel('Caption name 2',{exact:true}).fill('Native English');await save();
  const t=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();expect(t.flussonix_hls_captions).toEqual([{native_track:4294967295,language:'de',name:'Native German'},{native_track:1,language:'en',name:'Native English'}]);
  expect((await request.put('/streamer/api/v3/streams/'+stream,{headers,data:{$reset:true,template}})).ok()).toBeTruthy();await page.getByRole('button',{name:'Streams',exact:true}).click();await page.getByRole('button',{name:stream,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('HLS subtitles',{exact:true}).selectOption('convert');await expect(page.getByLabel('Native track ID 1',{exact:true})).toHaveValue('4294967295');await expect(page.getByRole('dialog').locator('textarea')).toHaveCount(0);
  await page.getByLabel('Caption format 2',{exact:true}).selectOption('608');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toContainText('Native text cannot be mixed');await page.getByLabel('Caption format 2',{exact:true}).selectOption('native');await page.getByLabel('Native track ID 2',{exact:true}).fill('4294967295');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toContainText('distinct caption');await page.getByLabel('Native track ID 2',{exact:true}).fill('7');await save();
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('HLS subtitles',{exact:true}).selectOption('inherit');await save();const s=await(await request.get('/streamer/api/v3/streams/'+stream,{headers})).json();expect(s.config_on_disk.flussonix_hls_captions).toBeUndefined();expect(s.flussonix_hls_captions).toEqual(t.flussonix_hls_captions);await page.getByRole('button',{name:'Transcoder',exact:true}).click();await expect(page.getByText('Native track 4294967295 · Native German · de',{exact:true})).toBeVisible();
 }finally{await request.delete('/streamer/api/v3/streams/'+stream,{headers}).catch(()=>{});await request.delete('/streamer/api/v3/templates/'+template,{headers}).catch(()=>{});}
});
test('reopening a saved source uses acknowledged settings while refresh is delayed',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};const name='ui-save-race';
 const releases:Array<()=>void>=[];let delay=false;
 try{
  expect((await request.put(`/streamer/api/v3/cluster/sources/${name}`,{headers,data:{api_url:'https://source.example/control',cluster_key:'owned-save-race-key'}})).ok()).toBeTruthy();
  await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();
  const edit=()=>page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
  await edit();await page.getByLabel('Source transport',{exact:true}).selectOption('mpegts');
  await page.route('**/streamer/api/v3/config*',async route=>{const response=await route.fetch();if(delay)await new Promise<void>(resolve=>releases.push(resolve));await route.fulfill({response});});
  delay=true;await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
  const saved=await(await request.get(`/streamer/api/v3/cluster/sources/${name}`,{headers})).json();expect(saved.flussonix_transport).toBe('mpegts');
  await edit();await expect(page.getByLabel('Source transport',{exact:true})).toHaveValue('mpegts');
 }finally{delay=false;for(const release of releases)release();await page.unrouteAll({behavior:'wait'});await request.delete(`/streamer/api/v3/cluster/sources/${name}`,{headers}).catch(()=>{});}
});
test('slow successful polling still loads the requested collection',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};const name='ui-slow-poll';
 try{
  expect((await request.put(`/streamer/api/v3/templates/${name}`,{headers,data:{static:false,inputs:[{url:'testsrc://'}]}})).ok()).toBeTruthy();
  await page.route('**/streamer/api/v3/templates',async route=>{const response=await route.fetch();await new Promise(resolve=>setTimeout(resolve,4000));await route.fulfill({response});});
  await page.getByRole('button',{name:'Templates',exact:true}).click();
  await expect(page.getByRole('cell',{name,exact:true})).toBeVisible({timeout:8500});
 }finally{await page.unrouteAll({behavior:'wait'});await request.delete(`/streamer/api/v3/templates/${name}`,{headers}).catch(()=>{});}
});
test('clicking the active tab during a slow load does not stop polling',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};const name='ui-active-poll';let started!:()=>void;const pending=new Promise<void>(resolve=>started=resolve);
 try{
  expect((await request.put(`/streamer/api/v3/templates/${name}`,{headers,data:{static:false,inputs:[{url:'testsrc://'}]}})).ok()).toBeTruthy();
  await page.route('**/streamer/api/v3/templates',async route=>{const response=await route.fetch();started();await new Promise(resolve=>setTimeout(resolve,4000));await route.fulfill({response});});
  await page.getByRole('button',{name:'Templates',exact:true}).click();await pending;
  await page.getByRole('button',{name:'Templates',exact:true}).click();
  await expect(page.getByRole('cell',{name,exact:true})).toBeVisible({timeout:8500});
 }finally{await page.unrouteAll({behavior:'wait'});await request.delete(`/streamer/api/v3/templates/${name}`,{headers}).catch(()=>{});}
});


test('native TLS inputs retain a friendly trusted CA field across secure protocols',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-native-tls-trust';
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,static:false,inputs:[{url:'m4fs://localhost:19990/owned'}]}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 const ca=page.getByLabel('Trusted CA file',{exact:true});const url=page.getByLabel('Input URL',{exact:true});
 await expect(ca).toBeVisible();await ca.fill('relative.pem');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByText('Trusted CA file must be an absolute server path.',{exact:true})).toBeVisible();
 await ca.fill(process.env.FLUSSONIX_TEST_CA_FILE!);
 for(const protocol of ['m4ss','rtsps','m4fs']) {await url.fill(protocol+'://localhost:19990/owned');await expect(ca).toHaveValue(process.env.FLUSSONIX_TEST_CA_FILE!)}
 await page.getByRole('button',{name:'Save',exact:true}).click();let state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].flussonix_tls_ca).toBe(process.env.FLUSSONIX_TEST_CA_FILE);
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await expect(ca).toHaveValue(process.env.FLUSSONIX_TEST_CA_FILE!);await url.fill('m4s://localhost:19990/owned');await expect(ca).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0].flussonix_tls_ca).toBeUndefined();await expect(page.locator('textarea')).toHaveCount(0);await request.delete('/streamer/api/v3/streams/'+name,{headers});
});


test('cluster trust settings persist and clear with endpoint protocol changes',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};const name='ui-cluster-ca';
 expect((await request.put(`/streamer/api/v3/cluster/sources/${name}`,{headers,data:{api_url:'https://localhost:19997',private_payload_url:'https://localhost:19998'}})).ok()).toBeTruthy();
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();
 const edit=async()=>{await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click()};await edit();
 const management=page.getByLabel('Management trusted CA file',{exact:true});const media=page.getByLabel('Private media trusted CA file',{exact:true});await expect(management).toBeVisible();await expect(media).toBeVisible();
 await management.fill('relative.pem');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog').getByRole('alert')).toContainText('Trusted CA file must be an absolute server path');
 await management.fill(process.env.FLUSSONIX_TEST_CA_FILE!);await media.fill(process.env.FLUSSONIX_TEST_CA_FILE!);await page.getByRole('button',{name:'Save',exact:true}).click();
 let saved=await(await request.get(`/streamer/api/v3/cluster/sources/${name}`,{headers})).json();expect(saved.flussonix_tls_ca).toBe(process.env.FLUSSONIX_TEST_CA_FILE);expect(saved.flussonix_media_tls_ca).toBe(process.env.FLUSSONIX_TEST_CA_FILE);
 await edit();await expect(management).toHaveValue(process.env.FLUSSONIX_TEST_CA_FILE!);await expect(media).toHaveValue(process.env.FLUSSONIX_TEST_CA_FILE!);
 await page.getByLabel('Private media URL',{exact:true}).fill('');await expect(media).toHaveValue(process.env.FLUSSONIX_TEST_CA_FILE!);const cleared=page.waitForResponse(r=>r.request().method()==='PUT'&&new URL(r.url()).pathname===`/streamer/api/v3/cluster/sources/${name}`);await page.getByRole('button',{name:'Save',exact:true}).click();expect((await cleared).ok()).toBeTruthy();await expect(page.getByRole('dialog')).toHaveCount(0);
 saved=await(await request.get(`/streamer/api/v3/cluster/sources/${name}`,{headers})).json();expect(saved.private_payload_url).toBeUndefined();expect(saved.flussonix_media_tls_ca).toBe(process.env.FLUSSONIX_TEST_CA_FILE);await edit();
 await page.getByLabel('Private media URL',{exact:true}).fill('http://localhost:19998');await expect(media).toHaveCount(0);await expect(management).toHaveValue(process.env.FLUSSONIX_TEST_CA_FILE!);await page.getByLabel('Management URL',{exact:true}).fill('http://localhost:19997');await expect(management).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();
 saved=await(await request.get(`/streamer/api/v3/cluster/sources/${name}`,{headers})).json();expect(saved.flussonix_tls_ca).toBeUndefined();expect(saved.flussonix_media_tls_ca).toBeUndefined();await expect(page.locator('textarea')).toHaveCount(0);await request.delete(`/streamer/api/v3/cluster/sources/${name}`,{headers});
});

for(const kind of ['streams','templates'] as const) test(`HTTPS pull trust uses friendly fields in ${kind}`,async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};const name='ui-http-ca-'+kind;const caFile=process.env.FLUSSONIX_TEST_CA_FILE!;
 expect((await request.put(`/streamer/api/v3/${kind}/${name}`,{headers,data:{$reset:true,static:false,inputs:[{url:'hlss://localhost:19990/entry'}]}})).ok()).toBeTruthy();
 const edit=async()=>{if(kind==='streams'){await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click()}else{await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click()}};
 await edit();const ca=page.getByLabel('Trusted CA file',{exact:true});const input=page.getByLabel('Input URL',{exact:true});await expect(ca).toBeVisible();await ca.fill('relative.pem');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog').getByRole('alert')).toContainText('Trusted CA file must be an absolute server path');await ca.fill(caFile);
 for(const scheme of ['tshttps','m4fs','m4ss','rtsps','https','hlss']){await input.fill(`${scheme}://localhost:19990/entry`);await expect(ca).toHaveValue(caFile)}await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
 let state=await(await request.get(`/streamer/api/v3/${kind}/${name}`,{headers})).json();expect((state.config_on_disk||state).inputs[0].flussonix_tls_ca).toBe(caFile);
 if(kind==='templates'){const inherited=name+'-inherited';try{expect((await request.put(`/streamer/api/v3/streams/${inherited}`,{headers,data:{$reset:true,template:name}})).ok()).toBeTruthy();const stream=await(await request.get(`/streamer/api/v3/streams/${inherited}`,{headers})).json();expect(stream.inputs[0].flussonix_tls_ca).toBe(caFile);expect(stream.config_on_disk.inputs).toBeUndefined()}finally{await request.delete(`/streamer/api/v3/streams/${inherited}`,{headers})}}
 if(kind==='streams'){await page.getByRole('button',{name:'Edit stream',exact:true}).click()}else{await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click()}
 await expect(ca).toHaveValue(caFile);await ca.fill('');await page.getByRole('button',{name:'Save',exact:true}).click();state=await(await request.get(`/streamer/api/v3/${kind}/${name}`,{headers})).json();expect((state.config_on_disk||state).inputs[0].flussonix_tls_ca).toBeUndefined();
 if(kind==='streams'){await page.getByRole('button',{name:'Edit stream',exact:true}).click()}else{await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click()}
 await ca.fill(caFile);await input.fill('tshttp://localhost:19990/transport');await expect(ca).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();state=await(await request.get(`/streamer/api/v3/${kind}/${name}`,{headers})).json();expect((state.config_on_disk||state).inputs[0].flussonix_tls_ca).toBeUndefined();await expect(page.locator('textarea')).toHaveCount(0);await request.delete(`/streamer/api/v3/${kind}/${name}`,{headers});
});

test('friendly CPU HEVC and audio controls round-trip template profiles independently',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-codec-template-'+Date.now();
 await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();
 await page.getByLabel('Template name',{exact:true}).fill(name);await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');
 await page.getByLabel('Transcoding',{exact:true}).selectOption('libx265');await page.getByLabel('Video bitrate (kb/s)',{exact:true}).fill('1100');
 await page.getByLabel('Audio encoding',{exact:true}).selectOption('mp2a');await page.getByLabel('Audio bitrate (kb/s)',{exact:true}).selectOption('192');
 await expect(page.locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('cell',{name,exact:true})).toBeVisible();
 const read=async()=>(await(await request.get('/streamer/api/v3/templates/'+name,{headers})).json()).transcoder;
 expect(await read()).toEqual({encoder:'libx265',vb:1100,acodec:'mp2a',ab:192});
 await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
 await page.getByLabel('Transcoding',{exact:true}).selectOption('libx264');await expect(page.getByLabel('Audio encoding',{exact:true})).toHaveValue('mp2a');
 await page.getByLabel('Audio encoding',{exact:true}).selectOption('copy');await expect(page.getByLabel('Video bitrate (kb/s)',{exact:true})).toHaveValue('1100');await expect(page.getByLabel('Audio bitrate (kb/s)',{exact:true})).toHaveCount(0);
 await page.getByRole('button',{name:'Save',exact:true}).click();expect(await read()).toEqual({encoder:'libx264',vb:1100,acodec:'copy'});
});

test('audio-only stream override keeps independent template video inheritance',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-codec-inherit',name='ui-audio-only';
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{static:false,transcoder:{encoder:'libx265',vb:900,acodec:'mp2a',ab:192}}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{template}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 await expect(page.getByLabel('Transcoding',{exact:true})).toHaveValue('inherit');await page.getByLabel('Audio encoding',{exact:true}).selectOption('mp3');
 await expect(page.getByLabel('Transcoding',{exact:true})).toHaveValue('inherit');await expect(page.getByLabel('Audio bitrate (kb/s)',{exact:true})).toHaveValue('128');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();
 const read=async()=>await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();
 expect((await read()).config_on_disk.transcoder).toEqual({acodec:'mp3',ab:128});
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{transcoder:{encoder:'libx264',vb:1200,acodec:'aac',ab:96}}})).ok()).toBeTruthy();
 expect((await read()).transcoder).toEqual({encoder:'libx264',vb:1200,acodec:'mp3',ab:128});
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Transcoding',{exact:true}).selectOption('copy');
 await expect(page.getByLabel('Audio encoding',{exact:true})).toHaveValue('mp3');await page.getByLabel('Transcoding',{exact:true}).selectOption('inherit');
 await expect(page.getByLabel('Audio encoding',{exact:true})).toHaveValue('mp3');await page.getByLabel('Audio encoding',{exact:true}).selectOption('inherit');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();
 expect((await read()).config_on_disk.transcoder).toBeUndefined();expect((await read()).transcoder.acodec).toBe('aac');
});

test('changing audio retains legacy empty-profile video encoding',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-legacy-codecs';
 expect((await request.put('/streamer/api/v3/templates/'+name,{headers,data:{static:false,transcoder:{}}})).ok()).toBeTruthy();
 await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
 await expect(page.getByLabel('Transcoding',{exact:true})).toHaveValue('libx264');await page.getByLabel('Audio encoding',{exact:true}).selectOption('mp3');
 await expect(page.getByLabel('Transcoding',{exact:true})).toHaveValue('libx264');await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('cell',{name,exact:true})).toBeVisible();const t=await(await request.get('/streamer/api/v3/templates/'+name,{headers})).json();expect(t.transcoder).toEqual({encoder:'libx264',acodec:'mp3',ab:128});
});

test('partial and pinned audio overrides retain the effective template bitrate',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-codec-rates-'+Date.now(),name='ui-partial-audio-'+Date.now();
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{static:false,transcoder:{encoder:'libx265',vb:1800,acodec:'mp3',ab:320}}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{template,transcoder:{encoder:'libx265',acodec:'mp3'}}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 await expect(page.getByLabel('Audio bitrate (kb/s)',{exact:true})).toHaveValue('320');await expect(page.getByLabel('Video bitrate (kb/s)',{exact:true})).toHaveValue('1800');await page.getByLabel('Transcoding',{exact:true}).selectOption('inherit');
 await page.getByLabel('Audio encoding',{exact:true}).selectOption('inherit');await page.getByLabel('Audio encoding',{exact:true}).selectOption('mp3');
 await expect(page.getByLabel('Audio bitrate (kb/s)',{exact:true})).toHaveValue('320');await expect(page.getByLabel('Transcoding',{exact:true})).toHaveValue('inherit');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();
 const stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.config_on_disk.transcoder).toEqual({acodec:'mp3',ab:320});expect(stream.transcoder.encoder).toBe('libx265');
});

 test('editing inherited legacy audio retains the existing video encoder',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-legacy-inherited',name='ui-legacy-stream';
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{static:false,transcoder:{}}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{template}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Audio encoding',{exact:true}).selectOption('mp3');
 await expect(page.getByLabel('Transcoding',{exact:true})).toHaveValue('inherit');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();
 const stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.transcoder.encoder).toBe('libx264');expect(stream.transcoder.acodec).toBe('mp3');
 });

test('bitrate-only overrides keep inherited codecs and matching bitrate controls',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-rate-only-template-'+Date.now(),name='ui-rate-only-'+Date.now();
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{static:false,transcoder:{encoder:'libx265',vb:1800,acodec:'mp3',ab:320}}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{template,transcoder:{vb:1000,ab:128}}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 await expect(page.getByLabel('Transcoding',{exact:true})).toHaveValue('inherit');await expect(page.getByLabel('Audio encoding',{exact:true})).toHaveValue('inherit');
 await expect(page.getByLabel('Video bitrate (kb/s)',{exact:true})).toHaveValue('1000');await expect(page.getByLabel('Audio bitrate (kb/s)',{exact:true})).toHaveJSProperty('tagName','SELECT');await expect(page.getByLabel('Audio bitrate (kb/s)',{exact:true})).toHaveValue('128');
 await page.getByLabel('Video bitrate (kb/s)',{exact:true}).fill('2000');await page.getByLabel('Audio bitrate (kb/s)',{exact:true}).selectOption('320');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();
 const stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.config_on_disk.transcoder).toEqual({vb:2000,ab:320});expect(stream.transcoder).toEqual({encoder:'libx265',vb:2000,acodec:'mp3',ab:320});
 await expect(page.getByText('Use template video · 2000 kb/s · Use template / default audio · 320 kb/s',{exact:true})).toBeVisible();
});

test('audio bitrate edits preserve standalone and inherited legacy video defaults',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const suffix=Date.now(),direct='ui-legacy-rate-'+suffix,parent='ui-legacy-rate-parent-'+suffix,name='ui-legacy-rate-stream-'+suffix;
 for(const template of [direct,parent])expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{static:false,transcoder:{}}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{template:parent}})).ok()).toBeTruthy();
 await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('row').filter({has:page.getByRole('cell',{name:direct,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
 await expect(page.getByLabel('Audio bitrate (kb/s)',{exact:true})).toHaveValue('96');await page.getByLabel('Audio bitrate (kb/s)',{exact:true}).fill('128');await expect(page.getByLabel('Transcoding',{exact:true})).toHaveValue('libx264');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('cell',{name:direct,exact:true})).toBeVisible();
 const template=await(await request.get('/streamer/api/v3/templates/'+direct,{headers})).json();expect(template.transcoder).toEqual({encoder:'libx264',ab:128});
 await page.getByRole('button',{name:'Streams',exact:true}).click();await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 await page.getByLabel('Audio bitrate (kb/s)',{exact:true}).fill('128');await expect(page.getByLabel('Transcoding',{exact:true})).toHaveValue('inherit');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();
 const stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.config_on_disk.transcoder).toEqual({ab:128});expect(stream.transcoder.encoder).toBe('libx264');
});

test('NVIDIA HEVC and independent audio persist with readable host readiness',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-gpu-codec-'+Date.now(), stream=name+'-stream';
 await page.getByRole('button',{name:'Templates',exact:true}).click();
 await page.getByRole('button',{name:'Add template',exact:true}).click();
 await page.getByLabel('Template name',{exact:true}).fill(name);
 await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');
 await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');
 await page.getByLabel('Transcoding',{exact:true}).selectOption('hevc_nvenc');
 await page.getByLabel('Video bitrate (kb/s)',{exact:true}).fill('1400');
 await page.getByLabel('Audio encoding',{exact:true}).selectOption('mp3');
 await page.getByLabel('Audio bitrate (kb/s)',{exact:true}).selectOption('128');
 await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('cell',{name,exact:true})).toBeVisible();
 const saved=await(await request.get('/streamer/api/v3/templates/'+name,{headers})).json();
 expect(saved.transcoder).toEqual({encoder:'hevc_nvenc',vb:1400,acodec:'mp3',ab:128});
 expect((await request.put('/streamer/api/v3/streams/'+stream,{headers,data:{template:name,static:false}})).ok()).toBeTruthy();
 await page.getByRole('button',{name:'Streams',exact:true}).click();
 await expect(page.getByRole('button',{name:stream,exact:true})).toBeVisible();
 await expect(page.getByRole('row').filter({has:page.getByRole('button',{name:stream,exact:true})})).toContainText('NVIDIA HEVC / H.265');
 await page.getByRole('button',{name:stream,exact:true}).click();
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 await expect(page.getByLabel('Transcoding',{exact:true})).toHaveValue('inherit');
 await page.getByLabel('Audio encoding',{exact:true}).selectOption('copy');
 await page.getByRole('button',{name:'Save',exact:true}).click();
 const effective=await(await request.get('/streamer/api/v3/streams/'+stream,{headers})).json();
 expect(effective.transcoder.encoder).toBe('hevc_nvenc');expect(effective.transcoder.acodec).toBe('copy');
 expect(effective.config_on_disk.transcoder.encoder).toBeUndefined();
 await page.getByRole('button',{name:'← Streams',exact:true}).click();
 await page.getByText('Build capabilities and compatibility',{exact:true}).click();
 const caps=await(await request.get('/flussonix/api/v1/capabilities',{headers})).json();
 const readiness:Record<string,string>={available:'Initialization passed',unavailable:'Unavailable on this host',probe_failed:'Readiness check failed',timed_out:'Readiness check timed out'};
 for(const p of caps.transcoding.gpu_profiles){
  await expect(page.getByText('NVIDIA '+p.codec+' — '+readiness[p.status],{exact:true})).toBeVisible();
 }
 await expect(page.getByText('Initialization checks do not qualify delivered GPU media.',{exact:true})).toBeVisible();
 await expect(page.locator('textarea')).toHaveCount(0);
});

test('slow GPU readiness does not delay stream management',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-gpu-slow-'+Date.now();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{static:false,inputs:[{url:'testsrc://'}]}})).ok()).toBeTruthy();
 await page.getByRole('button',{name:'Sign out',exact:true}).click();
 let release:()=>void=()=>{};const held=new Promise<void>(r=>release=r);
 await page.route('**/flussonix/api/v1/capabilities',async route=>{await held;await route.continue()});
 try{
  await page.getByLabel('Username').fill(process.env.FLUSSONIX_ADMIN_USER||'admin');
  await page.getByLabel('Password',{exact:true}).fill(process.env.FLUSSONIX_ADMIN_PASSWORD!);
  await page.getByRole('button',{name:'Sign in',exact:true}).click();
  await expect(page.getByRole('button',{name,exact:true})).toBeVisible({timeout:5000});
  await page.getByRole('button',{name,exact:true}).click();
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();
  await page.getByLabel('Title',{exact:true}).fill('Management while readiness is pending');
  await page.getByRole('button',{name:'Save',exact:true}).click();
  await expect(page.getByRole('heading',{name:'Management while readiness is pending',exact:true})).toBeVisible({timeout:5000});
 }finally{release();await page.unrouteAll({behavior:'wait'});}
});

test('SRT destinations have friendly template controls and inherited stream overrides',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-srt-template-'+Date.now(),name=template+'-stream';
 await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();
 await page.getByLabel('Template name',{exact:true}).fill(template);await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');
 await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');
 await page.getByLabel('Destination settings',{exact:true}).selectOption('override');
 await page.getByLabel('Destination URL 1',{exact:true}).fill('srt://127.0.0.1:19990');
 await page.getByLabel('Stream ID 1',{exact:true}).fill('#!::r=owned,m=publish,password=owned-id-secret');
 await page.getByLabel('Passphrase 1',{exact:true}).fill('owned-push-secret');
 await expect(page.getByLabel('Passphrase 1',{exact:true})).toHaveAttribute('type','password');
 await expect(page.getByLabel('Stream ID 1',{exact:true})).toHaveAttribute('type','password');
 await page.getByLabel('Latency (milliseconds) 1',{exact:true}).fill('250');
 await page.getByLabel('Connection timeout (seconds) 1',{exact:true}).fill('2');
 await page.getByLabel('Retry interval (seconds) 1',{exact:true}).fill('7');
 await page.getByLabel('Destination enabled 1',{exact:true}).uncheck();
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('cell',{name:template,exact:true})).toBeVisible();
 const saved=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();
 expect(saved.pushes).toEqual([{url:'srt://127.0.0.1:19990',streamid:'#!::r=owned,m=publish,password=owned-id-secret',passphrase:'owned-push-secret',latency:250,connect_timeout:2,retry_timeout:7,disabled:true}]);
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{template,static:false}})).ok()).toBeTruthy();
 await page.getByRole('button',{name:'Streams',exact:true}).click();await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();
 await page.getByRole('button',{name:'Output',exact:true}).click();await expect(page.getByText('1. srt://127.0.0.1:19990 · Disabled · Encrypted',{exact:true})).toBeVisible();
 await expect(page.locator('body')).not.toContainText('owned-id-secret');await expect(page.locator('body')).not.toContainText('owned-push-secret');
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await expect(page.getByLabel('Destination settings',{exact:true})).toHaveValue('inherit');
 await page.getByLabel('Destination settings',{exact:true}).selectOption('none');await page.getByRole('button',{name:'Save',exact:true}).click();
 let stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.pushes).toEqual([]);expect(stream.config_on_disk.pushes).toEqual([]);
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Destination settings',{exact:true}).selectOption('inherit');await page.getByRole('button',{name:'Save',exact:true}).click();
 stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.pushes).toEqual(saved.pushes);expect(stream.config_on_disk.pushes).toBeUndefined();
 await request.delete('/streamer/api/v3/streams/'+name,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers});
});

test('SRT destinations validate secrets and expand raw stream ID queries without JSON',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-srt-query-'+Date.now();
 const raw='srt://127.0.0.1:19990?streamid=#!::r=owned,m=publish,password=owned-query-id&passphrase=owned-query-secret&latency=200';
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{static:false,inputs:[{url:'testsrc://'}],pushes:[{url:raw,disabled:true}]}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();
 await expect(page.locator('body')).not.toContainText('owned-query-id');await expect(page.locator('body')).not.toContainText('owned-query-secret');
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await expect(page.getByLabel('Stream ID 1',{exact:true})).toHaveValue('#!::r=owned,m=publish,password=owned-query-id');
 await expect(page.getByLabel('Destination URL 1',{exact:true})).toHaveValue('srt://127.0.0.1:19990');
 await page.getByLabel('Passphrase 1',{exact:true}).fill('short');await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('dialog').getByRole('alert')).toContainText('10 to 79');
 await page.getByLabel('Passphrase 1',{exact:true}).fill('owned-updated-secret');await page.getByLabel('Latency (milliseconds) 1',{exact:true}).fill('300');
 await expect(page.locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();
 const saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();
 expect(saved.pushes[0]).toEqual({url:'srt://127.0.0.1:19990',streamid:'#!::r=owned,m=publish,password=owned-query-id',passphrase:'owned-updated-secret',latency:300,disabled:true});
 await request.delete('/streamer/api/v3/streams/'+name,{headers});
});

test('SRT destinations reject malformed query encoding before expanding fields',async({page})=>{
 await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();
 await page.getByLabel('Template name',{exact:true}).fill('ui-srt-invalid-encoding-'+Date.now());await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');
 await page.getByLabel('Destination settings',{exact:true}).selectOption('override');await page.getByLabel('Destination URL 1',{exact:true}).fill('srt://127.0.0.1:19990?streamid=%FF');
 await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('dialog').getByRole('alert')).toContainText('Destination URL');
 await expect(page.getByLabel('Stream ID 1',{exact:true})).toHaveValue('');
 await page.getByRole('button',{name:'Cancel',exact:true}).click();
});

test('direct RTP forms persist friendly input and destination controls without JSON',async({page,request})=>{
 test.setTimeout(60000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};const name='ui-direct-rtp';
 expect((await request.put(`/streamer/api/v3/streams/${name}`,{headers,data:{$reset:true,disabled:true,static:false,inputs:[{url:'hls://example.net/owned/index.m3u8'}]}})).ok()).toBeTruthy();
 try{
  await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Input URL',{exact:true}).fill('rtp://127.0.0.1:39002');
  await expect(page.getByLabel('RTP source IP',{exact:true})).toBeVisible();await page.getByLabel('RTP source IP',{exact:true}).fill('127.0.0.1');await page.getByLabel('RTP jitter (milliseconds)',{exact:true}).fill('25');
  await page.getByLabel('RTP receive buffer (MiB)',{exact:true}).fill('33');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog').getByRole('alert')).toContainText('receive buffer');
  const buffer=page.getByLabel('RTP receive buffer (MiB)',{exact:true});await buffer.fill('abc');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog').getByRole('alert')).toContainText('receive buffer');await buffer.fill('');await buffer.pressSequentially('1.');await expect(buffer).toHaveValue('1.');await buffer.pressSequentially('5');await expect(buffer).toHaveValue('1.5');
  await page.getByLabel('Direct transport destinations',{exact:true}).selectOption('override');await page.getByLabel('RTP destination URL 1',{exact:true}).fill('rtp://127.0.0.1:39004');await page.getByLabel('RTP maximum bitrate (Mbps) 1',{exact:true}).fill('10');
  await expect(page.locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
  let data=await(await request.get(`/streamer/api/v3/streams/${name}`,{headers})).json();expect(data.config_on_disk.inputs[0].flussonix_rtp).toMatchObject({source_ip:'127.0.0.1',jitter_ms:25,receive_buffer_bytes:1572864});expect(data.config_on_disk.flussonix_rtp_outputs[0]).toMatchObject({url:'rtp://127.0.0.1:39004',max_mbps:10});
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await expect(page.getByLabel('RTP source IP',{exact:true})).toHaveValue('127.0.0.1');await expect(page.getByLabel('RTP receive buffer (MiB)',{exact:true})).toHaveValue('1.5');await page.getByLabel('Input URL',{exact:true}).fill('hls://example.net/owned/index.m3u8');await expect(page.getByLabel('RTP source IP',{exact:true})).toHaveCount(0);await page.getByLabel('Direct transport destinations',{exact:true}).selectOption('none');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
  data=await(await request.get(`/streamer/api/v3/streams/${name}`,{headers})).json();expect(data.config_on_disk.inputs[0].flussonix_rtp).toBeUndefined();expect(data.config_on_disk.flussonix_rtp_outputs).toEqual([]);
 }finally{await request.delete(`/streamer/api/v3/streams/${name}`,{headers})}
});

test('direct transport template destinations inherit, override and clear without JSON',async({page,request})=>{
 test.setTimeout(60000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};const template='ui-direct-template-'+Date.now(),name=template+'-stream';
 const outputs=[{url:'rtp://127.0.0.1:39004',disabled:true,max_mbps:20}];
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{disabled:true,static:false,inputs:[{url:'testsrc://'}],flussonix_rtp_outputs:outputs}})).ok()).toBeTruthy();expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{template}})).ok()).toBeTruthy();
 try{await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 // The fixtures are created outside the UI. A poll can read templates before
 // creation and streams after it, so wait for the inherited destination to load.
 const destinations=page.getByRole('group',{name:'RTP and SRTP destinations',exact:true});
 await expect(destinations).toContainText('1. rtp://127.0.0.1:39004 · Disabled · Plaintext · MPEG-TS / PT33');
 await expect(page.getByLabel('Direct transport destinations',{exact:true})).toHaveValue('inherit');await page.getByLabel('Direct transport destinations',{exact:true}).selectOption('override');await expect(page.getByLabel('RTP maximum bitrate (Mbps) 1',{exact:true})).toHaveValue('20');await page.getByLabel('RTP maximum bitrate (Mbps) 1',{exact:true}).fill('30');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
 let data=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(data.config_on_disk.flussonix_rtp_outputs[0].max_mbps).toBe(30);
 for(const mode of ['none','inherit']){await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Direct transport destinations',{exact:true}).selectOption(mode);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);data=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();if(mode==='none')expect(data.flussonix_rtp_outputs).toEqual([]);else{expect(data.config_on_disk.flussonix_rtp_outputs).toBeUndefined();expect(data.flussonix_rtp_outputs).toEqual(outputs);}}
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers});}
});

test('secure direct transport uses key-file references and clears them on plaintext change',async({page,request})=>{
 test.setTimeout(60000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};const name='ui-direct-secure-'+Date.now();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{disabled:true,static:false,inputs:[{url:'rtp://127.0.0.1:39002'}]}})).ok()).toBeTruthy();
 try{await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Input URL',{exact:true}).fill('srtp://127.0.0.1:39002');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog').getByRole('alert')).toContainText('key file');await page.getByLabel('SRTP key file',{exact:true}).fill('/etc/flussonix/keys/owned-input.key');await page.getByLabel('Direct transport destinations',{exact:true}).selectOption('override');await page.getByLabel('RTP destination URL 1',{exact:true}).fill('srtp://127.0.0.1:39004');await page.getByLabel('SRTP key file 1',{exact:true}).fill('/etc/flussonix/keys/owned-output.key');await expect(page.locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
 let data=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(data.config_on_disk.inputs[0].flussonix_rtp.key_file).toBe('/etc/flussonix/keys/owned-input.key');expect(data.config_on_disk.flussonix_rtp_outputs[0].flussonix_rtp.key_file).toBe('/etc/flussonix/keys/owned-output.key');await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Input URL',{exact:true}).fill('rtp://127.0.0.1:39002');await page.getByLabel('RTP destination URL 1',{exact:true}).fill('rtp://127.0.0.1:39004');await expect(page.getByLabel('SRTP key file',{exact:true})).toHaveCount(0);await expect(page.getByLabel('SRTP key file 1',{exact:true})).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);data=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(data.config_on_disk.inputs[0].flussonix_rtp?.key_file).toBeUndefined();expect(data.config_on_disk.flussonix_rtp_outputs[0].flussonix_rtp?.key_file).toBeUndefined();
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});}
});
test('VAAPI quality and bitrate modes persist and clear hardware options on CPU switch',async({page,request})=>{
 const name='ui-vaapi-'+Date.now();
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 await page.getByRole('button',{name:'Add stream'}).click();await page.getByLabel('Stream name',{exact:true}).fill(name);await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');
 await page.getByLabel('Transcoding',{exact:true}).selectOption('h264_vaapi');
 await expect(page.getByLabel('Video bitrate (kb/s)',{exact:true})).toHaveCount(0);
 await page.getByLabel('VAAPI quality (QP)',{exact:true}).fill('27');await page.getByLabel('VAAPI render device',{exact:true}).fill('/dev/dri/renderD129');await page.getByLabel('VAAPI low power',{exact:true}).selectOption('on');
 await expect(page.locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();
 let stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.transcoder.qp).toBe(27);expect(stream.transcoder.vb).toBeUndefined();expect(stream.transcoder.low_power).toBe(true);
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('VAAPI rate control',{exact:true}).selectOption('cbr');await expect(page.getByLabel('VAAPI quality (QP)',{exact:true})).toHaveCount(0);await page.getByLabel('Video bitrate (kb/s)',{exact:true}).fill('1200');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.transcoder.qp).toBeUndefined();expect(stream.transcoder.vb).toBe(1200);
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Transcoding',{exact:true}).selectOption('libx264');await expect(page.getByLabel('VAAPI render device',{exact:true})).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();for(const key of ['vaapi_device','low_power','vaapi_rc','qp'])expect(stream.transcoder[key]).toBeUndefined();
});
test('elementary RTP uses labeled SDP references and clears them when switching to MPEG-TS',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};const name='ui-elementary-'+Date.now();
 await page.getByRole('button',{name:'Add stream'}).click();await page.getByLabel('Stream name',{exact:true}).fill(name);await page.getByLabel('Input URL',{exact:true}).fill('rtp://127.0.0.1:50040');
 await page.getByLabel('RTP input profile',{exact:true}).selectOption('elementary');await page.getByLabel('RTP input SDP file',{exact:true}).fill('/tmp/owned-input.sdp');await page.getByLabel('Direct transport destinations',{exact:true}).selectOption('override');await page.getByLabel('RTP destination URL 1',{exact:true}).fill('rtp://127.0.0.1:50044');await page.getByLabel('RTP destination profile 1',{exact:true}).selectOption('elementary');await page.getByLabel('RTP destination enabled 1',{exact:true}).uncheck();
 await expect(page.locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();let saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(saved.inputs[0].flussonix_rtp.sdp_file).toBe('/tmp/owned-input.sdp');expect(saved.flussonix_rtp_outputs[0].flussonix_rtp.profile).toBe('elementary');
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('RTP input profile',{exact:true}).selectOption('mp2t');await expect(page.getByLabel('RTP input SDP file',{exact:true})).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(saved.inputs[0].flussonix_rtp?.sdp_file).toBeUndefined();
});
test('elementary receiver SDP can be viewed and downloaded from actual active media',async({page,request})=>{
 test.setTimeout(60000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')},name='ui-elementary-sdp-'+Date.now();
 let port=0;let sockets:dgram.Socket[]=[];
 for(let tries=0;tries<32;tries++){port=40000+Math.floor(Math.random()*20000);try{for(let i=0;i<4;i++){const socket=dgram.createSocket('udp4');sockets.push(socket);socket.on('message',()=>{});await new Promise<void>((resolve,reject)=>{socket.once('error',reject);socket.bind(port+i,'127.0.0.1',()=>{socket.removeListener('error',reject);resolve()})})}break}catch{for(const socket of sockets){try{socket.close()}catch{}}sockets=[]}}
 expect(sockets).toHaveLength(4);
 try{
  expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{inputs:[{url:'testsrc://'}],flussonix_rtp_outputs:[{url:'rtp://127.0.0.1:'+port,flussonix_rtp:{profile:'elementary'}}]}})).ok()).toBeTruthy();
  await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Output',exact:true}).click();
  const region=page.getByRole('region',{name:'Elementary RTP SDP',exact:true});await expect(region.getByRole('button',{name:'View SDP 1',exact:true})).toBeEnabled({timeout:20000});await region.getByRole('button',{name:'View SDP 1',exact:true}).click();
  await expect(region.locator('pre')).toContainText('m=video '+port+' RTP/AVP 96');await expect(region.locator('pre')).toContainText('MPEG4-GENERIC/48000/2');await expect(region.locator('textarea')).toHaveCount(0);
  const downloaded=page.waitForEvent('download');await region.getByRole('button',{name:'Download SDP 1',exact:true}).click();const file=await downloaded;expect(file.suggestedFilename()).toBe(name+'-1.sdp');const stream=await file.createReadStream();let text='';for await(const chunk of stream!)text+=chunk.toString();expect(text).toContain('m=audio '+(port+2)+' RTP/AVP 97');
  await page.addStyleTag({content:':root{font-family:"DejaVu Sans",sans-serif}'});await page.setViewportSize({width:393,height:852});await expect(region).toBeVisible();expect(await page.evaluate(()=>document.documentElement.scrollWidth>window.innerWidth)).toBe(false);
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});for(const socket of sockets)socket.close()}
});
test('elementary template descriptors inherit through ordinary title edits',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')},template='ui-elementary-template-'+Date.now(),name=template+'-stream';
 const input={url:'rtp://127.0.0.1:50340',flussonix_rtp:{profile:'elementary',sdp_file:'/tmp/owned-template.sdp'}},output={url:'rtp://127.0.0.1:50360',disabled:true,flussonix_rtp:{profile:'elementary'}};
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{disabled:true,static:false,inputs:[input],flussonix_rtp_outputs:[output]}})).ok()).toBeTruthy();expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{template}})).ok()).toBeTruthy();
 try{
  await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Edit stream',exact:true}).click();await expect(page.getByLabel('Input URL',{exact:true})).toHaveCount(0);await expect(page.getByLabel('Direct transport destinations',{exact:true})).toHaveValue('inherit');await page.getByLabel('Title',{exact:true}).fill('Owned elementary inheritance');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
  const saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(saved.inputs).toEqual([input]);expect(saved.flussonix_rtp_outputs).toEqual([output]);expect(saved.config_on_disk.inputs).toBeUndefined();expect(saved.config_on_disk.flussonix_rtp_outputs).toBeUndefined();
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Direct transport destinations',{exact:true}).selectOption('override');await expect(page.getByLabel('RTP destination profile 1',{exact:true})).toHaveValue('elementary');await page.getByLabel('RTP destination URL 1',{exact:true}).fill('srtp://127.0.0.1:50360');await expect(page.getByLabel('RTP destination profile 1',{exact:true})).toHaveValue('elementary');await page.getByLabel('RTP destination profile 1',{exact:true}).selectOption('mp2t');await page.getByLabel('SRTP key file 1',{exact:true}).fill('/tmp/owned-output.key');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);const secure=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(secure.flussonix_rtp_outputs[0].flussonix_rtp.profile).toBeUndefined();expect(secure.flussonix_rtp_outputs[0].flussonix_rtp.key_file).toBe('/tmp/owned-output.key');
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers})}
});

test('secure elementary fields preserve profiles on URL changes and remove stale key references',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')},name='ui-secure-elementary-'+Date.now();
 await page.getByRole('button',{name:'Add stream'}).click();await page.getByLabel('Stream name',{exact:true}).fill(name);await page.getByLabel('Input URL',{exact:true}).fill('srtp://127.0.0.1:50440');
 await page.getByLabel('RTP input profile',{exact:true}).selectOption('elementary');await page.getByLabel('RTP input SDP file',{exact:true}).fill('/tmp/owned-secure-input.sdp');await page.getByLabel('SRTP key file',{exact:true}).fill('/tmp/owned-secure-input.key');
 await page.getByLabel('Direct transport destinations',{exact:true}).selectOption('override');await page.getByLabel('RTP destination URL 1',{exact:true}).fill('srtp://127.0.0.1:50460');await page.getByLabel('RTP destination profile 1',{exact:true}).selectOption('elementary');await page.getByLabel('SRTP key file 1',{exact:true}).fill('/tmp/owned-secure-output.key');await page.getByLabel('RTP destination enabled 1',{exact:true}).uncheck();await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');
 await expect(page.locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('heading',{name,exact:true})).toBeVisible();
 try{
 let saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(saved.inputs[0].flussonix_rtp.profile).toBe('elementary');expect(saved.flussonix_rtp_outputs[0].flussonix_rtp.profile).toBe('elementary');
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Input URL',{exact:true}).fill('rtp://127.0.0.1:50440');await page.getByLabel('RTP destination URL 1',{exact:true}).fill('rtp://127.0.0.1:50460');await expect(page.getByLabel('RTP input profile',{exact:true})).toHaveValue('elementary');await expect(page.getByLabel('RTP input SDP file',{exact:true})).toHaveValue('/tmp/owned-secure-input.sdp');await expect(page.getByLabel('RTP destination profile 1',{exact:true})).toHaveValue('elementary');await expect(page.getByLabel('SRTP key file',{exact:true})).toHaveCount(0);await expect(page.getByLabel('SRTP key file 1',{exact:true})).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
 saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(saved.inputs[0].flussonix_rtp.key_file).toBeUndefined();expect(saved.flussonix_rtp_outputs[0].flussonix_rtp.key_file).toBeUndefined();expect(saved.inputs[0].flussonix_rtp.sdp_file).toBe('/tmp/owned-secure-input.sdp');
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers})}
});
test('SRTP track protection uses labeled stream controls and clears on plaintext',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')},name='ui-srtp-tracks-'+Date.now();
 await page.getByRole('button',{name:'Add stream'}).click();await page.getByLabel('Stream name',{exact:true}).fill(name);
 await page.getByLabel('Input URL',{exact:true}).fill('srtp://127.0.0.1:50540');
 await page.getByLabel('RTP input profile',{exact:true}).selectOption('elementary');
 await page.getByLabel('RTP input SDP file',{exact:true}).fill('/tmp/owned-tracks.sdp');
 await page.getByLabel('SRTP input protection',{exact:true}).selectOption('separate');
 await page.getByLabel('Track key file 1',{exact:true}).fill('/tmp/track-a.key');
 await page.getByRole('button',{name:'Add track key',exact:true}).click();
 await page.getByLabel('Track key file 2',{exact:true}).fill('/tmp/track-b.key');
 await page.getByLabel('Allow reused SRTP receiver key',{exact:true}).check();
 await page.getByLabel('Direct transport destinations',{exact:true}).selectOption('override');
 await page.getByLabel('RTP destination URL 1',{exact:true}).fill('srtp://127.0.0.1:50560');
 await page.getByLabel('RTP destination profile 1',{exact:true}).selectOption('elementary');
 await page.getByLabel('SRTP destination protection 1',{exact:true}).selectOption('per-track');
 await page.getByLabel('SRTP track ID 1.1',{exact:true}).fill('7');
 await page.getByLabel('SRTP track media 1.1',{exact:true}).selectOption('audio');
 await page.getByLabel('SRTP track encoding 1.1',{exact:true}).fill('MPEG4-GENERIC/48000/2');
 await page.getByLabel('SRTP track key file 1.1',{exact:true}).fill('/tmp/out-a.key');
 await page.getByRole('button',{name:'Add SRTP track 1',exact:true}).click();
 await page.getByLabel('SRTP track ID 1.2',{exact:true}).fill('9');
 await page.getByLabel('SRTP track media 1.2',{exact:true}).selectOption('audio');
 await page.getByLabel('SRTP track encoding 1.2',{exact:true}).fill('MPA/90000');
 await page.getByLabel('SRTP track key file 1.2',{exact:true}).fill('/tmp/out-b.key');
 await page.getByLabel('RTP destination enabled 1',{exact:true}).uncheck();
 await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');
 await page.getByLabel('SRTP track ID 1.2',{exact:true}).fill('0');
 await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('dialog').getByRole('alert')).toContainText('output tracks');
 await page.getByLabel('SRTP track ID 1.2',{exact:true}).fill('9');
 await expect(page.getByRole('dialog').locator('textarea')).toHaveCount(0);
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
 try{
  let saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();
  expect(saved.inputs[0].flussonix_rtp.track_key_files).toEqual(['/tmp/track-a.key','/tmp/track-b.key']);
  expect(saved.inputs[0].flussonix_rtp.allow_legacy_reused_key).toBe(true);
  expect(saved.flussonix_rtp_outputs[0].flussonix_rtp.track_keys).toEqual([
   {track_id:7,media:'audio',encoding:'MPEG4-GENERIC/48000/2',key_file:'/tmp/out-a.key'},
   {track_id:9,media:'audio',encoding:'MPA/90000',key_file:'/tmp/out-b.key'}]);
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();
  await expect(page.getByLabel('Track key file 2',{exact:true})).toHaveValue('/tmp/track-b.key');
  await expect(page.getByLabel('SRTP track ID 1.2',{exact:true})).toHaveValue('9');
  await page.getByLabel('SRTP input protection',{exact:true}).selectOption('shared');
  await page.getByLabel('SRTP key file',{exact:true}).fill('/tmp/shared.key');
  await page.getByLabel('Expected SSRC 1',{exact:true}).fill('101');
  await page.getByRole('button',{name:'Add expected SSRC',exact:true}).click();
  await page.getByLabel('Expected SSRC 2',{exact:true}).fill('202');
  await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
  saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();
  expect(saved.inputs[0].flussonix_rtp.track_key_files).toBeUndefined();
  expect(saved.inputs[0].flussonix_rtp.expected_ssrcs).toEqual([101,202]);
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();
  await page.getByLabel('RTP input profile',{exact:true}).selectOption('mp2t');
  await page.getByLabel('RTP destination profile 1',{exact:true}).selectOption('mp2t');
  await expect(page.getByLabel('Expected SSRC 1',{exact:true})).toHaveCount(0);
  await expect(page.getByLabel('SRTP track ID 1.1',{exact:true})).toHaveCount(0);
  await page.getByLabel('SRTP key file 1',{exact:true}).fill('/tmp/mp2t-output.key');
  await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
  saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();
  expect(saved.inputs[0].flussonix_rtp.expected_ssrcs).toBeUndefined();
  expect(saved.flussonix_rtp_outputs[0].flussonix_rtp.track_keys).toBeUndefined();
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();
  await page.getByLabel('Input URL',{exact:true}).fill('rtp://127.0.0.1:50540');
  await page.getByLabel('RTP destination URL 1',{exact:true}).fill('rtp://127.0.0.1:50560');
  await expect(page.getByLabel('SRTP input protection',{exact:true})).toHaveCount(0);
  await expect(page.getByLabel('SRTP destination protection 1',{exact:true})).toHaveCount(0);
  await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
  saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();
  for(const row of [saved.inputs[0],saved.flussonix_rtp_outputs[0]])for(const field of ['key_file','track_key_files','expected_ssrcs','track_keys','allow_legacy_reused_key'])expect(row.flussonix_rtp?.[field]).toBeUndefined();
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers})}
});
test('SRTP input with explicit false legacy override remains editable',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')},name='ui-srtp-false-'+Date.now();
 const input={url:'srtp://127.0.0.1:50740',flussonix_rtp:{profile:'elementary',sdp_file:'/tmp/owned-false.sdp',key_file:'/tmp/owned-false.key',expected_ssrcs:[101],allow_legacy_reused_key:false}};
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{disabled:true,static:false,inputs:[input]}})).ok()).toBeTruthy();
 try{
  await page.getByRole('button',{name,exact:true}).click();
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();
  await expect(page.getByLabel('Allow reused SRTP receiver key',{exact:true})).not.toBeChecked();
  await page.getByLabel('Title',{exact:true}).fill('Still editable');
  await page.getByRole('button',{name:'Save',exact:true}).click();
  await expect(page.getByRole('dialog')).toHaveCount(0);
  const saved=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();
  expect(saved.config_on_disk.title).toBe('Still editable');
  expect(saved.config_on_disk.inputs[0].flussonix_rtp.allow_legacy_reused_key).toBe(false);
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers})}
});
test('SRTP template bindings inherit and reject invalid SSRCs before save',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-srtp-template-'+Date.now(),name=template+'-stream';
 const input={url:'srtp://127.0.0.1:50640',flussonix_rtp:{profile:'elementary',sdp_file:'/tmp/owned-template.sdp',key_file:'/tmp/owned-shared.key',expected_ssrcs:[101,202],allow_legacy_reused_key:false}};
 const output={url:'srtp://127.0.0.1:50660',disabled:true,flussonix_rtp:{profile:'elementary',track_keys:[{track_id:7,media:'audio',encoding:'MPEG4-GENERIC/48000/2',key_file:'/tmp/owned-output-a.key'}]}};
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{disabled:true,static:false,inputs:[input],flussonix_rtp_outputs:[output]}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{template}})).ok()).toBeTruthy();
 try{
  await page.getByRole('button',{name:'Templates',exact:true}).click();
  await page.getByRole('row').filter({has:page.getByRole('cell',{name:template,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
  await expect(page.getByLabel('Expected SSRC 2',{exact:true})).toHaveValue('202');
  await expect(page.getByLabel('SRTP track ID 1.1',{exact:true})).toHaveValue('7');
  await page.getByLabel('Expected SSRC 2',{exact:true}).fill('0');
  await page.getByRole('button',{name:'Save',exact:true}).click();
  await expect(page.getByRole('dialog')).toBeVisible();
  await expect(page.getByRole('dialog').getByRole('alert')).toContainText('expected SSRCs');
  await page.getByLabel('Expected SSRC 2',{exact:true}).fill('303');
  await page.getByRole('button',{name:'Save',exact:true}).click();
  await expect(page.getByRole('dialog')).toHaveCount(0);
  const stored=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();
  expect(stored.inputs[0].flussonix_rtp.expected_ssrcs).toEqual([101,303]);
  expect(stored.inputs[0].flussonix_rtp.allow_legacy_reused_key).toBe(false);
  const inherited=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();
  expect(inherited.inputs[0].flussonix_rtp.expected_ssrcs).toEqual([101,303]);
  expect(inherited.config_on_disk.inputs).toBeUndefined();
  expect(inherited.config_on_disk.flussonix_rtp_outputs).toBeUndefined();
  await page.getByRole('button',{name:'Streams',exact:true}).click();
  await page.getByRole('button',{name,exact:true}).click();
  await expect(page.getByRole('heading',{name:'Saved overrides'})).toBeVisible();
  await expect(page.getByRole('main')).not.toContainText('/tmp/owned-shared.key');
  await expect(page.getByRole('main')).not.toContainText('/tmp/owned-output-a.key');
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers})}
});
test('secure elementary SDP is key-free and explains receiver-local key setup',async({page,request})=>{
 test.setTimeout(60000);const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')},name='ui-secure-sdp-'+Date.now();
 const key=Buffer.alloc(30,0x31).toString('base64'),dir=fs.mkdtempSync(path.resolve('../.runtime/ui-srtp-'));const keyFile=path.join(dir,'key');fs.writeFileSync(keyFile,key,{mode:0o600});let port=0;let sockets:dgram.Socket[]=[];
 for(let tries=0;tries<32;tries++){port=40000+Math.floor(Math.random()*20000);try{for(let i=0;i<16;i++){const socket=dgram.createSocket('udp4');sockets.push(socket);socket.on('message',()=>{});await new Promise<void>((resolve,reject)=>{socket.once('error',reject);socket.bind(port+i,'127.0.0.1',()=>{socket.removeListener('error',reject);resolve()})})}break}catch{for(const socket of sockets){try{socket.close()}catch{}}sockets=[]}}expect(sockets).toHaveLength(16);
 try{
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{inputs:[{url:'testsrc://'}],flussonix_rtp_outputs:[{url:'srtp://127.0.0.1:'+port,flussonix_rtp:{profile:'elementary',key_file:keyFile}}]}})).ok()).toBeTruthy();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Output',exact:true}).click();const region=page.getByRole('region',{name:'Elementary RTP SDP',exact:true});await expect(region).toContainText('matching key');await expect(region.getByRole('button',{name:'View SDP 1',exact:true})).toBeEnabled({timeout:20000});await region.getByRole('button',{name:'View SDP 1',exact:true}).click();await expect(region.locator('pre')).toContainText('m=video '+port+' RTP/SAVP 96');await expect(region.locator('pre')).not.toContainText(key);await expect(region.locator('pre')).not.toContainText(keyFile);await expect(region.locator('pre')).not.toContainText('crypto:');await expect(region.locator('textarea')).toHaveCount(0);
 const pending=page.waitForEvent('download');await region.getByRole('button',{name:'Download SDP 1',exact:true}).click();const file=await pending;const stream=await file.createReadStream();let text='';for await(const chunk of stream!)text+=chunk.toString();expect(text).toContain('m=audio '+(port+2)+' RTP/SAVP 97');expect(text).not.toContain(key);expect(text).not.toContain(keyFile);expect(text).not.toContain('crypto:');
 await page.addStyleTag({content:':root{font-family:"DejaVu Sans",sans-serif}'});await page.setViewportSize({width:393,height:852});await expect(region).toBeVisible();expect(await page.evaluate(()=>document.documentElement.scrollWidth>window.innerWidth)).toBe(false);
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});for(const socket of sockets)socket.close();fs.rmSync(dir,{recursive:true})}
});
test('receive forms show enabled RTSP and RTSPS publication URLs without secrets or JSON',async({page})=>{
 test.setTimeout(60000);
 let enabled=true,udp=false;
 await page.route('**/flussonix/api/v1/node',async route=>{const response=await route.fetch();const json=await response.json();json.rtsp_publication={enabled,udp_enabled:udp,rtsp:enabled?'0.0.0.0:19001':null,rtsps:enabled?'[::]:19002':null,transport:'interleaved TCP',codecs:['H264','HEVC','AAC-LC','MP2','MP3']};await route.fulfill({response,json});});
 const open=async()=>{await page.reload();await page.getByLabel('Username').fill(process.env.FLUSSONIX_ADMIN_USER||'admin');await page.getByLabel('Password',{exact:true}).fill(process.env.FLUSSONIX_ADMIN_PASSWORD!);await page.getByRole('button',{name:'Sign in',exact:true}).click();await expect(page.getByRole('heading',{name:'Streams',exact:true})).toBeVisible();await page.getByRole('button',{name:'Add stream',exact:true}).click();await page.getByLabel('Stream name',{exact:true}).fill('folder/channel');await page.getByLabel('Input mode',{exact:true}).selectOption('publish');};
 await open();const host=new URL(process.env.FLUSSONIX_TEST_URL||'http://127.0.0.1:18210').hostname;
 await expect(page.getByLabel('RTSP publication URL',{exact:true})).toHaveValue(`rtsp://${host}:19001/folder/channel`);await expect(page.getByLabel('RTSPS publication URL',{exact:true})).toHaveValue(`rtsps://${host}:19002/folder/channel`);await expect(page.getByLabel('RTSP publication URL',{exact:true})).toHaveAttribute('readonly','');await page.getByLabel('Publisher password',{exact:true}).fill('owned-never-in-url');await expect(page.getByLabel('RTSP publication URL',{exact:true})).not.toHaveValue(/owned-never-in-url/);await expect(page.locator('textarea')).toHaveCount(0);
 await expect(page.getByText('Use interleaved TCP in your publisher. Configure publisher credentials in your encoder, or add password and token query parameters when required.',{exact:true})).toBeVisible();
 udp=true;await open();await expect(page.getByText('Use interleaved TCP or unicast UDP in your publisher. Configure publisher credentials in your encoder, or add password and token query parameters when required.',{exact:true})).toBeVisible();await expect(page.getByText('Encrypted TCP publication. Configure certificate trust in your publisher. Configure publisher credentials in your encoder, or add password and token query parameters when required.',{exact:true})).toBeVisible();
 enabled=false;await open();await expect(page.getByLabel('RTSP publication URL',{exact:true})).toHaveCount(0);await expect(page.getByLabel('RTSPS publication URL',{exact:true})).toHaveCount(0);await expect(page.getByText('RTSP publication is disabled. Enable an RTSP or RTSPS listener at startup.',{exact:true})).toBeVisible();await page.unrouteAll({behavior:'wait'});
});

test('RTSPS push controls save masked credentials and inherit from templates',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-rtsp-template-'+Date.now(),name=template+'-stream';
 const ca=process.env.FLUSSONIX_TEST_CA_FILE!;expect(ca).toBeTruthy();
 await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();
 await page.getByLabel('Template name',{exact:true}).fill(template);await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');
 await page.getByLabel('Destination settings',{exact:true}).selectOption('override');await page.getByLabel('Destination protocol 1',{exact:true}).selectOption('rtsps');
 const url='rtsps://user%20name:owned%3Aui-secret@localhost:13220/owned?password=owned-ui-secret';
 await page.getByLabel('Destination URL 1',{exact:true}).fill(url);await expect(page.getByLabel('Destination URL 1',{exact:true})).toHaveAttribute('type','password');
 await page.getByLabel('Destination trusted CA file 1',{exact:true}).fill(ca);await page.getByLabel('Destination enabled 1',{exact:true}).uncheck();
 await expect(page.locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('cell',{name:template,exact:true})).toBeVisible();
 const saved=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();
 expect(saved.pushes).toEqual([{url,flussonix_tls_ca:ca,disabled:true}]);
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{template,static:false}})).ok()).toBeTruthy();
 await page.getByRole('button',{name:'Streams',exact:true}).click();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Output',exact:true}).click();
 await expect(page.getByText('1. rtsps://localhost:13220 · Disabled · Verified TLS',{exact:true})).toBeVisible();await expect(page.locator('body')).not.toContainText('owned-ui-secret');
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Destination settings',{exact:true}).selectOption('override');await expect(page.getByLabel('Destination URL 1',{exact:true})).toHaveValue(url);
 const destination=page.getByLabel('Destination URL 1',{exact:true});
 await destination.fill(url.replace('rtsps:','rtps:'));
 await expect(destination).toHaveAttribute('type','password');
 await expect(page.getByLabel('Destination protocol 1',{exact:true})).toHaveValue('rtsps');
 await expect(page.locator('body')).not.toContainText('owned-ui-secret');
 await destination.fill(url);
 await page.getByLabel('Destination protocol 1',{exact:true}).selectOption('rtsp');await expect(page.getByLabel('Destination trusted CA file 1',{exact:true})).toHaveCount(0);
 await page.getByRole('button',{name:'Save',exact:true}).click();
 const stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.pushes).toEqual([{url:url.replace('rtsps:','rtsp:'),disabled:true}]);
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Destination protocol 1',{exact:true}).selectOption('srt');await expect(page.getByLabel('Destination URL 1',{exact:true})).toHaveValue('srt://localhost:13220/');await page.getByRole('button',{name:'Save',exact:true}).click();const switched=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(switched.pushes).toEqual([{url:'srt://localhost:13220/',disabled:true}]);
 await request.delete('/streamer/api/v3/streams/'+name,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers});
});

test('RTSP destination switching removes foreign settings and validates friendly fields on mobile',async({page})=>{
 await page.setViewportSize({width:390,height:844});
 await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();
 await page.getByLabel('Template name',{exact:true}).fill('ui-rtsp-validation-'+Date.now());await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');
 await page.getByLabel('Destination settings',{exact:true}).selectOption('override');await page.getByLabel('Destination URL 1',{exact:true}).fill('srt://localhost:19990');
 await page.getByLabel('Passphrase 1',{exact:true}).fill('owned-srt-secret');await page.getByLabel('Destination protocol 1',{exact:true}).selectOption('rtsps');
 await expect(page.getByLabel('Passphrase 1',{exact:true})).toHaveCount(0);await expect(page.getByLabel('Stream ID 1',{exact:true})).toHaveCount(0);
 await page.getByLabel('Destination URL 1',{exact:true}).fill('rtsps://localhost/owned');await page.getByLabel('Destination trusted CA file 1',{exact:true}).fill('relative.pem');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog').getByRole('alert')).toContainText('absolute');
 await page.getByLabel('Destination trusted CA file 1',{exact:true}).fill('');await page.getByLabel('Destination URL 1',{exact:true}).fill('rtsp://user%3Aname:password@localhost/owned');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog').getByRole('alert')).toContainText('Destination URL');
 await expect(page.locator('textarea')).toHaveCount(0);expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth)).toBeTruthy();
 await page.getByRole('button',{name:'Cancel',exact:true}).click();
});


test('RTSP UDP URL alias inherits and switches transport without losing the address',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-udp-alias-template',name='ui-udp-alias-stream';
 const url='rtsp-udp://user:owned-alias-secret@127.0.0.1:19990/camera?token=owned%3Atoken';
 try{
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{$reset:true,static:false,inputs:[{url}]}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,template,static:false}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Input',exact:true}).click();
 await expect(page.getByText('1. rtsp-udp://hidden:hidden@127.0.0.1:19990/camera?token=hidden · UDP',{exact:true})).toBeVisible();
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Input settings',{exact:true}).selectOption('override');
 const input=page.getByLabel('Input URL',{exact:true}),transport=page.getByLabel('RTSP transport',{exact:true});
 await input.fill(url);await expect(transport).toHaveValue('udp');await transport.selectOption('tcp');await expect(input).toHaveValue(url.replace('rtsp-udp:','rtsp:'));
 await page.getByRole('button',{name:'Save',exact:true}).click();
 let state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0]).toEqual({url:url.replace('rtsp-udp:','rtsp:')});
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await transport.selectOption('udp');await input.fill(url);await expect(transport).toHaveValue('udp');await page.getByRole('button',{name:'Save',exact:true}).click();
 state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0]).toEqual({url,rtp:'udp'});
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await input.fill('rtsps://localhost:19990/camera');await expect(transport).toHaveCount(0);const ca=page.getByLabel('Trusted CA file',{exact:true});await ca.fill(process.env.FLUSSONIX_TEST_CA_FILE!);await input.fill(url);await expect(ca).toHaveCount(0);await expect(transport).toHaveValue('udp');await page.getByRole('button',{name:'Save',exact:true}).click();
 state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0]).toEqual({url});await expect(page.locator('textarea')).toHaveCount(0);
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers});}
});

test('RTSP2 camera audio defaults inherit and transport preserves the saved alias',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-rtsp2-template',name='ui-rtsp2-stream',url='rtsp2://user:owned-camera-secret@127.0.0.1:19990/camera?token=owned%3Atoken';
 try{
 expect((await request.put('/streamer/api/v3/templates/'+template,{headers,data:{$reset:true,static:false,inputs:[{url}]}})).ok()).toBeTruthy();
 expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,template,static:false}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name,exact:true})).toBeVisible();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Input',exact:true}).click();
 await expect(page.getByText('1. rtsp2://hidden:hidden@127.0.0.1:19990/camera?token=hidden · TCP',{exact:true})).toBeVisible();
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();
 const audio=page.getByLabel('Audio encoding',{exact:true}),rate=page.getByLabel('Audio bitrate (kb/s)',{exact:true}),transport=page.getByLabel('RTSP transport',{exact:true}),input=page.getByLabel('Input URL',{exact:true});
 await expect(audio).toHaveValue('inherit');await expect(rate).toHaveValue('96');await expect(page.getByLabel('Transcoding',{exact:true})).toHaveValue('inherit');await expect(page.getByLabel('Video bitrate (kb/s)',{exact:true})).toHaveCount(0);
 await expect(page.getByText(/RTSP2 camera inputs default to AAC/)).toBeVisible();
 await page.getByRole('button',{name:'Save',exact:true}).click();
 let state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.transcoder).toBeUndefined();expect(state.config_on_disk.inputs).toBeUndefined();
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Input settings',{exact:true}).selectOption('override');await input.fill(url);await expect(transport).toHaveValue('tcp');await transport.selectOption('udp');
 await audio.selectOption('mp3');await expect(rate).toHaveValue('128');await page.getByRole('button',{name:'Save',exact:true}).click();
 state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0]).toEqual({url,rtp:'udp'});expect(state.config_on_disk.transcoder).toEqual({acodec:'mp3',ab:128});
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await transport.selectOption('tcp');await expect(input).toHaveValue(url);await audio.selectOption('copy');await expect(rate).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();
 state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0]).toEqual({url});expect(state.config_on_disk.transcoder).toEqual({acodec:'copy'});
 await page.getByRole('button',{name:'Edit stream',exact:true}).click();await audio.selectOption('inherit');await expect(rate).toHaveValue('96');await transport.selectOption('udp');await input.fill('rtsps://localhost:19990/camera');await expect(transport).toHaveCount(0);const ca=page.getByLabel('Trusted CA file',{exact:true});await ca.fill(process.env.FLUSSONIX_TEST_CA_FILE!);await input.fill(url);await expect(ca).toHaveCount(0);await expect(transport).toHaveValue('tcp');await page.getByRole('button',{name:'Save',exact:true}).click();
 state=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(state.config_on_disk.inputs[0]).toEqual({url});expect(state.config_on_disk.transcoder).toBeUndefined();await expect(page.locator('textarea')).toHaveCount(0);
 }finally{await request.delete('/streamer/api/v3/streams/'+name,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers});}
});


test('RTSP push UDP controls roundtrip templates and clear on secure transport switch',async({page,request})=>{
 test.setTimeout(60000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};const name='ui-rtsp-udp-push-'+Date.now();
 const pushes=[{url:'rtsp://user:owned-secret@127.0.0.1:19990/owned',rtsp_transport:'udp',disabled:true}];
 expect((await request.put('/streamer/api/v3/templates/'+name,{headers,data:{disabled:true,inputs:[{url:'testsrc://'}],pushes}})).ok()).toBeTruthy();
 try{
  await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
  await expect(page.getByLabel('Destination RTSP transport 1',{exact:true})).toHaveValue('udp');
  await expect(page.locator('textarea')).toHaveCount(0);
  await page.getByLabel('Destination RTSP transport 1',{exact:true}).selectOption('tcp');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
  let data=await(await request.get('/streamer/api/v3/templates/'+name,{headers})).json();expect(data.pushes[0].rtsp_transport).toBeUndefined();
  await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();await page.getByLabel('Destination RTSP transport 1',{exact:true}).selectOption('udp');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
  data=await(await request.get('/streamer/api/v3/templates/'+name,{headers})).json();expect(data.pushes[0].rtsp_transport).toBe('udp');
  await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();await page.getByLabel('Destination protocol 1',{exact:true}).selectOption('rtsps');await expect(page.getByLabel('Destination RTSP transport 1',{exact:true})).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
  data=await(await request.get('/streamer/api/v3/templates/'+name,{headers})).json();expect(data.pushes[0].rtsp_transport).toBeUndefined();expect(data.pushes[0].url).toContain('rtsps://user:owned-secret@');
 }finally{await request.delete('/streamer/api/v3/templates/'+name,{headers});}
});

test('cluster peer RTSP delivery fields validate save edit and clear',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-rtsp-peer';
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'CDN peers',exact:true}).click();await page.getByRole('button',{name:'Add peer',exact:true}).click();
 await page.getByLabel('Node name',{exact:true}).fill(name);await page.getByLabel('Management URL',{exact:true}).fill('http://127.0.0.1:19998');
 await page.getByLabel('Public RTSP URL',{exact:true}).fill('https://cdn.example:8554');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog').getByRole('alert')).toContainText('Public RTSP URL');
 await page.getByLabel('Public RTSP URL',{exact:true}).fill('rtsp://cdn.example:8554');await page.getByLabel('Public RTSPS URL',{exact:true}).fill('rtsps://cdn.example:8322');
 await page.getByLabel('Cluster key',{exact:true}).fill('owned-ui-rtsp-peer-key');await expect(page.getByLabel('Cluster key',{exact:true})).toHaveAttribute('type','password');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('cell',{name,exact:true})).toBeVisible();
 let peer=await(await request.get('/streamer/api/v3/cluster/peers/'+name,{headers})).json();expect(peer.flussonix_rtsp_url).toBe('rtsp://cdn.example:8554');expect(peer.flussonix_rtsps_url).toBe('rtsps://cdn.example:8322');
 await page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
 await expect(page.getByLabel('Public RTSP URL',{exact:true})).toHaveValue('rtsp://cdn.example:8554');await expect(page.getByLabel('Public RTSPS URL',{exact:true})).toHaveValue('rtsps://cdn.example:8322');
 await page.getByLabel('Public RTSP URL',{exact:true}).fill('');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toHaveCount(0);
 peer=await(await request.get('/streamer/api/v3/cluster/peers/'+name,{headers})).json();expect(peer.flussonix_rtsp_url).toBeUndefined();expect(peer.flussonix_rtsps_url).toBe('rtsps://cdn.example:8322');
 await expect(page.locator('textarea')).toHaveCount(0);
});

test('HTTP and HTTPS push controls save masked credentials and inherit through templates',async({page,request})=>{
 test.setTimeout(60000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const template='ui-http-push-'+Date.now(),name=template+'-stream',ca=process.env.FLUSSONIX_TEST_CA_FILE!;expect(ca).toBeTruthy();
 try {
  await page.getByRole('button',{name:'Templates',exact:true}).click();await page.getByRole('button',{name:'Add template',exact:true}).click();await page.getByLabel('Template name',{exact:true}).fill(template);await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');await page.getByLabel('Activation',{exact:true}).selectOption('ondemand');
  await page.getByLabel('Destination settings',{exact:true}).selectOption('override');await page.getByLabel('Destination protocol 1',{exact:true}).selectOption('https');
  const url='tshttps://user:owned%3Aui-secret@localhost:18443/owned/mpegts?token=owned-ui-secret';await page.getByLabel('Destination URL 1',{exact:true}).fill(url);await expect(page.getByLabel('Destination URL 1',{exact:true})).toHaveAttribute('type','password');
  await page.getByLabel('Destination trusted CA file 1',{exact:true}).fill(ca);await page.getByLabel('Destination enabled 1',{exact:true}).uncheck();await expect(page.locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('cell',{name:template,exact:true})).toBeVisible();
  const saved=await(await request.get('/streamer/api/v3/templates/'+template,{headers})).json();expect(saved.pushes).toEqual([{url,flussonix_tls_ca:ca,disabled:true}]);
  expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{template,static:false}})).ok()).toBeTruthy();await page.getByRole('button',{name:'Streams',exact:true}).click();await page.getByRole('button',{name,exact:true}).click();await page.getByRole('button',{name:'Output',exact:true}).click();await expect(page.getByText('1. https://localhost:18443 · Disabled · Verified TLS',{exact:true})).toBeVisible();await expect(page.locator('body')).not.toContainText('owned-ui-secret');
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Destination settings',{exact:true}).selectOption('override');await expect(page.getByLabel('Destination protocol 1',{exact:true})).toHaveValue('https');await expect(page.getByLabel('Destination URL 1',{exact:true})).toHaveValue(url);
  await page.getByLabel('Destination protocol 1',{exact:true}).selectOption('http');await expect(page.getByLabel('Destination trusted CA file 1',{exact:true})).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();const stream=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(stream.pushes).toEqual([{url:url.replace('tshttps:','http:'),disabled:true}]);
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();await page.getByLabel('Destination protocol 1',{exact:true}).selectOption('srt');await expect(page.getByLabel('Destination URL 1',{exact:true})).toHaveValue('srt://localhost:18443/');await expect(page.getByLabel('Stream ID 1',{exact:true})).toBeVisible();await page.getByRole('button',{name:'Save',exact:true}).click();const cleared=await(await request.get('/streamer/api/v3/streams/'+name,{headers})).json();expect(cleared.pushes).toEqual([{url:'srt://localhost:18443/',disabled:true}]);
 } finally {await request.delete('/streamer/api/v3/streams/'+name,{headers});await request.delete('/streamer/api/v3/templates/'+template,{headers});}
});
test('HTTP push fields validate URLs and timeouts without exposing secrets on mobile',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const rows=Array.from({length:12},(_,i)=>'ui-http-mobile-row-'+i);
 try {
 for(const name of rows)expect((await request.put('/streamer/api/v3/streams/'+name,{headers,data:{$reset:true,disabled:true,static:false,inputs:[{url:'testsrc://'}]}})).ok()).toBeTruthy();
 await expect(page.getByRole('button',{name:rows[0],exact:true})).toBeVisible();
 await page.setViewportSize({width:390,height:844});await page.getByRole('button',{name:'Add stream',exact:true}).click();await page.getByLabel('Stream name',{exact:true}).fill('ui-http-validation-'+Date.now());await page.getByLabel('Input URL',{exact:true}).fill('testsrc://');await page.getByLabel('Destination settings',{exact:true}).selectOption('override');await page.getByLabel('Destination protocol 1',{exact:true}).selectOption('http');
 const input=page.getByLabel('Destination URL 1',{exact:true});await input.fill('http://u%3Ax:owned-secret@localhost/owned');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toContainText('Basic authentication');await expect(page.locator('body')).not.toContainText('owned-secret');
 await input.fill('http://localhost/owned?token=owned-secret');await page.getByLabel('Retry interval (seconds) 1',{exact:true}).fill('301');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog')).toContainText('retry interval');await expect(page.getByLabel('Destination trusted CA file 1',{exact:true})).toHaveCount(0);await expect(page.locator('textarea')).toHaveCount(0);
 for(const font of ['system-ui','"DejaVu Sans",sans-serif','Arial,sans-serif']) {
  await page.addStyleTag({content:':root{font-family:'+font+'}'});
  const layout=await page.evaluate(()=>({viewport:window.innerWidth,width:document.documentElement.scrollWidth,overflow:[...document.querySelectorAll('body *')].map(e=>({element:e.tagName,classes:e.className,right:e.getBoundingClientRect().right,width:e.getBoundingClientRect().width})).filter(e=>e.right>window.innerWidth).slice(0,20)}));
  expect(layout.width,JSON.stringify({font,...layout})).toBeLessThanOrEqual(layout.viewport);
  expect(await page.locator('.filterbar').evaluate(e=>[...e.children].every(child=>{const r=child.getBoundingClientRect();return r.left>=0&&r.right<=window.innerWidth;}))).toBeTruthy();
 }
 await page.getByRole('button',{name:'Cancel',exact:true}).click();
 }finally{for(const name of rows)await request.delete('/streamer/api/v3/streams/'+name,{headers});}
});

test('GPU dependency readiness is visible in Config and selected Processing profile',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const caps=await(await request.get('/flussonix/api/v1/capabilities',{headers})).json();
 await page.getByRole('button',{name:'Config',exact:true}).click();
 const configGPU=page.getByRole('region',{name:'GPU transcoding readiness',exact:true});
 await expect(configGPU).toBeVisible();
 for(const p of [...caps.transcoding.gpu_profiles,...caps.transcoding.vaapi_profiles]){
  const row=configGPU.getByTestId('gpu-'+p.encoder);
  await expect(row).toContainText(p.status==='available'?'Ready for GPU encoding':'GPU encoding unavailable');
 }
 await expect(configGPU).toContainText('Restart FlussoniX after installing drivers or changing device permissions');
 await expect(configGPU.locator('input,textarea')).toHaveCount(0);
 await page.getByRole('button',{name:'Media',exact:false}).click();
 await page.getByRole('button',{name:'Add stream',exact:true}).click();
 await page.getByLabel('Transcoding',{exact:true}).selectOption('h264_vaapi');
 const processing=page.getByRole('dialog').getByRole('region',{name:'GPU transcoding readiness',exact:true});
 await expect(processing).toBeVisible();
 await expect(processing.getByTestId('gpu-h264_vaapi')).toBeVisible();
 await expect(processing.getByTestId('gpu-hevc_vaapi')).toHaveCount(0);
 await expect(processing).toContainText('Custom VAAPI devices and settings are checked at stream startup');
 await page.getByLabel('Transcoding',{exact:true}).selectOption('libx264');
 await expect(processing).toHaveCount(0);
 await page.getByRole('button',{name:'Cancel',exact:true}).click();
});

test('source exclusions use editable stream patterns and persist removal without JSON',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-exclusion-source';
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();
 await page.getByRole('button',{name:'Add source',exact:true}).click();
 await page.getByLabel('Node name',{exact:true}).fill(name);await page.getByLabel('Management URL',{exact:true}).fill('http://127.0.0.1:19998');
 await page.getByRole('button',{name:'Add exclusion',exact:true}).click({timeout:8000});
 await page.getByLabel('Excluded stream or prefix 1',{exact:true}).fill('region*');
 await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('dialog',{name:'Add source'}).getByRole('alert')).toContainText('prefix/*');
 expect((await request.get(`/streamer/api/v3/cluster/sources/${name}`,{headers})).status()).toBe(404);
 await page.getByLabel('Excluded stream or prefix 1',{exact:true}).fill('region/*');
 await page.getByRole('button',{name:'Add exclusion',exact:true}).click();await page.getByLabel('Excluded stream or prefix 2',{exact:true}).fill('space name');
 await page.screenshot({path:'../.runtime/screenshots/source-exclusions.png',fullPage:true});
 await expect(page.locator('textarea')).toHaveCount(0);
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('cell',{name,exact:true})).toBeVisible();
 let saved=await(await request.get(`/streamer/api/v3/cluster/sources/${name}`,{headers})).json();expect(saved.except).toEqual(['region/*','space name']);
 const edit=()=>page.getByRole('row').filter({has:page.getByRole('cell',{name,exact:true})}).getByRole('button',{name:'Edit',exact:true}).click();
 await edit();await expect(page.getByLabel('Excluded stream or prefix 1',{exact:true})).toHaveValue('region/*');
 await page.getByRole('button',{name:'Remove exclusion 1',exact:true}).click();
 await expect(page.getByLabel('Excluded stream or prefix 1',{exact:true})).toHaveValue('space name');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('cell',{name,exact:true})).toBeVisible();
 saved=await(await request.get(`/streamer/api/v3/cluster/sources/${name}`,{headers})).json();expect(saved.except).toEqual(['space name']);
 await edit();await page.getByRole('button',{name:'Remove exclusion 1',exact:true}).click();await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('cell',{name,exact:true})).toBeVisible();saved=await(await request.get(`/streamer/api/v3/cluster/sources/${name}`,{headers})).json();expect(saved.except).toEqual([]);
 expect((await request.delete(`/streamer/api/v3/cluster/sources/${name}`,{headers})).ok()).toBeTruthy();
});

test('source URL identity supports friendly create edit staging and delete',async({page,request})=>{
 test.setTimeout(60000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const key='m4ss://ui-url-source.invalid:8443';const uri='/streamer/api/v3/cluster/sources/'+encodeURIComponent(key);
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();await page.getByRole('button',{name:'Add source',exact:true}).click();
 await page.getByLabel('Source identity',{exact:true}).selectOption('url',{timeout:8000});
 await page.getByLabel('Source address',{exact:true}).fill('m4s://user:password@ui-url-source.invalid');
 await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog',{name:'Add source'}).getByRole('alert')).toContainText('without credentials');
 await page.getByLabel('Source address',{exact:true}).fill(key);
 await expect(page.getByLabel('Management trusted CA file',{exact:true})).toBeVisible();
 await expect(page.locator('textarea')).toHaveCount(0);
 await page.screenshot({path:'../.runtime/screenshots/source-url-identity.png',fullPage:true});
 await page.getByRole('button',{name:'Save',exact:true}).click();
 const row=()=>page.getByRole('row').filter({has:page.getByRole('cell',{name:key,exact:true})});
 await expect(row()).toBeVisible();let saved=await(await request.get(uri,{headers})).json();expect(saved.url).toBe(key);expect(saved.hostname).toBeUndefined();expect(saved.api_url).toBe('https://ui-url-source.invalid:8443/');expect(saved.flussonix_transport).toBe('m4s');
 await row().getByRole('button',{name:'Edit',exact:true}).click();await expect(page.getByLabel('Source address',{exact:true})).toHaveAttribute('readonly','');await expect(page.getByLabel('Source identity',{exact:true})).toBeDisabled();
 await page.getByRole('button',{name:'Add exclusion',exact:true}).click();await page.getByLabel('Excluded stream or prefix 1',{exact:true}).fill('blocked/*');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(row()).toBeVisible();
 saved=await(await request.get(uri,{headers})).json();expect(saved.except).toEqual(['blocked/*']);
 await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).first().click();await row().getByRole('button',{name:'Edit',exact:true}).click();await page.getByLabel('Excluded stream or prefix 1',{exact:true}).fill('changed/*');await page.getByRole('button',{name:'Stage changes',exact:true}).click();
 expect((await(await request.get(uri,{headers})).json()).except).toEqual(['blocked/*']);await page.getByRole('button',{name:'Validate',exact:true}).click();await expect(page.locator('.notice[role=status]')).toContainText('Saved state has not changed');await page.getByRole('button',{name:'Save & apply',exact:true}).click();await expect(page.locator('.notice[role=status]')).toContainText('saved and applied');
 expect((await(await request.get(uri,{headers})).json()).except).toEqual(['changed/*']);
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();
 page.once('dialog',d=>d.accept());await row().getByRole('button',{name:'Delete',exact:true}).click();await expect(row()).toHaveCount(0);expect((await request.get(uri,{headers})).status()).toBe(404);
});

// Break caught: source editors cannot configure namespace selection or remove it.
test('source prefix supports friendly direct and staged namespace editing',async({page,request})=>{
 test.setTimeout(60000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const key='m4s://ui-prefix-source.invalid:8080';const uri='/streamer/api/v3/cluster/sources/'+encodeURIComponent(key);
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();await page.getByRole('button',{name:'Add source',exact:true}).click();
 await page.getByLabel('Source identity',{exact:true}).selectOption('url');await page.getByLabel('Source address',{exact:true}).fill(key);
 await page.getByLabel('Stream prefix',{exact:true}).fill('region/*',{timeout:8000});await page.getByRole('button',{name:'Save',exact:true}).click();
 await expect(page.getByRole('dialog',{name:'Add source'}).getByRole('alert')).toContainText('prefix');expect((await request.get(uri,{headers})).status()).toBe(404);
 await page.getByLabel('Stream prefix',{exact:true}).fill('region/eu');await page.getByRole('button',{name:'Add exclusion',exact:true}).click();await page.getByLabel('Excluded stream or prefix 1',{exact:true}).fill('news');
 await expect(page.locator('textarea')).toHaveCount(0);await page.screenshot({path:'../.runtime/screenshots/source-prefix.png',fullPage:true});await page.getByRole('button',{name:'Save',exact:true}).click();
 const row=()=>page.getByRole('row').filter({has:page.getByRole('cell',{name:key,exact:true})});await expect(row()).toBeVisible();let saved=await(await request.get(uri,{headers})).json();expect(saved.prefix).toBe('region/eu');expect(saved.except).toEqual(['news']);
 await row().getByRole('button',{name:'Edit',exact:true}).click();await expect(page.getByLabel('Stream prefix',{exact:true})).toHaveValue('region/eu');await page.getByRole('button',{name:'Cancel',exact:true}).click();
 await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).first().click();await row().getByRole('button',{name:'Edit',exact:true}).click();await page.getByLabel('Stream prefix',{exact:true}).fill('other');await page.getByRole('button',{name:'Stage changes',exact:true}).click();
 expect((await(await request.get(uri,{headers})).json()).prefix).toBe('region/eu');await page.getByRole('button',{name:'Validate',exact:true}).click();await expect(page.locator('.notice[role=status]')).toContainText('Saved state has not changed');await page.getByRole('button',{name:'Save & apply',exact:true}).click();await expect(page.locator('.notice[role=status]')).toContainText('saved and applied');expect((await(await request.get(uri,{headers})).json()).prefix).toBe('other');
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();await row().getByRole('button',{name:'Edit',exact:true}).click();await page.getByLabel('Stream prefix',{exact:true}).fill('');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(row()).toBeVisible();saved=await(await request.get(uri,{headers})).json();expect(saved.prefix).toBeUndefined();expect(saved.except).toEqual(['news']);expect((await request.delete(uri,{headers})).ok()).toBeTruthy();
});

// Break caught: operators must use raw JSON for only, or staged changes save early.
test('source only supports friendly direct and staged activation editing',async({page,request})=>{
 test.setTimeout(60000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const key='ui-only-source.invalid';const uri='/streamer/api/v3/cluster/sources/'+key;
 const companion='ui-other-unavailable-source.invalid';const companionUri='/streamer/api/v3/cluster/sources/'+companion;
 const sourceStatus=(name:string)=>page.locator('p').filter({has:page.getByText(name,{exact:true})});
 try {
  expect((await request.put(companionUri,{headers,data:{hostname:companion,api_url:'http://127.0.0.1:9',only:['news']}})).ok()).toBeTruthy();
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();await page.getByRole('button',{name:'Add source',exact:true}).click();
 await page.getByLabel('Node name',{exact:true}).fill(key);await page.getByLabel('Management URL',{exact:true}).fill('http://127.0.0.1:9');await page.getByLabel('Stream prefix',{exact:true}).fill('region/eu');
 await page.getByLabel('Stream activation',{exact:true}).selectOption('selected');await page.getByLabel('Active stream or prefix 1',{exact:true}).fill('bad*');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(page.getByRole('dialog',{name:'Add source'}).getByRole('alert')).toContainText('exact stream names');expect((await request.get(uri,{headers})).status()).toBe(404);
 await page.getByLabel('Active stream or prefix 1',{exact:true}).fill('news');await page.getByRole('button',{name:'Add active stream',exact:true}).click();await page.getByLabel('Active stream or prefix 2',{exact:true}).fill('sports/*');await expect(page.locator('textarea')).toHaveCount(0);await page.screenshot({path:'../.runtime/screenshots/source-only.png',fullPage:true});await page.getByRole('button',{name:'Save',exact:true}).click();
 const row=()=>page.getByRole('row').filter({has:page.getByRole('cell',{name:key,exact:true})});await expect(row()).toBeVisible();await expect(page.getByRole('heading',{name:'Source activation',exact:true})).toBeVisible();await expect(sourceStatus(companion)).toContainText('Cannot read source inventory.');await expect(sourceStatus(key)).toContainText('Cannot read source inventory.');expect((await(await request.get(uri,{headers})).json()).only).toEqual(['news','sports/*']);
 await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).first().click();await row().getByRole('button',{name:'Edit',exact:true}).click();await page.getByLabel('Active stream or prefix 1',{exact:true}).fill('changed');await page.getByRole('button',{name:'Stage changes',exact:true}).click();expect((await(await request.get(uri,{headers})).json()).only).toEqual(['news','sports/*']);await page.getByRole('button',{name:'Validate',exact:true}).click();await expect(page.locator('.notice[role=status]')).toContainText('Saved state has not changed');await page.getByRole('button',{name:'Save & apply',exact:true}).click();await expect(page.locator('.notice[role=status]')).toContainText('saved and applied');expect((await(await request.get(uri,{headers})).json()).only).toEqual(['changed','sports/*']);
 await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();await row().getByRole('button',{name:'Edit',exact:true}).click();await page.getByRole('button',{name:'Remove active stream 1',exact:true}).click();await page.getByRole('button',{name:'Remove active stream 1',exact:true}).click();await page.getByRole('button',{name:'Save',exact:true}).click();await expect(row()).toBeVisible();expect((await(await request.get(uri,{headers})).json()).only).toEqual([]);expect((await request.delete(uri,{headers})).ok()).toBeTruthy();
 } finally {await request.delete(uri,{headers});await request.delete(companionUri,{headers});}
});

test('source activation modes preserve all static selected and on demand in direct and staged editing',async({page,request})=>{
 test.setTimeout(60000);
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const key='ui-default-source.invalid';const uri='/streamer/api/v3/cluster/sources/'+key;
 const saved=async()=>await(await request.get(uri,{headers})).json();
 const row=()=>page.getByRole('row').filter({has:page.getByRole('cell',{name:key,exact:true})});
 try {
  await page.getByRole('button',{name:'Cluster',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).click();await page.getByRole('button',{name:'Add source',exact:true}).click();
  await page.getByLabel('Node name',{exact:true}).fill(key);await page.getByLabel('Management URL',{exact:true}).fill('http://127.0.0.1:9');
  await expect(page.getByLabel('Stream activation',{exact:true})).toHaveValue('all',{timeout:8000});await expect(page.locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(row()).toBeVisible();expect((await saved()).only).toBeUndefined();
  await row().getByRole('button',{name:'Edit',exact:true}).click();await page.getByLabel('Stream activation',{exact:true}).selectOption('ondemand');await expect(page.getByRole('button',{name:'Add active stream',exact:true})).toHaveCount(0);await page.getByRole('button',{name:'Save',exact:true}).click();await expect(row()).toBeVisible();expect((await saved()).only).toEqual([]);
  await row().getByRole('button',{name:'Edit',exact:true}).click();await page.getByLabel('Stream activation',{exact:true}).selectOption('all');await page.getByRole('button',{name:'Save',exact:true}).click();await expect(row()).toBeVisible();expect((await saved()).only).toBeUndefined();
  await page.getByRole('button',{name:'Config',exact:true}).click();await page.getByRole('button',{name:'Source servers',exact:true}).first().click();await row().getByRole('button',{name:'Edit',exact:true}).click();await page.getByLabel('Stream activation',{exact:true}).selectOption('selected');await page.getByLabel('Active stream or prefix 1',{exact:true}).fill('news');await page.getByRole('button',{name:'Stage changes',exact:true}).click();expect((await saved()).only).toBeUndefined();await page.getByRole('button',{name:'Validate',exact:true}).click();await expect(page.locator('.notice[role=status]')).toContainText('Saved state has not changed');await page.getByRole('button',{name:'Save & apply',exact:true}).click();await expect(page.locator('.notice[role=status]')).toContainText('saved and applied');expect((await saved()).only).toEqual(['news']);
  for(const mode of ['ondemand','all']){
   await row().getByRole('button',{name:'Edit',exact:true}).click();await page.getByLabel('Stream activation',{exact:true}).selectOption(mode);await expect(page.locator('textarea')).toHaveCount(0);await page.getByRole('button',{name:'Stage changes',exact:true}).click();await page.getByRole('button',{name:'Save & apply',exact:true}).click();await expect(page.locator('.notice[role=status]')).toContainText('saved and applied');
   if(mode==='all')expect((await saved()).only).toBeUndefined();else expect((await saved()).only).toEqual([]);
  }
 } finally {await request.delete(uri,{headers});}
});

test('Paired HLS audio is saved on its input and cleared for DASH',async({page,request})=>{
 const headers={Authorization:'Basic '+Buffer.from((process.env.FLUSSONIX_ADMIN_USER||'admin')+':'+process.env.FLUSSONIX_ADMIN_PASSWORD).toString('base64')};
 const name='ui-hls-pair-'+Date.now();
 const endpoint='/streamer/api/v3/streams/'+name;
 const video='https://video.example/live.m3u8',audio='https://audio.example/live.m3u8';
 try{
  expect((await request.put(endpoint,{headers,data:{$reset:true,static:false,inputs:[{url:video}]}})).ok()).toBeTruthy();
  await page.getByRole('button',{name,exact:true}).click();
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();
  const field=page.getByLabel('Separate HLS audio URL',{exact:true});
  await field.fill(audio);
  await page.getByRole('button',{name:'Save',exact:true}).click();
  await expect(page.getByRole('dialog')).toHaveCount(0);
  expect((await(await request.get(endpoint,{headers})).json()).config_on_disk.inputs).toEqual([{url:video,flussonix_hls_audio_url:audio}]);
  await page.getByRole('button',{name:'Edit stream',exact:true}).click();
  await expect(field).toHaveValue(audio);
  const dash='https://video.example/manifest.mpd';
  await page.getByLabel('Input URL',{exact:true}).fill(dash);
  await expect(field).toHaveCount(0);
  await page.getByRole('button',{name:'Save',exact:true}).click();
  await expect(page.getByRole('dialog')).toHaveCount(0);
  expect((await(await request.get(endpoint,{headers})).json()).config_on_disk.inputs).toEqual([{url:dash}]);
 }finally{await request.delete(endpoint,{headers})}
});
