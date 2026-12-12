const {test,expect}=require('@playwright/test');

test.beforeEach(async ({page}) => {
  await page.route('**/*', route => {
    const r = route.request();
    if (new URL(r.url()).hostname === '127.0.0.1') return route.continue();
    if (r.resourceType() === 'fetch' && r.method() === 'GET') return route.fulfill({json:{services:[],total:0, categories:[]}});
    return route.abort();
  });
});

test.beforeEach(async ({page}) => {
  await page.addInitScript(() => {
    Reflect.deleteProperty(URLSearchParams.prototype, 'size');
    Reflect.deleteProperty(Element.prototype, 'ariaExpanded');
  });
});

test('Back from sign-in recovers the preview; resume works without params.size', async ({page}) => {
  await page.goto('/');
  const scope = 'Review the signup experience';
  await page.locator('#guided-task-need').fill(scope);
  await page.getByText('Preview my draft',{exact:true}).click();
  await page.getByText('Continue to sign in',{exact:true}).click();
  await expect(page).toHaveURL(/login.*draft_ref/);
  await page.goBack();
  await page.getByRole('button',{name:'Recover draft'}).click({timeout:3000});
  await page.getByText('Continue to sign in',{exact:true}).click({timeout:3000});
  await expect(page.locator('.auth2-title')).toHaveText('Your job draft is saved',{timeout:2000});
  await page.evaluate(()=>{saveSession('local', {id:41,name:'Tester',role:'employer'});navigate(consumeAuthIntent());});
  await expect(page.locator('#job-title')).toHaveValue(scope,{timeout:3000});
});

test('job controls send a filter without reflected ARIA or params.size', async ({page}) => {
  await page.setViewportSize({width:390,height:800});
  const seen=[];
  await page.route('**/jobs?*', r=>{seen.push(new URL(r.request().url()).searchParams.get('search'));return r.fulfill({json:{jobs:[{id:3,title:'Proof',status:'open',budget_type:'fixed',budget_amount:20}],total:1}});});
  await page.goto('/#/jobs?search=proof');
  const button=page.locator('#job-filter-toggle');
  await button.click({timeout:2500});
  await expect(button).toHaveAttribute('aria-expanded','true',{timeout:1500});
  await expect.poll(()=>seen).toContain('proof');
});
