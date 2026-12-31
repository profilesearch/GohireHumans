const { test, expect } = require('@playwright/test');

// A visitor must reach an editable, unposted draft for each of the three job types, and see the
// file warning before the draft buttons send them away. Nothing may be published or charged.
const path = '/hire/gpu-jobs.html';
const categories = ['testing', 'gpu_work'];

async function isolate(page, signedIn) {
  const evidence = { mutations: [], errors: [] };
  page.on('pageerror', error => evidence.errors.push(error.message));
  await page.addInitScript(signedIn => {
    window.GOHIREHUMANS_API_URL = '/__gpu-page-api';
    if (signedIn) {
      sessionStorage.setItem('ghh_token', 'local-gpu-page-test-only');
      localStorage.setItem('ghh_user', JSON.stringify({ id: 602, name: 'GPU Page Tester', role: 'employer' }));
    }
  }, signedIn);
  await page.route('**/*', route => {
    const request = route.request(), url = new URL(request.url());
    if (!['GET', 'HEAD'].includes(request.method())) { evidence.mutations.push(`${request.method()} ${url.pathname}`); return route.abort(); }
    if (!['127.0.0.1', 'localhost'].includes(url.hostname)) return route.abort();
    if (url.pathname === '/config.js') return route.fulfill({ status: 200, contentType: 'application/javascript', body: '' });
    if (url.pathname.startsWith('/__gpu-page-api/')) {
      return route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(url.pathname.endsWith('/categories') ? { categories } : {}) });
    }
    return route.continue();
  });
  return evidence;
}

for (const viewport of [{ width: 390, height: 844 }, { width: 1280, height: 900 }]) {
  test(`gpu jobs page reads clearly at ${viewport.width}px`, async ({ page }) => {
    const evidence = await isolate(page, false);
    await page.setViewportSize(viewport);
    expect((await page.goto(path)).status()).toBe(200);
    await expect(page.getByRole('heading', { level: 1 })).toHaveText('Get a job done by someone with a strong graphics card');
    await expect(page.locator('.pub-hero')).toContainText('nobody had listed graphics card work here yet');
    await expect(page.locator('#jobs a.card')).toHaveCount(3);
    await expect(page.locator('#jobs')).toContainText('no file upload and no private messages');
    await expect(page.locator('#fee')).toContainText('It only covers our estimated costs');
    await expect(page.locator('.lp-footer')).toContainText('GPU jobs have their own fee, shown on this page.');
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0);
    await page.getByRole('link', { name: 'Choose a job to draft' }).click();
    await expect(page.locator('#jobs h2')).toBeInViewport();
    expect(evidence.errors).toEqual([]);
  });
}

for (const signedIn of [true, false]) {
  test(`gpu job cards open editable drafts (${signedIn ? 'signed in' : 'anonymous'})`, async ({ page }) => {
    const evidence = await isolate(page, signedIn);
    for (const index of [0, 1, 2]) {
      if (index && !signedIn) await page.evaluate(() => { sessionStorage.clear(); localStorage.clear(); });
      await page.goto(path);
      const card = page.locator('#jobs a.card').nth(index);
      const query = new URLSearchParams((await card.getAttribute('href')).split('?')[1]);
      await card.click();
      if (!signedIn) {
        await expect(page.locator('.auth2-title')).toHaveText('Your job draft is saved');
        const redirect = await page.evaluate(() => new URLSearchParams(location.hash.split('?')[1]).get('redirect'));
        await page.evaluate(() => saveSession('local-gpu-page-test-only', { id: 602, name: 'GPU Page Tester', role: 'employer' }));
        await page.goto('/#/' + redirect);
      }
      await expect(page.locator('input[name="title"]')).toHaveValue(query.get('draft_title'));
      await expect(page.locator('textarea[name="description"]')).toHaveValue(query.get('draft_description'));
      await expect(page.locator('select[name="category"]')).toHaveValue('gpu_work');
      await expect(page.locator('input[name="budget_amount"]')).toHaveValue('');
      const fee = page.locator('#job-fee-gpu');
      await expect(fee).toContainText('3.25% + $2.63. It covers payment costs only');
      await page.fill('input[name="budget_amount"]', '100');
      await expect(fee).toContainText("the fee is $5.88 and you pay $105.88. That's $1.88 more than our usual fee.");
      await page.fill('input[name="budget_amount"]', '1000');
      await expect(fee).toContainText("you pay $1035.13. That's $4.87 less than our usual fee.");
      await expect(page.locator('select[name="category"] option:checked')).toHaveText('GPU Work');
      await expect(page.locator('#job-fee-usual')).toBeHidden();
      await page.selectOption('select[name="category"]', 'testing');
      await expect(fee).toBeHidden();
      await expect(page.locator('#job-fee-usual')).toContainText('1% platform fee');
      await expect(page.getByRole('button', { name: 'Post Job', exact: true })).toBeVisible();
    }
    expect(evidence.errors).toEqual([]);
    expect(evidence.mutations).toEqual([]);
  });
}

test('gpu owner block leads to open jobs, listing a service and the payout guide', async ({ page }) => {
  const evidence = await isolate(page, false);
  await page.goto(path);
  const block = page.locator('#list-your-service');
  await expect(block).toContainText('Buyers can order it only after you finish Stripe payout setup');
  await expect(block.getByRole('link', { name: 'Find work' })).toHaveAttribute('href', '/#/jobs');
  await block.getByRole('link', { name: 'List a service' }).click();
  await expect(page.locator('.auth2-title')).toHaveText('Sign in to list a service');
  expect(evidence.errors).toEqual([]);
  expect(evidence.mutations).toEqual([]);
});

// The buyer confirms the dollar amount, and the hire request carries that exact total.
for (const [category, budget, fee, total, sent] of [
  ['gpu_work', 50, '$4.26', '$54.26', 5426], ['gpu_work', 1000, '$35.13', '$1035.13', 103513], ['testing', 50, '$1.50', '$52.00', undefined],
]) {
  test(`hire dialog shows and sends the right total for a $${budget} ${category} job`, async ({ page }) => {
    await isolate(page, true);
    await page.goto('/');
    const calls = await page.evaluate(async ([category, budget]) => {
      const calls = [];
      window.api = async (path, options = {}) => { calls.push({ path, body: options.body }); return path === '/payments/status' ? { employer_ready: true } : {}; };
      api = window.api;
      await handleHire(5, 6, 'fixed', budget, category);
      return calls;
    }, [category, budget]);
    expect(calls.map(call => call.path)).toEqual(['/payments/status']);
    const box = page.locator('#hire-fee-breakdown');
    await expect(box.locator('#hire-processing-fee')).toHaveText(fee);
    await expect(box.locator('#hire-total')).toHaveText(total);
    await expect(box).toContainText(category === 'gpu_work' ? 'Covers payment costs only' : 'GoHireHumans fee (1%)');
    const request = await page.evaluate(async () => {
      let sent;
      api = async (path, options = {}) => { if (options.method === 'POST') sent = { path, body: options.body }; return {}; };
      [...document.querySelectorAll('.modal-actions .btn-primary')].pop().click();
      await new Promise(resolve => setTimeout(resolve, 50));
      return sent;
    });
    expect(request.path).toBe('/jobs/5/hire');
    expect(request.body.expected_total_cents).toBe(sent);
  });
}

// A paid order keeps showing the fee it was charged under.
for (const [policy, shown, hidden] of [['gpu-cost-recovery-v1', 'GPU job fee (3.25% + $2.63)', 'GoHireHumans fee (1%)'], [null, 'GoHireHumans fee (1%)', 'GPU job fee']]) {
  test(`order page names the fee charged (${policy || 'usual'})`, async ({ page }) => {
    await isolate(page, true);
    await page.goto('/');
    await page.evaluate(policy => {
      api = async () => ({ id: 9, type: 'job_hire', status: 'in_progress', employer_id: 602, worker_id: 7, total_amount: 100, milestones: [], fee_policy_version: policy,
        funding_summary: { base_cents: 10000, platform_fee_cents: policy ? 0 : 100, processing_fee_cents: policy ? 588 : 300, charged_total_cents: policy ? 10588 : 10400, funded_amount_available: true, charge_amount_available: true, record_count: 1 } });
      location.hash = '#/orders/9';
    }, policy);
    const summary = page.locator('.detail-sidebar .fee-breakdown');
    await expect(summary).toContainText(shown);
    await expect(summary).not.toContainText(hidden);
    await expect(summary).toContainText(policy ? '$105.88' : '$104.00');
  });
}

// The estimate on a service page is the total the server will quote for that category.
for (const [category, price, total] of [
  ['gpu_work', 100, '$105.88'], ['testing', 100, '$104.00'], ['gpu_work', 300, '$312.38'], ['testing', 300, '$312.00'], ['gpu_work', 400, '$415.63'], ['testing', 400, '$416.00'],
]) {
  test(`service page estimates the right charge for a $${price} ${category} service`, async ({ page }) => {
    const evidence = await isolate(page, false);
    await page.goto('/');
    await page.evaluate(([category, price]) => {
      api = async path => path === '/services/77' ? { id: 77, title: 'Example service', description: 'Finished files', category, pricing_type: 'fixed', price,
        delivery_time_days: 3, status: 'active', accepting_orders: true, worker_id: 7, worker_name: 'Example Worker' } : [];
      location.hash = '#/services/77';
    }, [category, price]);
    await expect(page.locator('.svc-order-card')).toContainText(`Estimated charge: ${total}`);
    expect(evidence.errors).toEqual([]);
    expect(evidence.mutations).toEqual([]);
  });
}

test('terms say when the GPU fee is higher and when it is lower', async ({ page }) => {
  await isolate(page, false);
  await page.goto('/#/terms');
  await expect(page.locator('.legal-page')).toContainText('GPU work has its own fee instead: 3.25% of the listed payout plus $2.63, which covers our estimated payment costs only. '
    + 'On jobs under about $350 this fee is higher than our usual fee; on larger jobs it is lower. The total is shown before you pay.');
});
