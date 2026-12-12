const { test, expect } = require('@playwright/test');

const buyer = { id: 12, name: 'Buyer', account_type: 'human' };
const service = { id: 51, worker_id: 7, title: 'Proofread <one> guide & glossary', price: 25,
  category: 'writing', pricing_type: 'fixed', provider_type: 'human', status: 'active', accepting_orders: true };

// Serve only local assets. Never send analytics, auth, card or order requests off the fixture.
async function sandbox(page, respond) {
  const calls = [], errors = [];
  await page.addInitScript(() => { window.dataLayer = []; window.gtag = (...args) => window.dataLayer.push(args); });
  page.on('pageerror', e => errors.push(e.message));
  await page.route('**/*', async route => {
    const req = route.request(), url = new URL(req.url());
    if (url.origin !== `http://127.0.0.1:${process.env.PW_PORT || 4173}`) return route.abort();
    if (url.pathname === '/config.js') return route.fulfill({ contentType: 'application/javascript',
      body: "window.GOHIREHUMANS_API_URL=location.origin+'/fixture';" });
    if (!url.pathname.startsWith('/fixture/')) return req.method() === 'GET' ? route.continue() : route.abort();
    const path = url.pathname.slice('/fixture'.length), method = req.method();
    calls.push({ path, method });
    const json = await respond(path, req);
    if (json === 'response_lost') return route.abort('failed');
    if (json) return route.fulfill({ json });
    if (path === '/auth/register' || path === '/auth/login') return route.fulfill({ json: { ...buyer, token: 'synthetic' } });
    if (method !== 'GET') return route.abort();
    return route.fulfill({ json: path === '/profile' ? buyer : { notifications: [], orders: [], reviews: [], jobs: [] } });
  });
  return { calls, errors, writes: () => calls.filter(c => c.method !== 'GET').map(c => c.path) };
}

async function authenticate(page, registering = false) {
  await expect(page.locator('#authForm button[type=submit]')).toHaveText(registering ? 'Create free account' : 'Sign in');
  if (registering) {
    await page.locator('#auth-name').fill('Buyer');
    await page.locator('#agreeTerms').check();
  }
  await page.locator('#auth-email').fill('buyer@example.invalid');
  await page.locator('#auth-password').fill('fixture-only');
  await page.locator('#authForm button[type=submit]').click();
}

for (const paused of [true, false]) {
  test(`selected offer survives both auth modes; recheck ${paused ? 'paused' : 'changed'} listing`, async ({ page }) => {
    const { calls, writes, errors } = await sandbox(page, (path, req) => {
      if (path === '/services/51') return req.headers().authorization
        ? { ...service, title: 'Updated proofreading scope', accepting_orders: !paused, status: paused ? 'paused' : 'active' }
        : service;
    });
    await page.goto('/#/services/51');
    const order = page.getByRole('button', { name: /order this service/i });
    await order.click();
    for (const mode of ['login', 'register']) {
      if (mode === 'register') await page.locator('.auth2-toggle a').click();
      await expect(page).toHaveURL(new RegExp(`#/${mode}\\?redirect=services%2F51$`));
      await expect(page.locator('.auth2-title')).toContainText('review this service');
      await expect(page.locator('.auth2-sub')).toContainText(service.title);
      await expect(page.locator('.auth2-sub')).toContainText('Nothing is ordered');
      await expect(page.getByRole('link', { name: 'GoHireHumans', exact: true })).toHaveAttribute('href', '/');
      await expect(page.locator('.lp-nav-logo .lp-nav-logo-dot')).toBeVisible();
      expect(JSON.stringify(await page.evaluate(() => window.dataLayer))).not.toContain('glossary');
    }
    if (!paused) await page.locator('.auth2-toggle a').click();
    await authenticate(page, paused);
    await expect(page).toHaveURL(/#\/services\/51$/);
    await expect(page.locator('h1').first()).toHaveText('Updated proofreading scope');
    await expect(order).toHaveCount(paused ? 0 : 1);
    expect(writes()).toEqual([paused ? '/auth/register' : '/auth/login']);
    expect(calls.filter(c => /quote|payment/.test(c.path))).toEqual([]);
    expect(errors).toEqual([]);
  });
}

test('worker, draft and generic registration have distinct return copy', async ({ page }) => {
  await sandbox(page, () => null);
  for (const [intent, copy] of [['jobs/12?apply=1', /return to job #12/i], ['post-service', /list a service/i],
    ['post-job?template=website_qa', /your job draft is saved/i], ['', /hire or offer/i]]) {
    await page.goto('/#/register?redirect=' + encodeURIComponent(intent));
    await expect(page.locator('.auth2-card')).toContainText(copy);
    await expect(page.locator('.auth2-sub')).not.toContainText('Request QA');
  }
});

const job = { id: 42, title: 'Proofread the guide', employer_id: buyer.id, status: 'reviewing',
  hiring_enabled: true, budget_amount: 25, budget_type: 'fixed' };
const applicant = { id: 23, status: 'pending', worker_name: 'Sam', worker_payout_ready: true,
  suggested_rank: 1, suggestion_reasons: ['Detailed message'] };

for (const source of ['inbox', 'notification link', 'digest']) {
  test(`${source} returns a signed-out buyer to exactly one shortlist`, async ({ page }) => {
    const link = '/jobs/42/applications'; // new_application and both reminders use this API spelling
    const { errors, calls, writes } = await sandbox(page, path => ({
      '/notifications': [{ id: 19, title: 'New application', link }],
      '/notifications/19/read': { ok: true }, '/jobs/42': job, [link]: [applicant],
    })[path]);
    await page.goto('/#' + (source === 'inbox' ? '/notifications' : source === 'digest' ? '/jobs/42/applicants' : link));
    if (source !== 'inbox') await expect(page.locator('.auth2-sub')).toContainText('shortlist for job #42');
    expect(calls.some(c => c.path === link)).toBe(false);
    await authenticate(page);
    if (source === 'inbox') {
      await page.getByRole('button', { name: /New application/ }).press('Enter');
    }
    await expect(page).toHaveURL(/#\/jobs\/42\/applicants$/);
    await expect(page.locator('.applicant-name')).toHaveText('Sam');
    expect(calls.filter(c => c.path.startsWith('/jobs/')).map(c => c.path).sort()).toEqual(['/jobs/42', link]);
    expect(writes()).toEqual(source === 'inbox' ? ['/auth/login', '/notifications/19/read'] : ['/auth/login']);
    expect(errors).toEqual([]);
  });
}

test('shortlist uses server suggestions and takes a buyer from missing card to explicit confirmation', async ({ page }) => {
  let ready = false;
  const hires = [];
  const { calls, errors, writes } = await sandbox(page, (path, request) => {
    if (path === '/jobs/42') return job;
    if (path === '/jobs/42/applications') return [
      { ...applicant, id: 9, worker_name: 'Lee', suggested_rank: 2 },
      { ...applicant, id: 5, worker_name: 'Jo', worker_payout_ready: false, suggested_rank: null }, applicant,
    ];
    if (path === '/payments/status') return { employer_ready: ready, worker_ready: false };
    if (path === '/jobs/42/hire') { hires.push(request.postDataJSON()); return { id: 11 }; }
  });
  await page.goto('/#/jobs/42/applicants');
  await authenticate(page);
  await expect(page.locator('.applicant-name')).toHaveText(['Sam', 'Lee', 'Jo']);
  await expect(page.locator('.applicant').first()).toContainText('Suggested #1');
  await expect(page.locator('.applicant').first()).toContainText('Detailed message');
  await expect(page.locator('.applicant').last()).not.toContainText('Suggested');
  await expect(page.getByText(/payout setup is not a skills check/i)).toBeVisible();
  const hire = page.locator('.applicant').first().getByRole('button', { name: 'Hire', exact: true });
  await hire.click();
  await page.getByRole('button', { name: 'Set Up Payment', exact: true }).click();
  await expect(page.getByRole('link', { name: 'Back to applicants' })).toHaveAttribute('href', '#/jobs/42/applicants');
  // A card becomes available while the buyer is on Payments. Always re-read before confirmation.
  ready = true;
  await page.getByRole('link', { name: 'Back to applicants' }).click();
  await hire.click();
  await expect(page.locator('#hire-total')).toHaveText('$26.00');
  await expect(page.locator('.modal-intro')).toContainText('Sam');
  await page.getByRole('button', { name: 'Cancel', exact: true }).click();
  expect(writes()).toEqual(['/auth/login']);
  await hire.click();
  await page.getByRole('button', { name: 'Confirm & Fund Payment' }).click();
  await expect(page).toHaveURL(/#\/orders$/);
  expect(hires).toEqual([{ application_id: 23, milestones: [{ description: 'Full project completion', amount: 25 }] }]);
  expect(calls.filter(c => c.path.endsWith('/applications'))).toHaveLength(2);
  expect(writes()).toEqual(['/auth/login', '/jobs/42/hire']);
  expect(errors).toEqual([]);
});

test('no applicants, none ready, and no remaining candidates are distinct', async ({ page }) => {
  let applicants = [];
  const { writes } = await sandbox(page, path => ({ '/jobs/42': job, '/jobs/42/applications': applicants })[path]);
  await page.goto('/#/jobs/42/applicants');
  await authenticate(page);
  await expect(page.getByText(/wait for applications/i)).toBeVisible();
  applicants = [{ ...applicant, worker_payout_ready: false, suggested_rank: null }];
  await page.reload();
  await expect(page.locator('.app-notice')).toContainText('payout setup');
  applicants = [{ ...applicant, status: 'withdrawn', suggested_rank: null }];
  await page.reload();
  await expect(page.locator('.app-notice')).toContainText('No active applicants');
  await expect(page.getByRole('button', { name: 'Hire', exact: true })).toHaveCount(0);
  expect(writes()).toEqual(['/auth/login']);
});

test('buyer order list, dashboard and details distinguish delivery, review and remedy', async ({ page }) => {
  const orders = [
    { status: 'in_progress', step: 'Wait for delivery' },
    { status: 'submitted', step: 'Review the delivery', worker_notes: 'Here is the guide' },
    { status: 'revision_requested', step: 'Wait for revised work' },
    { status: 'disputed', step: 'Check dispute updates' },
    { status: 'in_progress', deadline_at: '2022-02-01 10:30:00', is_overdue: 1, step: 'Check the missed deadline' },
    { status: 'submitted', employer_id: 7, worker_id: buyer.id },
    { status: 'submitted', contract_type: 'hourly' },
  ].map((o, i) => ({ id: i + 1, title: `Contract ${i + 1}`, employer_id: buyer.id, worker_id: 7, ...o }));
  const { writes, errors } = await sandbox(page, path => path === '/orders' ? orders : orders.find(o => path === '/orders/' + o.id));
  await page.goto('/#/dashboard');
  await authenticate(page);
  const steps = orders.map(o => o.step).filter(Boolean);
  for (const route of ['dashboard', 'orders']) {
    await page.goto('/#/' + route);
    await expect(page.locator('.task-card .buyer-next')).toHaveText(steps);
  }
  for (const order of orders) {
    await page.goto('/#/orders/' + order.id);
    await expect(page.locator('h1').first()).toHaveText(order.title);
    if (order.step) await expect(page.locator('.buyer-next')).toContainText(order.step);
    else await expect(page.locator('.buyer-next')).toHaveCount(0);
    if (order.id === 2) {
      await expect(page.locator('.buyer-next')).toContainText('Request Revision');
      await expect(page.locator('.buyer-next')).toContainText('Dispute');
      await expect(page.getByRole('button', { name: 'Approve Payment' })).toBeVisible();
    }
  }
  expect(writes()).toEqual(['/auth/login']);
  expect(errors).toEqual([]);
});

test('local buyer sandbox: card cancel, failure, retry, return and lost checkout response', async ({ page }) => {
  // Only exercise the live-mode *branch* with a synthetic processor. Nothing leaves this page.
  await page.addInitScript(() => {
    window.accountTypes = [];
    window.ghhSetAccountType = type => accountTypes.push(type);
    let confirms = 0;
    window.Stripe = () => ({
      elements: () => ({ create: () => ({
        on(event, fn) { if (event === 'ready') this.ready = fn; }, mount() { this.ready(); }, destroy() {},
      }) }),
      confirmCardSetup: async () => ++confirms === 1 ? { error: { message: 'PRIVATE_ERROR' } }
        : { setupIntent: { status: 'succeeded', payment_method: 'pm_LOCAL_ONLY' } },
    });
  });
  const confirmed = [], commands = [];
  const { errors, calls } = await sandbox(page, (path, req) => {
    if (path === '/services/51') return service;
    if (path === '/payments/status') return { employer_ready: confirmed.length === 1, worker_ready: false };
    if (path === '/payments/setup-employer') return { client_secret: 'LOCAL_ONLY', publishable_key: 'pk_live_LOCAL_ONLY' };
    if (path === '/payments/confirm-setup-employer') { confirmed.push(req.postDataJSON()); return { ok: true }; }
    if (path === '/services/51/quote') return { service_id: 51, pricing_type: 'fixed', currency: 'usd', hours: null,
      base_amount_cents: 2500, processing_fee_cents: 75, platform_fee_cents: 25, total_charge_cents: 2600, quote_token: 'f'.repeat(64) };
    if (path === '/services/51/order') {
      commands.push(req.postDataJSON());
      return commands.length === 1 ? 'response_lost' : { id: 93 };
    }
    if (path === '/orders/93') return { id: 93, status: 'in_progress', employer_id: buyer.id, worker_id: 7 };
  });
  const button = name => page.getByRole('button', { name, exact: true });
  const events = name => page.evaluate(name => dataLayer.filter(e => e[1] === name).map(e => e[2]), name);
  await page.goto('/#/services/51');
  await button('Order This Service').click();
  await authenticate(page);
  await button('Order This Service').click();
  await button('Set Up Payment').click();
  await button('Set Up Payment Method').click();
  await button('Cancel').click();
  expect(await events('employer_payment_setup_cancelled')).toEqual([{ stage: 'cancelled', reason: 'user_cancelled', mode: 'live' }]);
  await button('Set Up Payment Method').click();
  await button('Save payment method').click();
  await expect(button('Save payment method')).toBeEnabled();
  expect(await events('employer_payment_setup_failed')).toEqual([{ stage: 'failed', reason: 'stripe_confirm_error', mode: 'live' }]);
  expect(confirmed).toEqual([]);
  expect(await events('employer_payment_setup_completed')).toEqual([]);
  await button('Save payment method').click();
  await expect(page.getByText('Payment method active')).toBeVisible();
  expect(confirmed).toEqual([{ payment_method_id: 'pm_LOCAL_ONLY' }]);
  await page.goBack();
  await expect(page).toHaveURL(/#\/services\/51$/);
  for (const cancel of [true, false]) {
    await button('Order This Service').click();
    await page.getByLabel('Order notes').fill('PRIVATE_NOTES');
    await button('Review quote').click();
    await expect(page.locator('[data-service-checkout] .fee-breakdown-total')).toContainText('$26.00');
    expect(commands).toHaveLength(0);
    if (cancel) await button('Cancel').click();
  }
  await button('Place Order').click();
  await expect(page.locator('[data-checkout-error]')).toContainText('Retry only this exact order');
  expect(await events('service_order_completed')).toEqual([]);
  await page.locator('[data-close]').click();
  await button('Order This Service').click();
  await button('Place Order').click();
  await expect(page).toHaveURL(/#\/orders\/93$/);
  await expect(page.locator('.buyer-next')).toContainText('Wait for delivery');
  expect(commands).toHaveLength(2);
  expect(commands[0].idempotency_key).toBeTruthy();
  expect(commands[1]).toEqual(commands[0]);
  expect(calls.filter(c => c.path.endsWith('/quote'))).toHaveLength(2);
  expect(await page.evaluate(() => accountTypes)).toEqual(['human']);
  expect(await events('employer_payment_setup_completed')).toHaveLength(1);
  expect(await events('service_order_completed')).toEqual([expect.objectContaining({ order_id: '93', service_id: '51' })]);
  expect(JSON.stringify(await page.evaluate(() => dataLayer))).not.toMatch(/PRIVATE_|LOCAL_ONLY|example.invalid|glossary/);
  expect(errors).toEqual([]);
});

test('storage-only service return keeps untrusted long names inside mobile auth', async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 700 });
  const title = '<img src=x>' + 'a'.repeat(110);
  await page.addInitScript(() => sessionStorage.setItem('ghh_auth_intent', 'services/51'));
  const { errors, writes } = await sandbox(page, path => path === '/services/51' && { ...service, title });
  await page.goto('/#/login');
  for (const mode of ['login', 'register']) {
    if (mode === 'register') await page.locator('.auth2-toggle a').click();
    await expect(page.locator('#auth-service')).toHaveText(title, { timeout: 2000 });
    await expect(page.locator('.auth2-sub img')).toHaveCount(0);
    expect(await page.locator('.auth2-sub').evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
  }
  await authenticate(page, true);
  await expect(page).toHaveURL(/#\/services\/51$/);
  expect(writes()).toEqual(['/auth/register']);
  expect(errors).toEqual([]);
});
