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
