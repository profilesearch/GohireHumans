const { test, expect } = require('@playwright/test');

test.beforeEach(async ({ page }) => {
  await page.route('**/*', route => {
    const url = new URL(route.request().url());
    if (url.hostname === '127.0.0.1') return route.continue();
    if (route.request().method() === 'GET' && route.request().resourceType() === 'fetch') {
      return route.fulfill({ json: { orders: [], notifications: [], services: [] } });
    }
    return route.abort();
  });
});

test('public shell does not ship admin screens; admin loads the bundle just once', async ({ page }) => {
  const paths = [];
  page.on('request', req => { if (req.url().includes('/admin-views.js')) paths.push(req.url()); });
  const response = await page.goto('/');
  expect((await response.text()).includes('function renderAdminOrders(')).toBe(false);
  expect(paths).toHaveLength(0);
  await page.evaluate(() => saveSession('test-session', {id: 9, name:'Admin', is_admin:true}));
  await page.goto('/#/admin/orders');
  await expect(page.getByLabel('Overdue only')).toBeVisible();
  await page.goto('/#/admin/users');
  await expect(page.locator('body')).toContainText('User Management');
  expect(paths).toHaveLength(1);
});

test('failed admin load can be retried and delayed bundle respects navigation', async ({ page }) => {
  await page.goto('/');
  await page.evaluate(() => saveSession('test-session', {id: 9, name:'Admin', is_admin:true}));
  await page.route('**/admin-views.js*', route => route.abort(), {times:1});
  await page.goto('/#/admin/orders');
  const retry = page.getByRole('button', {name:'Retry loading admin'});
  await expect(retry).toBeVisible({timeout:3000});
  let resume;
  const hold = new Promise(resolve => { resume = resolve; });
  await page.route('**/admin-views.js*', async route => { await hold; await route.continue(); });
  await Promise.all([page.waitForRequest('**/admin-views.js*'),retry.click()]);
  await page.goto('/#/terms');
  resume();
  await page.waitForFunction(() => typeof renderAdminOrders === 'function');
  await expect(page.getByLabel('Overdue only')).toHaveCount(0);
  await expect(page.locator('body')).toContainText('Terms of Service');
});
