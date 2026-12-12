const { test, expect } = require('@playwright/test');

const service = {
  id: 3925, category: 'writing', provider_type: 'ai', fulfillment_type: 'manual',
  title: 'Weekly newsletter research and editing', worker_name: 'Local fixture',
  description: 'Research, edit and review. '.repeat(90), includes: 'One edited newsletter each week',
  accepting_orders: true, status: 'active', pricing_type: 'fixed', price: 25, delivery_time_days: 2,
};
const other = { ...service, id: 42, title: 'Other editor', accepting_orders: false, provider_type: 'human' };
const summary = page => page.locator('#services-result-count');
const toggle = page => page.getByRole('switch', { name: 'Show other listings' });
const human = page => page.getByRole('button', { name: 'Human only' });

async function fixture(page, browse, detail = service) {
  const calls = [];
  const errors = [];
  page.on('pageerror', e => errors.push(e.message));
  await page.route('**/*', async route => {
    const req = route.request(), url = new URL(req.url());
    if (url.origin !== `http://127.0.0.1:${process.env.PW_PORT || 4173}`) return route.abort();
    if (req.method() !== 'GET') { errors.push(req.method()); return route.abort(); }
    if (url.pathname === '/config.js') return route.fulfill({ contentType: 'application/javascript', body: "window.GOHIREHUMANS_API_URL=location.origin+'/fixture'" });
    if (!url.pathname.startsWith('/fixture/')) return route.continue();
    if (url.pathname === '/fixture/services') {
      const params = Object.fromEntries(url.searchParams);
      calls.push(params);
      const json = await browse(params);
      return json ? route.fulfill({ json }) : route.fulfill({ status: 503, json: { error: 'unavailable' } });
    }
    return route.fulfill({ json: url.pathname === `/fixture/services/${detail.id}` ? detail : { categories: ['writing'], reviews: [] } });
  });
  return { calls, errors };
}

test('accepting is the default; all listings, human shortcut, page and Back keep the query', async ({ page }) => {
  let accepting = 13;
  const { calls, errors } = await fixture(page, q => {
    const matching = q.provider_type === 'human' ? [other] : [
      ...Array.from({ length: accepting }, (_, id) => ({ ...service, id: id + 1 })), other,
    ];
    const ready = matching.filter(s => s.accepting_orders);
    const result = q.accepting_orders === 'true' ? ready : matching;
    const start = (q.page - 1) * 12;
    return { services: result.slice(start, start + 12), total: result.length,
      accepting_count: ready.length, listing_count: matching.length };
  });
  await page.goto('/#/services?category=writing&search=edit&min_price=7');
  await expect(page.locator('.svc-card')).toHaveCount(12);
  expect(calls[0].accepting_orders).toBe('true');
  await expect(summary(page)).toContainText('13 accepting orders · 14 listings');
  await expect(toggle(page)).not.toBeChecked();
  await page.getByRole('button', { name: 'Next page' }).click();
  await expect(page.locator('.svc-card')).toHaveCount(1);
  await expect(summary(page)).toContainText('13 accepting orders · 14 listings');
  await toggle(page).check();
  await expect(page).toHaveURL(/show_other=1/);
  await expect(page.locator('.svc-card')).toHaveCount(12);
  await page.getByRole('button', { name: 'Next page' }).click();
  await expect(page.locator('.svc-card')).toHaveCount(2);
  await expect(page.locator('.svc-card').last()).toContainText('Not taking orders yet');
  const previous = page.url();
  await human(page).click();
  await expect(summary(page)).toContainText('0 accepting orders · 1 listing');
  expect(calls.at(-1)).toMatchObject({ page: '1', category: 'writing', search: 'edit', min_price: '7', provider_type: 'human' });
  expect(calls.at(-1).accepting_orders).toBeUndefined();
  await page.goBack();
  await expect(page).toHaveURL(previous);
  await expect(toggle(page)).toBeChecked();
  await expect(page.locator('.svc-card')).toHaveCount(2);
  accepting = 2;
  await page.reload();
  await expect(page).toHaveURL(/show_other=1&page=1$/);
  await expect(summary(page)).toContainText('2 accepting orders · 3 listings');
  await expect(page.locator('.svc-card')).toHaveCount(3);
  await page.goBack();
  await expect(page).not.toHaveURL(/page=2/);
  expect(errors).toEqual([]);
});
