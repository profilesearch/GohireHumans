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

const empty = { total: 0, listing_count: 0, accepting_count: 0, services: [] };
test('loading replaces counts, failure and malformed responses retain filters for retry', async ({ page }) => {
  let release;
  const paused = new Promise(resolve => { release = resolve; });
  const replies = [{ total: 1, listing_count: 2, accepting_count: 1, services: [service] }, paused,
    { services: [], total: null }, { services: [], total: false }, {}, empty];
  const { calls } = await fixture(page, () => replies.shift());
  await page.goto('/#/services?category=writing&search=edit');
  await expect(summary(page)).toContainText('1 accepting orders');
  await human(page).click();
  await expect.poll(() => calls.length).toBe(2);
  expect(await summary(page).innerText()).toContain('Loading');
  await expect(page.locator('.svc-card')).toHaveCount(0);
  release(null);
  for (let i = 0; i < 4; i++) {
    await expect(summary(page)).toContainText('unavailable');
    await expect(summary(page)).not.toContainText('0');
    await expect(page.locator('#service-seller-cta')).toBeHidden();
    await page.getByRole('button', { name: 'Retry' }).click();
  }
  await expect(summary(page)).toContainText('0 accepting orders · 0 listings matching filters');
  await expect(page.locator('#services-grid')).toContainText('No services match these filters');
  for (const q of calls.slice(1)) expect(q).toEqual(calls[1]);
  await expect(human(page)).toHaveAttribute('aria-pressed', 'true');
});

test('human no-match offers a draft retaining category, not search text; global zero is distinct', async ({ page }) => {
  await fixture(page, () => empty);
  await page.goto('/#/services?category=writing&provider_type=human&search=private');
  const grid = page.locator('#services-grid');
  await expect(grid).toContainText('No services match these filters');
  const draft = grid.getByRole('link', { name: 'Draft a task' });
  expect(await draft.count()).toBe(1);
  await expect(draft).toHaveAttribute('href', '#/post-job?draft_category=writing');
  await draft.click();
  await expect(page).toHaveURL(/#\/login\?redirect=post-job%3Fdraft_category%3Dwriting$/);
  await page.goBack();
  await expect(page).toHaveURL(/#\/services\?category=writing&provider_type=human&search=private$/, { timeout: 2000 });
  await grid.getByRole('button', { name: 'Clear filters' }).click();
  await expect(grid).toContainText('No public service listings right now');
  await expect(grid).not.toContainText(/maximum visibility|first to list/);
  await expect(summary(page)).toHaveText('0 accepting orders · 0 listings');
});

test('none accepting is not empty inventory, including on an old API', async ({ page }) => {
  const { calls } = await fixture(page, q => q.search === 'legacy'
    ? { total: 1, services: [other] }
    : { ...empty, listing_count: 1, ...(q.accepting_orders ? {} : { total: 1, services: [other] }) });
  await page.goto('/#/services?page=15');
  await expect(page).toHaveURL(/page=1$/);
  await expect(summary(page)).toHaveText('0 accepting orders · 1 listing');
  const grid = page.locator('#services-grid');
  expect(await grid.innerText()).toContain('No services are accepting orders right now');
  await toggle(page).check();
  await expect(grid).toContainText('Not taking orders yet');
  await page.goto('/#/services?search=legacy');
  await expect(summary(page)).toContainText('0 accepting orders · 1 listing');
  await expect(page.locator('.svc-card')).toHaveCount(0);
  await toggle(page).check();
  await expect(grid).toContainText('Not taking orders yet');
  expect(calls.at(-1).search).toBe('legacy');
});

test('a legacy page is not a census; unknown availability and malformed reviews are not zero', async ({ page }) => {
  await fixture(page, () => ({ total: 25, services: [{...service, worker_review_count: false, accepting_orders: null }] }));
  await page.goto('/#/services');
  await expect(page.locator('.svc-card')).toBeVisible();
  expect(await summary(page).innerText()).toContain('accepting count unavailable');
  await expect(page.locator('.svc-card')).toContainText('Review history unavailable');
  await expect(page.locator('.svc-card')).not.toContainText(/★|New listing/);
});

for (const [provider, fulfillment, expected] of [
  ['ai', 'manual', 'Human-managed AI'], ['ai', 'api', 'Automated via API'],
  ['human', 'manual', 'Manual'], ['ai', 'unknown', null],
]) {
  test(`provider ${provider} and fulfillment ${fulfillment} are separate on preview, card and detail`, async ({ page }) => {
    const item = { ...service, provider_type: provider, fulfillment_type: fulfillment };
    await fixture(page, () => ({ total: 1, listing_count: 1, accepting_count: 1, services: [item] }), item);
    for (const [url, selector] of [['/', '.lp-feed-card'], ['/#/services', '.svc-card'], ['/#/services/3925', '.detail-page']]) {
      await page.goto(url);
      const card = page.locator(selector).first();
      await expect(card.locator('.badge-' + provider)).toHaveText(provider === 'human' ? 'Human service' : 'AI service');
      if (expected) expect(await card.innerText()).toContain('Fulfillment: ' + expected);
      else expect(await card.innerText()).not.toMatch(/Human-managed AI|Automated via API/);
    }
  });
}

for (const [kind, price, amount, estimate] of [
  ['fixed', 25, '$25.00', '$26.00'], ['hourly', 12.50, '$12.50/hr', '$13.01'],
]) {
  test(`${kind} summary and order precede long copy; estimate is not the quote`, async ({ page }, testInfo) => {
    await page.setViewportSize({ width: 390, height: 844 });
    const item = { ...service, pricing_type: kind, price: kind === 'fixed' ? price : null, hourly_rate: price };
    const { errors } = await fixture(page, () => empty, item);
    await page.goto('/#/services/3925');
    const action = page.getByRole('button', { name: 'Order This Service' });
    await expect(action).toBeVisible();
    const box = await action.boundingBox();
    expect(box.y + box.height).toBeLessThan(844);
    const detail = page.locator('.detail-page');
    const before = (await detail.innerText()).split('About This Service')[0];
    for (const fact of ['Scope', service.includes, 'Example output', 'illustration only', 'Delivery: 2 days',
      'payout', amount, 'Estimated charge', estimate, 'where checkout is configured', 'current quote']) {
      expect(before).toContain(fact);
    }
    if (kind === 'hourly') expect(before).toMatch(/1 hour.*not a cap/);
    else expect(before).toContain('Fixed');
    await expect(detail).toContainText('Research, edit and review.');
    expect(errors).toEqual([]);
    await page.screenshot({ path: testInfo.outputPath(`${kind}.png`) });
  });
}

test('custom, missing and invalid amounts never imply a zero payout or charge', async ({ page }) => {
  const detail = { ...service, includes: '', delivery_time_days: null, price: null };
  await fixture(page, () => empty, detail);
  for (const [pricing_type, price] of [['fixed', null], ['fixed', 0], ['fixed', 1.009], ['fixed', 1000000], ['custom', 25]]) {
    Object.assign(detail, { pricing_type, price });
    await page.goto('/#/services/3925');
    await page.reload();
    const order = page.locator('.svc-order-card');
    await expect(order).toBeVisible();
    expect(await order.innerText()).not.toMatch(/\$|Estimated charge|Delivery:|Same-day/);
  }
});

test('an early filter change keeps the deep category while options load', async ({ page }) => {
  const { calls } = await fixture(page, () => empty);
  let release;
  const pending = new Promise(resolve => { release = resolve; });
  await page.route('**/fixture/categories', async route => {
    await pending;
    await route.fulfill({ json: { categories: ['writing', 'research'] } });
  });
  await page.goto('/#/services?category=writing');
  await human(page).click();
  release();
  await expect(summary(page)).toContainText('0 accepting orders');
  expect(calls.at(-1)).toMatchObject({ category: 'writing', provider_type: 'human' });
  await expect(page.locator('#srv-cat option[value=research]')).toHaveCount(1);
  await expect(page.locator('#srv-cat')).toHaveValue('writing');
  await expect(page.locator('#services-grid a')).toHaveAttribute('href', '#/post-job?draft_category=writing');
});

test('mixed visibility never advertises paused, hourly or unknown listings as fixed $0 offers', async ({ page }, testInfo) => {
  const services = [service, other, { ...service, id: 3, price: null, pricing_type: 'hourly', hourly_rate: 13 },
    { ...service, id: 4, price: null }];
  await fixture(page, () => ({ services, total: 4, accepting_count: 3, listing_count: 4 }));
  await page.goto('/#/services?show_other=1');
  await expect(page.locator('.svc-card')).toHaveCount(4);
  const data = JSON.parse(await page.locator('#dynamic-structured-data').textContent());
  expect(data.itemListElement.map(entry => entry.item.offers?.price)).toEqual([25, undefined, undefined, undefined]);
  await expect(page.locator('.svc-card-price').last()).toHaveText('Price unavailable');
  await page.screenshot({ path: testInfo.outputPath('browse.png') });
});

test('a filtered pause is not a marketplace-wide claim and preserves the return link', async ({ page }) => {
  const { errors } = await fixture(page, q => q.accepting_orders ? { ...empty, listing_count: 1 }
    : { ...empty, services: [other], total: 1, listing_count: 1 }, other);
  await page.goto('/#/services?category=writing&provider_type=human');
  await expect(summary(page)).toContainText('0 accepting orders · 1 listing matching filters');
  const grid = page.locator('#services-grid');
  expect(await grid.innerText()).toContain('No matching services are accepting orders');
  await toggle(page).check();
  await expect(grid.getByRole('link', { name: 'Draft a task' })).toHaveAttribute('href', '#/post-job?draft_category=writing');
  const previous = page.url();
  await grid.locator('.svc-card').press('Enter');
  const back = page.getByRole('link', { name: 'Back to services' });
  await expect(back).toBeVisible();
  expect(await back.getAttribute('href')).toBe(new URL(previous).hash);
  await back.click();
  await expect(page).toHaveURL(previous);
  await expect(toggle(page)).toBeChecked();
  expect(errors).toEqual([]);
});

test('a partial old API page cannot lead to an endless empty next page', async ({ page }) => {
  const items = [...Array.from({ length: 12 }, (_, i) => ({ ...service, id: i + 1 })), other];
  await fixture(page, q => ({ total: 13, services: items.slice((q.page - 1) * q.per_page, q.page * q.per_page) }));
  await page.goto('/#/services?category=writing');
  await expect(page.locator('.svc-card')).toHaveCount(12);
  expect(await page.getByRole('button', { name: 'Next page' }).count()).toBe(0);
  await toggle(page).check();
  await page.getByRole('button', { name: 'Next page' }).click();
  await expect(page.locator('.svc-card')).toHaveCount(1);
  await expect(page.locator('.svc-card')).toContainText('Not taking orders yet');
});
