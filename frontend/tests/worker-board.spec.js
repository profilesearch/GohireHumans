const { test, expect } = require('@playwright/test');

const job = { id: 45, employer_id: 2, title: 'Check three local shop signs', category: 'inspection',
  location_type: 'on_site', budget_type: 'fixed', budget_amount: 32, status: 'reviewing',
  created_at: '2026-11-02 12:00:00', due_by: '2026-11-07' };

async function fixture(page, overrides = {}) {
  const writes = [];
  const api = {
    '/platform/stats': { accepting_jobs: 7, open_jobs: 1 },
    '/payments/connect-countries': { countries: [{ code: 'CA', name: 'Canada' }] },
    '/jobs': { jobs: [job], total: 1 }, '/jobs/45': job,
    '/categories': { categories: [{ slug: 'inspection', name: 'Inspection' }] }, ...overrides
  };
  await page.route('**/*', route => {
    const req = route.request(), url = new URL(req.url());
    if (req.method() !== 'GET') { writes.push(url.pathname); return route.abort(); }
    if (url.hostname === '127.0.0.1') return route.continue();
    if (url.hostname !== 'gohirehumans-production.up.railway.app') return route.abort();
    return route.fulfill({ json: api[url.pathname] || {} });
  });
  return writes;
}

for (const guide of ['get-paid-for-human-tasks', 'open-paid-tasks']) {
  test(`${guide} shows eligibility before signup and routes to accepting jobs`, async ({ page }) => {
    const writes = await fixture(page);
    await page.goto(`/earn/${guide}.html`);
    const hero = page.locator('.pub-hero');
    await expect(hero).toContainText('free Stripe payout setup');
    await expect(hero.locator('#accepting-jobs-count')).toHaveText('7');
    await hero.getByRole('link', { name: /supported countries/i }).click();
    await expect(page.locator('#eligibility')).toContainText('Canada');
    await expect(page.locator('#eligibility')).toContainText('cannot apply');
    await page.locator('.pub-hero a[href="/#/jobs"].btn').click();
    await expect(page.locator('.job-card-title')).toHaveText(job.title);
    expect(writes).toEqual([]);
  });
}

test('earning guide does not invent countries or coerce unknown inventory to zero', async ({ page }) => {
  await fixture(page, { '/platform/stats': { accepting_jobs: null }, '/payments/connect-countries': {} });
  await page.goto('/earn/get-paid-for-human-tasks.html');
  await expect(page.locator('#eligibility')).toContainText('unavailable');
  await expect(page.locator('#accepting-jobs-count')).toHaveText('—');
});

test('mobile job drawer counts filters, closes with Escape, and resets to the full board', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await fixture(page);
  await page.goto('/#/jobs?category=inspection');
  const title = page.locator('.job-card-title');
  await expect(title).toBeVisible();
  expect((await title.boundingBox()).y).toBeLessThan(600);
  const promo = page.locator('#jobs-browse-layout a[href="#/post-job"]');
  expect((await promo.boundingBox()).y).toBeGreaterThan((await title.boundingBox()).y);
  const filters = page.locator('[data-job-filters] button[aria-controls]');
  await expect(filters).toHaveText('Filters (1)');
  await expect(page.locator('#job-search')).toBeHidden();
  await filters.press('Enter');
  await page.keyboard.press('Tab');
  await expect(page.locator('#job-search')).toBeFocused();
  await page.locator('#job-location').selectOption('on_site');
  await expect(filters).toHaveText('Filters (2)');
  await expect(page).toHaveURL(/category=inspection&location_type=on_site/);
  await page.keyboard.press('Escape');
  await expect(filters).toBeFocused();
  await expect(filters).toHaveAttribute('aria-expanded', 'false');
  await filters.click();
  await page.getByRole('button', { name: 'Clear filters' }).click();
  await expect(page).toHaveURL(/#\/jobs$/);
  await expect(filters).toHaveText('Filters');
  await expect(page.locator('#job-search')).toBeHidden();
});

test('narrow filtered empty board puts recovery before hiring', async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 700 });
  await fixture(page, { '/jobs': { jobs: [], total: 0 } });
  await page.goto('/#/jobs?search=none');
  const heading = page.getByRole('heading', { name: 'No jobs match these filters' });
  await expect(heading).toBeVisible();
  expect((await heading.boundingBox()).y).toBeLessThan(600);
  await expect(page.locator('#jobs-browse-layout .filter-cta')).toBeHidden();
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBe(320);
});
