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
