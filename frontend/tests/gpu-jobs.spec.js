const { test, expect } = require('@playwright/test');

// A visitor must reach an editable, unposted draft for each of the three job types, and see the
// file warning before the draft buttons send them away. Nothing may be published or charged.
const path = '/hire/gpu-jobs.html';
const categories = ['video_editing', 'machine_learning', 'transcription'];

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
    expect(await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth)).toBeLessThanOrEqual(0);
    await page.getByRole('link', { name: 'Choose a job to draft' }).click();
    await expect(page.locator('#jobs h2')).toBeInViewport();
    expect(evidence.errors).toEqual([]);
  });
}

for (const signedIn of [true, false]) {
  test(`gpu job cards open editable drafts (${signedIn ? 'signed in' : 'anonymous'})`, async ({ page }) => {
    const evidence = await isolate(page, signedIn);
    for (const [index, category] of categories.entries()) {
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
      await expect(page.locator('select[name="category"]')).toHaveValue(category);
      await expect(page.locator('input[name="budget_amount"]')).toHaveValue('');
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
