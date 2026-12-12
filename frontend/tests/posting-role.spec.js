const { test, expect } = require('@playwright/test');

async function postForm(page) {
  const writes = [];
  await page.addInitScript(() => {
    sessionStorage.setItem('ghh_token', 'fixture');
    localStorage.setItem('ghh_user', JSON.stringify({ id: 9, name: 'Local fixture' }));
    window.__calls = [];
    window.gtag = (...args) => window.__calls.push(args);
  });
  await page.route('**/*', route => {
    const req = route.request(), url = new URL(req.url());
    if (req.method() !== 'GET') { writes.push(url.pathname); return route.abort(); }
    if (url.hostname === '127.0.0.1') return route.continue();
    if (url.hostname !== 'gohirehumans-production.up.railway.app') return route.abort();
    return route.fulfill({ json: url.pathname === '/categories' ? { categories: ['inspection', 'testing'] } : {} });
  });
  await page.goto('/#/post-job');
  return writes;
}

const offer = page => page.getByRole('button', { name: 'I offer help' });

test('explicit seller choice carries editable copy once, not price, URL text or writes', async ({ page }) => {
  const writes = await postForm(page);
  const title = 'I will test your website "on mobile"';
  const pitch = 'I offer mobile QA.\nPrivateSample </textarea><img src=x> & findings.';
  await page.locator('#job-title').fill(title);
  await expect(offer(page)).toBeVisible();
  await page.locator('#job-description').fill(pitch);
  await page.locator('#job-category').selectOption('testing');
  await page.locator('#job-required-skills').fill('QA, mobile');
  await page.locator('#jobBudgetAmount').fill('28');
  await offer(page).click();
  await expect(page).toHaveURL(/#\/post-service$/);
  await expect(page.locator('#service-title')).toHaveValue(title);
  await expect(page.locator('#service-description')).toHaveValue(pitch);
  await expect(page.locator('#service-category')).toHaveValue('testing');
  await expect(page.locator('#service-tags')).toHaveValue('QA, mobile');
  await expect(page.locator('#priceInput')).toHaveValue('');
  await expect(page.locator('.form-page img[src="x"]')).toHaveCount(0);
  expect(await page.evaluate(() => JSON.stringify([__calls, sessionStorage, localStorage]))).not.toContain('PrivateSample');
  await page.reload();
  await expect(page.locator('#service-description')).toHaveValue('');
  expect(writes).toEqual([]);
});

test('résumé signals prompt early, buyers can dismiss and keep editing', async ({ page }) => {
  const writes = await postForm(page);
  const desc = page.locator('#job-description');
  await page.locator('#job-title').fill('Video editor');
  for (const text of ['I’m looking for work as an editor.', 'My résumé: five years in animation.',
    'Hire me for your next project.', 'I am a freelance video editor with 5 years of experience.']) {
    await desc.fill(text);
    await expect(offer(page), text).toBeVisible();
  }
  await page.getByRole('button', { name: 'I need help' }).click();
  await expect(desc).toBeFocused();
  await expect(desc).toHaveValue(/5 years of experience/);
  await desc.press('End');
  await desc.pressSequentially(' Please help me edit my reel.');
  await expect(offer(page)).toBeHidden();
  await expect(page.locator('#postJobSubmitBtn')).toBeEnabled();
  await expect(page).toHaveURL(/#\/post-job$/);
  expect(writes).toEqual([]);
});

test('buyer examples, résumé editing and first-person inputs are not seller pitches', async ({ page }) => {
  await postForm(page);
  for (const text of ['Edit my résumé and cover letter', 'I need help finding work',
    'I will provide a test account and screenshots.', 'I am looking for a researcher to check five links.',
    'Review a pitch: “Hire me for design work.”', 'I am a freelance writer. I need help editing a book.',
    'Test a page titled I offer help', 'I can send the files tomorrow.']) {
    await page.locator('#job-description').fill(text);
    await expect(offer(page), text).toBeHidden();
  }
});
