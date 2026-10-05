const { test, expect } = require('@playwright/test');

const note = 'Please review this draft and edit the scope before publishing. Nothing is submitted until you post the listing.';
const task = 'Write 5 product descriptions for an e-commerce store, each around 150 words, with SEO-friendly keywords.';
const cutTitle = 'Write 5 product descriptions for an e-commerce store, each around 150 words, with SEO-friendly keywo';
const displayTitle = 'Write 5 product descriptions for an e-commerce store, each around 150 words, with SEO-friendly…';
const description = `What needs to be done:\n${task}\n\nType of human or agent needed:\nCopywriter with e-commerce writing experience\n\nSuggested deliverable/result:\nA Word document with 5 finished descriptions, revised once for free. \u200b\n\nBudget preference (review before publishing):\n$30–$65 fixed\n\n${note}`;
const cleanDescription = description.replace(' \u200b\n', ' \n').replace('Budget preference (review before publishing):', 'Budget preference:').replace(`\n\n${note}`, '');
const baseJob = { id: 33, employer_id: 2, title: cutTitle, description,
  category: 'copywriting', budget_type: 'fixed', budget_amount: 60, status: 'reviewing', location_type: 'remote',
  created_at: '2026-09-29T12:00:00Z', hiring_enabled: true, viewer_application: null };

// Exercise the real SPA with synthetic local API data; no remote transports or writes.
async function isolate(page, { job = {}, owner = false } = {}) {
  const mutations = [], errors = [];
  page.on('pageerror', error => errors.push(error.message));
  await page.addInitScript(owner => {
    window.GOHIREHUMANS_API_URL = '/__job-display-api';
    if (owner) {
      sessionStorage.setItem('ghh_token', 'local-job-display-only');
      localStorage.setItem('ghh_user', JSON.stringify({ id: 2, name: 'Buyer', role: 'employer' }));
    }
  }, owner);
  const fixture = { ...baseJob, ...job };
  await page.route('**/*', route => {
    const request = route.request(), url = new URL(request.url());
    if (!['GET', 'HEAD'].includes(request.method())) {
      mutations.push(`${request.method()} ${request.url()}`);
      return route.abort();
    }
    if (!['127.0.0.1', 'localhost'].includes(url.hostname)) return route.abort();
    if (url.pathname === '/config.js') return route.fulfill({ contentType: 'application/javascript', body: '' });
    if (url.pathname.startsWith('/__job-display-api/')) {
      const path = url.pathname.slice('/__job-display-api'.length);
      const body = path === '/jobs/33' ? fixture
        : ['/jobs', '/me/jobs'].includes(path) ? { jobs: [fixture], total: 1, total_pages: 1 }
        : path === '/jobs/33/applications' ? { applications: [] }
        : path === '/categories' ? { categories: [{ slug: 'copywriting', name: 'Copywriting' }] } : {};
      return route.fulfill({ status: 200, contentType: 'application/json', body: JSON.stringify(body) });
    }
    return route.continue();
  });
  return { mutations, errors };
}
function assertSafe({ mutations, errors }) {
  expect(mutations).toEqual([]);
  expect(errors).toEqual([]);
}
async function open(page, options = {}, route = '/#/jobs/33') {
  const evidence = await isolate(page, options);
  await page.goto(route, { waitUntil: 'domcontentloaded' });
  return evidence;
}

test('job 33 detail drops the proven mid-word title fragment', async ({ page }) => {
  const evidence = await open(page);
  await expect(page.locator('.detail-title')).toHaveText(displayTitle);
  await expect(page.locator('.detail-title')).not.toContainText('keywo');
  assertSafe(evidence);
});

test('job 33 document title uses the cleaned display title', async ({ page }) => {
  const evidence = await open(page);
  await expect(page).toHaveTitle(`${displayTitle} · GoHireHumans`);
  assertSafe(evidence);
});

test('job 33 detail preserves the full scope but removes private draft notes', async ({ page }) => {
  const evidence = await open(page);
  const text = page.locator('.detail-text');
  await expect(text).toContainText(task);
  await expect(text).not.toContainText('Please review this draft');
  await expect(text).not.toContainText('review before publishing');
  expect(await text.textContent()).toBe(cleanDescription);
  assertSafe(evidence);
});

test('job cards use the cleaned title', async ({ page }) => {
  const evidence = await open(page, {}, '/#/jobs');
  await expect(page.locator('.job-card-title')).toHaveText(displayTitle);
  assertSafe(evidence);
});

test('job cards preserve scope without public drafting instructions', async ({ page }) => {
  const evidence = await open(page, {}, '/#/jobs');
  await expect(page.locator('.job-card-desc')).toContainText(task);
  await expect(page.locator('.job-card-desc')).not.toContainText('Please review this draft');
  expect(await page.locator('.job-card-desc').textContent()).toBe(cleanDescription);
  assertSafe(evidence);
});

const longTitle = 'A deliberately long buyer-written title that must remain unchanged even when it goes beyond the guided title limit of one hundred characters';
for (const [name, desc] of [
  ['absent from description', 'A different scope altogether'],
  ['followed by punctuation', `${longTitle}. More details`],
  ['followed by whitespace', `${longTitle} more details`],
  ['at the end of description', longTitle]
]) {
  test(`long title ${name} stays unchanged`, async ({ page }) => {
    const evidence = await open(page, { job: { title: longTitle, description: desc } });
    await expect(page.locator('.detail-title')).toHaveText(longTitle);
    await expect(page).toHaveTitle(`${longTitle} · GoHireHumans`);
    assertSafe(evidence);
  });
}

test('title detection uses literal text and checks later occurrences', async ({ page }) => {
  const title = 'Check [SEO] keywo';
  const evidence = await open(page, { job: { title, description: `${title}. Then ${title}rds.` } });
  await expect(page.locator('.detail-title')).toHaveText('Check [SEO]…');
  assertSafe(evidence);
});

test('a cut single-word title does not retain a mid-word fragment', async ({ page }) => {
  const evidence = await open(page, { job: { title: 'keywo', description: 'keywords' } });
  await expect(page.locator('.detail-title')).toHaveText('…');
  assertSafe(evidence);
});

test('a description consisting only of the drafting note falls back safely', async ({ page }) => {
  const evidence = await open(page, { job: { description: note } });
  await expect(page.locator('.detail-text')).toHaveText(note);
  assertSafe(evidence);
});

test('buyer prose mentioning the note or budget label inline is preserved', async ({ page }) => {
  const prose = `${note}\nThen check the draft. Discuss Budget preference (review before publishing): with me.`;
  const evidence = await open(page, { job: { title: 'Review scope', description: prose } });
  expect(await page.locator('.detail-text').textContent()).toBe(prose);
  assertSafe(evidence);
});

for (const route of ['/#/jobs/33', '/#/jobs']) {
  test(`job display remains escaped on ${route}`, async ({ page }) => {
    const hostile = '<img src=x onerror=alert(1)>';
    const evidence = await open(page, { job: { title: `${hostile} Write keywo`, description: `${hostile} Write keywords.\n\n${note}` } }, route);
    const title = page.locator(route.endsWith('/33') ? '.detail-title' : '.job-card-title');
    const text = page.locator(route.endsWith('/33') ? '.detail-text' : '.job-card-desc');
    await expect(title).toHaveText(`${hostile} Write…`);
    await expect(text).toHaveText(`${hostile} Write keywords.`);
    await expect(page.locator('.detail-title img, .detail-text img, .job-card img')).toHaveCount(0);
    assertSafe(evidence);
  });
}

test('my jobs uses the cleaned display title', async ({ page }) => {
  const evidence = await open(page, { owner: true }, '/#/my-jobs');
  await expect(page.locator('.task-card-title')).toHaveText(displayTitle);
  assertSafe(evidence);
});

test('applicants heading and document title use the cleaned display title', async ({ page }) => {
  const evidence = await open(page, { owner: true }, '/#/jobs/33/applicants');
  await expect(page.locator('h1.page-title')).toHaveText(displayTitle);
  await expect(page).toHaveTitle(`Applicants · ${displayTitle} · GoHireHumans`);
  assertSafe(evidence);
});

const prefix99 = 'a'.repeat(94) + ' task';
for (const [name, need, expected] of [
  ['word boundary', task, displayTitle],
  ['first sentence', 'Audit checkout. ' + 'Check each important input and report reproducible errors with screenshots. '.repeat(2), 'Audit checkout.…'],
  ['exactly 100 characters', 'a'.repeat(95) + ' task', 'a'.repeat(95) + ' task'],
  ['99 characters plus ellipsis', prefix99 + ' extra', prefix99 + '…'],
  ['single long word', 'a'.repeat(101), '…']
]) {
  test(`guided draft title respects ${name}`, async ({ page }) => {
    const evidence = await open(page, {}, '/');
    await page.locator('#guided-task-need').fill(need);
    await page.locator('#guided-task-helper').fill('Copywriter');
    await page.locator('#guided-task-deliverable').fill('Finished descriptions');
    await page.locator('#guided-task-budget').fill('$30–$65 fixed');
    await page.evaluate(() => saveSession('local-job-display-only', { id: 2, name: 'Buyer', role: 'employer' }));
    await page.locator('#guided-task-intake button').filter({ hasText: 'Review the draft' }).click();
    await expect(page.locator('#job-title')).toHaveValue(expected);
    expect((await page.locator('#job-title').inputValue()).length).toBeLessThanOrEqual(100);
    const params = new URLSearchParams(new URL(page.url()).hash.split('?')[1]);
    expect(params.get('draft_title')).toBe(expected);
    expect(await page.evaluate(() => JSON.parse(sessionStorage.getItem('ghh_guided_task_draft')).title)).toBe(expected);
    await expect(page.locator('#job-description')).toContainText(need);
    assertSafe(evidence);
  });
}

test('new guided draft budget label is public-ready while the private note remains editable', async ({ page }) => {
  const evidence = await open(page, {}, '/');
  await page.locator('#guided-task-need').fill('Write descriptions');
  await page.locator('#guided-task-budget').fill('$30–$65 fixed');
  await page.evaluate(() => saveSession('local-job-display-only', { id: 2, name: 'Buyer', role: 'employer' }));
  await page.locator('#guided-task-intake button').filter({ hasText: 'Review the draft' }).click();
  await expect(page.locator('#job-description')).toHaveValue(`What needs to be done:\nWrite descriptions\n\nBudget preference:\n$30–$65 fixed\n\n${note}`);
  assertSafe(evidence);
});

test('submit normalizes a legacy draft budget label and strips its private note', async ({ page }) => {
  const evidence = await open(page, { owner: true }, '/#/post-job');
  await page.locator('#job-title').fill('Write descriptions');
  await page.locator('#job-description').fill(description);
  await page.locator('#job-category').selectOption('copywriting');
  await page.locator('#jobBudgetAmount').fill('60');
  const posted = [];
  await page.exposeFunction('__captureLocalJob', body => posted.push(body));
  // Capture the real handler's payload in-process; no HTTP mutation or stored job.
  await page.evaluate(() => {
    const original = api;
    window.api = async (path, options = {}) => {
      if (path === '/jobs' && options.method === 'POST') {
        await window.__captureLocalJob(options.body);
        throw new Error('Synthetic capture: nothing was posted');
      }
      return original(path, options);
    };
  });
  await page.locator('#postJobSubmitBtn').click();
  await expect.poll(() => posted.length).toBe(1);
  expect(posted[0].description).toBe(cleanDescription);
  await expect(page.locator('#job-description')).toHaveValue(description);
  assertSafe(evidence);
});
