const { test, expect } = require('@playwright/test');

let errors, mutations;
test.beforeEach(async ({ page }) => {
  errors = []; mutations = [];
  page.on('pageerror', error => errors.push(error.message));
  await page.addInitScript(() => {
    window.GOHIREHUMANS_API_URL = '/__intake-test-api';
    window.intakeEvents = [];
    window.gtag = (...args) => intakeEvents.push(args);
  });
  await page.context().route('**/*', route => {
    const request = route.request(), url = new URL(request.url());
    if (!['GET', 'HEAD'].includes(request.method())) {
      mutations.push(`${request.method()} ${url.pathname}`);
      return route.abort();
    }
    if (!['127.0.0.1', 'localhost'].includes(url.hostname) || /analytics|stripe|paypal/i.test(url.pathname)) return route.abort();
    if (url.pathname === '/config.js') return route.fulfill({ contentType: 'application/javascript', body: '' });
    if (url.pathname.startsWith('/__intake-test-api')) {
      return route.fulfill({ contentType: 'application/json', body: JSON.stringify(url.pathname.endsWith('/categories') ? { categories: ['other'] } : { services: [] }) });
    }
    return route.continue();
  });
  await page.goto('/');
  // Use a local recorder, not GA: the host allowlist disables tracking on localhost.
  await page.evaluate(() => { trackEvent = (name, params) => intakeEvents.push([name, params]); });
});
test.afterEach(() => {
  expect(errors).toEqual([]);
  expect(mutations).toEqual([]);
});

async function resumeStoredDraft(page) {
  await expect(page.locator('#task-preview')).toBeVisible({ timeout: 900 });
  await page.getByRole('button', { name: 'Continue to sign in' }).click();
  await expect(page.locator('.auth2-title')).toHaveText('Your job draft is saved');
  const redirect = await page.evaluate(() => new URLSearchParams(location.hash.split('?')[1]).get('redirect'));
  expect(redirect).toMatch(/^post-job\?draft_ref=[a-f0-9]{32}$/);
  // Synthetic session state only; no account creation or auth submission.
  await page.evaluate(() => saveSession('intake-test-only', { id: 501, name: 'Intake Tester', role: 'employer' }));
  await page.goto('/#/' + redirect);
  await expect(page.locator('#job-title')).toBeEditable();
}

function draftButton(page) { return page.locator('#guided-task-intake').getByRole('button', { name: 'Preview my draft', exact: true }); }

test('one sentence survives the auth handoff into an editable post-job draft', async ({ page }) => {
  const task = 'Check my signup flow and report confusing steps';
  await page.getByLabel('What do you need done?', { exact: true }).fill(task);
  await expect(page.locator('.lp-guided-optional')).not.toHaveAttribute('open', '');
  await draftButton(page).click();
  const stored = await page.evaluate(() => JSON.parse(sessionStorage.getItem('ghh_guided_task_draft')));
  expect(stored.title).toBe(task);
  expect(stored.description).toContain(task);
  await resumeStoredDraft(page);
  await expect(page.locator('#job-title')).toHaveValue(task);
  await expect(page.locator('#job-description')).toHaveValue(stored.description);
});

test('a long task gives a title that ends on a whole word and keeps the full task in the description', async ({ page }) => {
  const task = 'Write 5 product descriptions for an e-commerce store, each around 150 words, with SEO-friendly keywords and one revision';
  await page.getByLabel('What do you need done?', { exact: true }).fill(task);
  await draftButton(page).click();
  const { title, description } = await page.evaluate(() => JSON.parse(sessionStorage.getItem('ghh_guided_task_draft')));
  expect(title).toBe('Write 5 product descriptions for an e-commerce store, each around 150 words, with SEO-friendly…');
  expect(title.length).toBeLessThanOrEqual(100);
  expect(description).toContain(task);
  const cases = await page.evaluate(() => [draftTitle('a'.repeat(100)), draftTitle('b'.repeat(130)), draftTitle('c'.repeat(99) + ' tail'), draftTitle('  two\n words ')]);
  expect(cases).toEqual(['a'.repeat(100), 'b'.repeat(99) + '…', 'c'.repeat(99) + '…', 'two words']);
});

test('empty or whitespace-only draft is blocked accessibly and typing clears the error', async ({ page }) => {
  await page.locator('#guided-task-need').fill('   ');
  await draftButton(page).click();
  await expect(page).toHaveURL(/\/$/);
  await expect(page.locator('#guided-task-error')).toBeVisible();
  await expect(page.locator('#guided-task-error')).toHaveAttribute('role', 'alert');
  await expect(page.locator('#guided-task-need')).toHaveAttribute('aria-describedby', 'guided-task-error');
  await expect(page.locator('#guided-task-need')).toHaveAttribute('aria-invalid', 'true');
  await expect(page.locator('#guided-task-need')).toBeFocused();
  expect(await page.evaluate(() => sessionStorage.getItem('ghh_guided_task_draft'))).toBeNull();
  expect(await page.evaluate(() => intakeEvents.filter(([name]) => name === 'first_task_draft_empty_blocked'))).toEqual([
    ['first_task_draft_empty_blocked', { source: 'homepage_guided_task_intake' }]
  ]);
  expect(await page.evaluate(() => intakeEvents.filter(([name]) => ['first_task_blank_form_opened', 'first_task_draft_completed', 'guided_task_draft_created'].includes(name)))).toEqual([]);
  await page.locator('#guided-task-need').fill('Check this sentence');
  await expect(page.locator('#guided-task-error')).toBeHidden();
  await expect(page.locator('#guided-task-need')).toHaveAttribute('aria-invalid', 'false');
});

test('optional details expand and preserve helper, deliverable and exact budget', async ({ page }) => {
  await page.locator('#guided-task-need').fill('Test my landing page');
  await page.getByText('Add details (optional)', { exact: true }).click();
  await expect(page.locator('.lp-guided-optional')).toHaveAttribute('open', '');
  await page.locator('#guided-task-helper').fill('Website tester');
  await page.locator('#guided-task-deliverable').fill('Notes plus screenshots');
  await page.locator('#guided-task-budget').fill('$25.50');
  await draftButton(page).click();
  await resumeStoredDraft(page);
  await expect(page.locator('#job-description')).toContainText('Notes plus screenshots');
  await expect(page.locator('#job-required-skills')).toHaveValue('Website tester');
  await expect(page.locator('#jobBudgetAmount')).toHaveValue('25.50');
});

test('a deliverable alone still counts as a meaningful draft', async ({ page }) => {
  await page.getByText('Add details (optional)', { exact: true }).click();
  await page.locator('#guided-task-deliverable').fill('A cleaned spreadsheet with duplicate rows flagged');
  await draftButton(page).click();
  await resumeStoredDraft(page);
  await expect(page.locator('#job-description')).toContainText('A cleaned spreadsheet with duplicate rows flagged');
});

test('need-entered fires once per page session with no draft text', async ({ page }) => {
  const field = page.locator('#guided-task-need');
  await field.focus();
  await field.fill('   ');
  expect(await page.evaluate(() => intakeEvents.filter(([name]) => name === 'first_task_need_entered'))).toEqual([]);
  await field.fill('Private synthetic task text');
  await field.fill('');
  await field.fill('A second private sentence');
  expect(await page.evaluate(() => intakeEvents.filter(([name]) => name === 'first_task_need_entered'))).toEqual([
    ['first_task_need_entered', { source: 'homepage_guided_task_intake', has_task: true }]
  ]);
  await page.reload();
  await page.evaluate(() => { trackEvent = (name, params) => intakeEvents.push([name, params]); });
  await page.locator('#guided-task-need').fill('After a reload');
  expect(await page.evaluate(() => intakeEvents.filter(([name]) => name === 'first_task_need_entered'))).toEqual([]);
});

test('blocked sessionStorage still dedupes need-entered in memory', async ({ page }) => {
  await page.evaluate(() => {
    Storage.prototype.getItem = function() { throw new DOMException('Unavailable', 'SecurityError'); };
    Storage.prototype.setItem = function() { throw new DOMException('Unavailable', 'SecurityError'); };
  });
  await page.locator('#guided-task-need').fill('First sentence');
  await page.locator('#guided-task-need').fill('Second sentence');
  expect(await page.evaluate(() => intakeEvents.filter(([name]) => name === 'first_task_need_entered'))).toEqual([
    ['first_task_need_entered', { source: 'homepage_guided_task_intake', has_task: true }]
  ]);
});

test('mobile 390x844 shows the full-width draft button next to the textarea without expanding details', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await expect(page.locator('#guided-task-need')).toBeInViewport({ ratio: 1, timeout: 800 });
  expect(await page.evaluate(() => scrollY)).toBe(0);
  await expect(page.locator('.lp-guided-optional')).not.toHaveAttribute('open', '');
  await expect(page.locator('#guided-task-helper')).toBeHidden();
  await expect(draftButton(page)).toBeInViewport({ ratio: 1 });
  const field = await page.locator('#guided-task-need').boundingBox();
  const button = await draftButton(page).boundingBox();
  expect(button.y).toBeGreaterThanOrEqual(field.y + field.height);
  expect(button.y - field.y - field.height).toBeLessThan(40);
  expect(Math.abs(button.width - field.width)).toBeLessThan(2);
});

test('phone: tapping Describe your task leaves the question, box and draft button above an on-screen keyboard', async ({ page }) => {
  // The browser does not draw a keyboard, so check where things land: all three must sit below the sticky
  // header and above the bottom 300px a phone keyboard covers. Recorded case: since the one-sentence card
  // (2026-10-06) the box landed at 431-551px of a 640-664px screen and 1 of 21 phone visitors typed.
  for (const size of [{ width: 390, height: 664 }, { width: 360, height: 640 }]) {
    await page.setViewportSize(size);
    await page.evaluate(() => { document.activeElement?.blur(); scrollTo(0, 0); });
    await page.getByRole('button', { name: 'Describe your task', exact: true }).click();
    await expect(page.locator('#guided-task-need')).toBeFocused();
    await expect.poll(async () => page.evaluate(() => {
      const nav = document.querySelector('.lp-nav').getBoundingClientRect().bottom;
      const card = document.getElementById('guided-task-intake');
      const parts = [card.querySelector('label[for=guided-task-need]'), card.querySelector('#guided-task-need'),
        [...card.querySelectorAll('button')].find(b => b.innerText.trim() === 'Preview my draft')];
      return parts.every(el => { const r = el.getBoundingClientRect(); return r.top >= nav && r.bottom <= innerHeight - 300; });
    }), { timeout: 3000 }).toBe(true);
  }
});

test('desktop: Describe your task focuses the box beside it without moving the page', async ({ page }) => {
  await page.setViewportSize({ width: 1366, height: 900 });
  await page.evaluate(() => scrollTo(0, 0));
  await page.getByRole('button', { name: 'Describe your task', exact: true }).click();
  await expect(page.locator('#guided-task-need')).toBeFocused();
  await page.waitForTimeout(700);
  expect(await page.evaluate(() => scrollY)).toBe(0);
});

test('explicit start-blank route is still available', async ({ page }) => {
  await page.evaluate(() => startTaskDraft('', 'intake_regression_blank'));
  await expect(page).toHaveURL(/#\/login\?redirect=post-job$/);
  await expect(page.locator('#guided-task-error')).toHaveCount(0);
});

test('hero explains quote, charge and release in order', async ({ page }) => {
  const hero = await page.locator('.lp-home-hero').innerText();
  expect(hero).not.toMatch(/before you pay/i);
  expect(hero).toMatch(/quote.*charged.*review.*release/i);
});

test('guest header starts the inline composer even from marketplace', async ({ page }) => {
  for (const path of ['/', '/#/services']) {
    await page.goto(path);
    if (await page.locator('.lp-hamburger').isVisible()) await page.locator('.lp-hamburger').click();
    const start = page.getByRole('link', { name: 'Start a task', exact: true }).first();
    await expect(start).toBeVisible({ timeout: 1500 });
    await start.press('Enter');
    await expect(page.locator('#guided-task-need')).toBeFocused();
    await expect(page.locator('#mobileMenu')).toBeHidden();
    expect(page.url()).not.toContain('/login');
    await page.keyboard.press('Tab');
    await expect(draftButton(page)).toBeFocused();
  }
});

test('narrow phone: one task field and action before fees, including at text zoom', async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 844 });
  const field = page.locator('#guided-task-need');
  await expect(draftButton(page)).toBeInViewport({ ratio: 1, timeout: 800 });
  for (const size of ['100%', '200%']) {
    await page.evaluate(size => { document.documentElement.style.fontSize = size; }, size);
    const button = await draftButton(page).boundingBox();
    expect(button.y + button.height).toBeLessThan((await page.locator('.pub-hero-facts').boundingBox()).y);
    for (const el of [field, draftButton(page)]) {
      const box = await el.boundingBox();
      expect(box.x).toBeGreaterThanOrEqual(0);
      expect(box.x + box.width).toBeLessThanOrEqual(320);
    }
  }
});

test('preview shows the actual brief and edits survive registration without sharing the text', async ({ page }) => {
  const task = 'PrivateCanary <img src=x> & 50% #?';
  const field = page.locator('#guided-task-need');
  const preview = page.locator('#task-preview');
  await field.fill(task);
  await field.press('Tab');
  await page.keyboard.press('Enter');
  await expect(preview.getByRole('heading')).toBeFocused({ timeout: 1200 });
  await expect(page).toHaveURL(/\/$/);
  await expect(preview.locator('img')).toHaveCount(0);
  for (const part of [task, 'Outcome', 'Evidence', 'Timing', 'Proposed payout', 'Nothing has been posted']) {
    await expect(preview).toContainText(part);
  }
  await preview.getByRole('button', { name: 'Edit draft' }).click();
  await expect(field).toBeFocused();
  await field.fill(task + ' updated');
  await page.locator('#guided-task-deliverable').fill('EvidenceCanary');
  await page.locator('#guided-task-timing').fill('TimingCanary');
  await page.locator('#guided-task-budget').fill('36.25');
  await draftButton(page).click();
  const description = await preview.locator('.draft-description').textContent();
  for (const part of ['updated', 'EvidenceCanary', 'TimingCanary']) expect(description).toContain(part);
  await expect(preview).toContainText('$36.25');
  await preview.getByRole('button', { name: 'Continue to sign in' }).click();
  await expect(page.locator('.auth2-title')).toHaveText('Your job draft is saved');
  await page.locator('.auth2-toggle a').click();
  await expect(page).toHaveURL(/#\/register\?redirect=post-job%3Fdraft_ref%3D[a-f0-9]{32}$/);
  expect(await page.evaluate(() => JSON.stringify([localStorage, intakeEvents, window.dataLayer]))).not.toContain('Canary');
  await page.reload();
  await expect(page.locator('.auth2-title')).toHaveText('Your job draft is saved');
  await page.evaluate(() => {
    saveSession('intake-test-only', { id: 501, name: 'Intake Tester', role: 'employer' });
    navigate(consumeAuthIntent());
  });
  await expect(page).toHaveURL(/#\/post-job\?draft_ref=[a-f0-9]{32}$/);
  await expect(page.locator('#job-title')).toHaveValue(task + ' updated');
  await expect(page.locator('#job-description')).toHaveValue(description);
  await expect(page.locator('#jobBudgetAmount')).toHaveValue('36.25');
  await expect(page.locator('#postJobSubmitBtn')).toBeVisible();
});

async function privatePreview(page) {
  await page.locator('#guided-task-need').fill('PrivateCanary');
  await page.getByText('Add details (optional)', { exact: true }).click();
  await page.locator('#guided-task-timing').fill('Within two days');
  await draftButton(page).click();
  return page.evaluate(() => JSON.parse(sessionStorage.getItem('ghh_guided_task_draft')).ref);
}

test('reload offers explicit recovery without rendering the brief; clear invalidates the link', async ({ page }) => {
  const ref = await privatePreview(page);
  await page.reload();
  await expect(page.locator('#guided-task-need')).toHaveValue('');
  await expect(page.locator('body')).not.toContainText('PrivateCanary');
  const recover = page.getByRole('button', { name: 'Recover draft' });
  await expect(recover).toBeVisible({ timeout: 1000 });
  await recover.click();
  await expect(page.locator('#task-preview')).toContainText('PrivateCanary');
  await page.getByRole('button', { name: 'Edit draft' }).click();
  await expect(page.locator('#guided-task-timing')).toHaveValue('Within two days');
  await page.getByRole('button', { name: 'Clear draft' }).click();
  await expect(page.locator('#guided-task-need')).toHaveValue('');
  await expect(page.locator('#guided-task-timing')).toHaveValue('');
  expect(await page.evaluate(() => sessionStorage.getItem('ghh_guided_task_draft'))).toBeNull();
  await page.goto('/#/post-job?draft_ref=' + ref);
  await expect(page.locator('.auth2-sub')).toContainText('expired or unavailable in this tab');
});

test('private tab expiry removes a preview and its saved copy', async ({ page }) => {
  await page.clock.install();
  const ref = await privatePreview(page);
  await page.clock.fastForward('31:00');
  await expect(page.locator('body')).not.toContainText('PrivateCanary', { timeout: 1000 });
  await expect(page.locator('#guided-task-need')).toHaveValue('');
  expect(await page.evaluate(() => sessionStorage.getItem('ghh_guided_task_draft'))).toBeNull();
  await page.goto('/#/post-job?draft_ref=' + ref);
  await expect(page.locator('.auth2-sub')).toContainText('expired or unavailable in this tab');
});

test('copied redirect cannot recover the draft in another tab even with a cloned opener session', async ({ page, context }) => {
  await privatePreview(page);
  await page.getByRole('button', { name: 'Continue to sign in' }).click();
  await expect(page.locator('.auth2-title')).toHaveText('Your job draft is saved');
  const popup = context.waitForEvent('page');
  await page.evaluate(() => { window.open(location.href); });
  const other = await popup;
  await expect(other.locator('.auth2-sub')).toContainText('expired or unavailable in this tab', { timeout: 1600 });
  expect(await other.evaluate(() => sessionStorage.getItem('ghh_guided_task_draft'))).toBeNull();
  await other.close();
  await page.reload();
  await expect(page.locator('.auth2-title')).toHaveText('Your job draft is saved');
});

test('wrong or mixed reference never pre-fills; signed-in templates and blank posting stay separate', async ({ page }) => {
  const ref = await privatePreview(page);
  await page.evaluate(() => saveSession('intake-test-only', { id: 501, name: 'Intake Tester', role: 'employer' }));
  for (const suffix of ['?draft_ref=wrong', '?draft_ref=' + ref + '&draft_title=forged', '']) {
    await page.goto('/#/post-job' + suffix);
    if (suffix) await expect(page.locator('.form-page')).toContainText('expired or unavailable in this tab', { timeout: 1000 });
    await expect(page.locator('#job-title')).toHaveValue('');
    await expect(page.locator('#job-description')).toHaveValue('');
  }
  await page.goto('/#/post-job?template=website_qa');
  await expect(page.locator('#job-title')).toHaveValue('Test my website signup flow');
  await page.goto('/#/post-job?draft_ref=' + ref);
  await expect(page.locator('#job-title')).toHaveValue('PrivateCanary');
  await page.getByRole('button', { name: 'Cancel', exact: true }).click();
  expect(await page.evaluate(() => sessionStorage.getItem('ghh_guided_task_draft'))).toBeNull();
});

test('illustrative signup check precedes the chooser and prefills an editable task in one tap', async ({ page }) => {
  const example = page.locator('.task-example');
  await expect(example).toBeVisible({ timeout: 900 });
  expect((await example.boundingBox()).y).toBeLessThan((await page.locator('#home-start-heading').boundingBox()).y);
  for (const part of ['Illustrative', 'Input', 'Output', 'Acceptance check']) await expect(example).toContainText(part);
  await expect(example.locator('a')).toHaveAttribute('href', '/examples/sample-deliverables.html');
  await example.getByRole('button', { name: 'Use this example' }).click();
  await expect(page.locator('#guided-task-need')).toBeFocused();
  await expect(page.locator('#guided-task-need')).toHaveValue(/Test my website signup flow/);
  await expect(page.locator('#guided-task-deliverable')).toHaveValue(/screenshots/);
  await expect(page.locator('#guided-task-budget')).toHaveValue('35');
  await page.locator('#guided-task-timing').fill('In 2 days');
  await draftButton(page).click();
  await expect(page.locator('#task-preview')).toContainText('In 2 days');
  await resumeStoredDraft(page);
  await expect(page.locator('#job-title')).toHaveValue('Test my website signup flow');
  await expect(page.locator('select[name=category]')).toHaveValue('testing');
  await expect(page.locator('#jobBudgetAmount')).toHaveValue('35');
});

test('a short task gets editable evidence and timing suggestions, never invented fees', async ({ page }) => {
  await page.locator('#guided-task-need').fill('Check the new FAQ');
  await draftButton(page).click();
  const description = page.locator('#task-preview .draft-description');
  await expect(description).toContainText('Evidence:', { timeout: 900 });
  await expect(description).toContainText('Timing:');
  await expect(page.locator('#task-preview')).toContainText('Set a fixed amount before posting');
  await page.getByRole('button', { name: 'Edit draft' }).click();
  const evidence = await page.locator('#guided-task-deliverable').inputValue();
  const timing = await page.locator('#guided-task-timing').inputValue();
  expect(evidence).toMatch(/result/i);
  expect(timing).toMatch(/propose/i);
  await page.locator('#guided-task-timing').fill('Within 24 hours');
  await draftButton(page).click();
  await expect(description).not.toContainText(timing);
  await expect(description).toContainText('Within 24 hours');
});

test('expiring an earlier draft does not erase a new task being typed', async ({ page }) => {
  await page.clock.install();
  await privatePreview(page);
  await page.getByRole('button', { name: 'Edit draft' }).click();
  await page.locator('#guided-task-need').fill('New input not yet previewed');
  await page.clock.fastForward('31:00');
  await expect(page.locator('#guided-task-need')).toHaveValue('New input not yet previewed', { timeout: 800 });
  expect(await page.evaluate(() => sessionStorage.getItem('ghh_guided_task_draft'))).toBeNull();
});

test('canceling a different posting route cannot clear a private task', async ({ page }) => {
  const ref = await privatePreview(page);
  await page.evaluate(() => saveSession('intake-test-only', { id: 501, name: 'Intake Tester', role: 'employer' }));
  await page.goto('/#/post-job?template=website_qa');
  await page.getByRole('button', { name: 'Cancel', exact: true }).click();
  await page.goto('/#/post-job?draft_ref=' + ref);
  await expect(page.locator('#job-title')).toHaveValue('PrivateCanary', { timeout: 900 });
});

test('an open signed-in post form expires its saved copy only once without destroying edits', async ({ page }) => {
  await page.clock.install();
  const ref = await privatePreview(page);
  await page.evaluate(() => saveSession('intake-test-only', { id: 501, name: 'Intake Tester', role: 'employer' }));
  await page.goto('/#/post-job?draft_ref=' + ref);
  await page.locator('#job-title').fill('Buyer edit');
  await page.clock.fastForward('31:00');
  expect(await page.locator('#toasts').getByText(/draft expired/).count()).toBe(1);
  await expect(page.locator('#job-title')).toHaveValue('Buyer edit');
  expect(await page.evaluate(() => sessionStorage.getItem('ghh_guided_task_draft'))).toBeNull();
});

test('signing out discards the private task before another person can recover it', async ({ page }) => {
  const ref = await privatePreview(page);
  await page.evaluate(() => saveSession('intake-test-only', { id: 501, name: 'Intake Tester', role: 'employer' }));
  await page.goto('/#/services');
  await expect(page.locator('.lp-nav-actions .btn-primary')).toHaveAttribute('href', '#/post-job');
  await page.goto('/#/post-job?draft_ref=' + ref);
  await expect(page.locator('#job-title')).toHaveValue('PrivateCanary');
  await page.evaluate(() => {
    const original = api;
    api = (path, options) => path === '/auth/logout' ? Promise.resolve({}) : original(path, options);
    logout();
  });
  await expect(page.locator('#guided-task-need')).toHaveValue('');
  expect(await page.evaluate(() => sessionStorage.getItem('ghh_guided_task_draft'))).toBeNull();
  await expect(page.getByRole('button', { name: 'Recover draft' })).toHaveCount(0);
});
