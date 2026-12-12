const { test, expect } = require('@playwright/test');

const feeGuide = '/blog/freelancers-switching-lower-fee-platforms.html';
const testers = '/hire/website-testers.html';
const findHelp = '/blog/how-to-find-human-workers-ai-tasks.html';
const writeBrief = '/blog/hire-human-for-ai-tasks.html';

test.beforeEach(async ({ page, baseURL }) => {
  await page.route('**/*', route => {
    const req = route.request();
    return new URL(req.url()).origin === baseURL && req.method() === 'GET'
      ? route.continue() : route.abort();
  });
});

async function openCanonical(page, path) {
  const response = await page.goto(path);
  expect(response.status()).toBe(200);
  expect(response.request().redirectedFrom()).toBeNull();
  await expect(page.locator('link[rel=canonical]')).toHaveAttribute('href', `https://www.gohirehumans.com${path}`);
  await expect(page.locator('main h1')).toBeVisible();
  expect(await page.locator('meta[name=robots][content*=noindex]')).toHaveCount(0);
}

async function contextualLink(scope, path, label) {
  const link = scope.locator(`a[href="${path}"]`).filter({ hasText: label });
  expect(await link.count(), path).toBe(1);
  await expect(link).toBeVisible();
  await expect(link).not.toHaveAttribute('rel', /nofollow/);
}

test.describe('Crawlable paths without scripts', () => {
  test.use({ javaScriptEnabled: false });

  test('tester hub connects distinct testing scopes to a sample report and template', async ({ page }) => {
    await openCanonical(page, testers);
    const guide = page.locator('main .prose');
    const scopes = [
      ['/use-cases/hire-human-to-test-signup-flow.html', /signup flow/i],
      ['/use-cases/hire-someone-to-test-my-website.html', /whole site/i],
      ['/use-cases/website-qa-task.html', /QA task template/i],
    ];
    for (const [path, label] of scopes) await contextualLink(guide, path, label);
    const samples = '/examples/sample-deliverables.html';
    await contextualLink(guide, samples, /sample website QA report/i);
    for (const [path] of scopes) {
      await openCanonical(page, path);
      await contextualLink(page.locator('main'), testers, /hire website testers/i);
    }
    await openCanonical(page, samples);
    const example = page.locator('main .card').filter({ hasText: /sample website QA report/i });
    await contextualLink(example, '/#/post-job?template=website_qa', /website QA/i);
  });

  test('finding help: compare service scopes and check provider evidence before hiring', async ({ page }) => {
    await openCanonical(page, findHelp);
    const article = page.locator('article .prose');
    await contextualLink(article, '/services.html', /service examples/i);
    await contextualLink(article, '/trust-safety.html', /profile evidence/i);
    await contextualLink(article, '/examples/sample-deliverables.html', /sample phone/i);
    await contextualLink(article, '/#/post-job?template=local_verification', /draft a phone check/i);
    await contextualLink(article, writeBrief, /write a brief/i);
    await openCanonical(page, '/trust-safety.html');
    await expect(page.locator('main')).toContainText(/evidence/i);
    await openCanonical(page, '/services.html');
    await expect(page.locator('main')).toContainText(/accepting orders/i);
    await contextualLink(page.locator('main'), '/how-it-works.html', /review applicants/i);
  });

  test('writing a brief: specify evidence and timing, then review hiring steps', async ({ page }) => {
    await openCanonical(page, writeBrief);
    const article = page.locator('article .prose');
    await contextualLink(article, '/how-it-works.html', /posting to approval/i);
    await contextualLink(article, '/pricing.html', /buyer total/i);
    await contextualLink(article, '/examples/sample-deliverables.html', /sample AI-output/i);
    await contextualLink(article, '/#/post-job?template=ai_review', /draft an AI review/i);
    await contextualLink(article, findHelp, /find human help/i);
    await expect(article).toContainText(/within 48 hours/i);
    await openCanonical(page, '/how-it-works.html');
    await expect(page.locator('main')).toContainText(/review applicants/i);
  });

  test('fee comparison sends readers to the buyer total on Pricing', async ({ page }) => {
    await openCanonical(page, feeGuide);
    await contextualLink(page.locator('article .prose'), '/pricing.html', /buyer total/i);
    await openCanonical(page, '/pricing.html');
    await expect(page.locator('main')).toContainText('processing charge');
  });
});

for (const [path, entry, template, scope, proof] of [
  [findHelp, 'find_help', 'local_verification', 'Opening hours', /call log/i],
  [writeBrief, 'write_brief', 'ai_review', 'Three claims', /source link/i],
]) {
  test(`${entry}: only a scoped, timed draft counts, once and without personal data`, async ({ page }) => {
    const writes = [];
    page.on('request', r => { if (r.method() !== 'GET') writes.push(r.method()); });
    await page.addInitScript(() => {
      window.guideEvents = [];
      window.gtag = (kind, ...args) => { if (kind === 'event') window.guideEvents.push(args); };
    });
    await page.goto(path + '?q=private-example');
    const events = () => page.evaluate(() => window.guideEvents);
    const cta = page.locator(`article a[href^="/#/post-job?template=${template}"]`);
    const editor = page.getByText('Customize this example', { exact: true });
    expect(await editor.count()).toBe(1);
    await editor.click();
    // The disclosure body spacing must not become padding on native controls.
    expect(await page.locator('article select').evaluateAll(controls => controls.every(el => {
      const style = getComputedStyle(el);
      return parseFloat(style.paddingLeft) > 0 && style.paddingTop === style.paddingBottom;
    }))).toBe(true);
    await page.getByLabel('Scope', { exact: true }).selectOption({ label: scope });
    expect(await events()).toEqual([]);
    const timing = page.getByLabel('Deliver after hiring');
    await timing.selectOption({ label: 'Within 48 hours' });
    const preview = page.locator('article output');
    await expect(preview).toContainText(proof);
    await expect(preview).toContainText(/within 48 hours/i);
    await timing.selectOption({ label: 'Within 72 hours' });
    await expect(preview).toContainText(/within 72 hours/i);
    const href = await cta.getAttribute('href');
    const fields = new URLSearchParams(href.split('?')[1]);
    expect(fields.get('draft_description')).toBe(await preview.innerText());
    expect(fields.get('template')).toBe(template);
    expect(href).not.toMatch(/private-example|utm_/);
    expect(await events()).toEqual([['guide_draft_qualified', { guide_entry: entry, template }]]);
    await cta.evaluate(link => link.addEventListener('click', e => e.preventDefault()));
    await cta.click();
    expect((await events()).slice(1)).toEqual([['post_task_cta_click', { guide_entry: entry, template }]]);
    await timing.selectOption({ index: 0 });
    await expect(cta).toHaveAttribute('href', `/#/post-job?template=${template}`);
    await timing.selectOption({ label: 'Within 72 hours' });
    expect((await events()).length).toBe(2);

    // Exercise the actual hand-off with a local employer fixture; no sign-in or POST.
    await page.addInitScript(() => {
      window.GOHIREHUMANS_API_URL = '/__guide-api';
      sessionStorage.setItem('ghh_token', 'guide-fixture-only');
      localStorage.setItem('ghh_user', JSON.stringify({ id: 602, name: 'Guide tester', role: 'employer' }));
    });
    await page.route('**/config.js', r => r.fulfill({ contentType: 'application/javascript', body: '' }));
    await page.route('**/__guide-api/**', r => r.fulfill({ json: { categories: ['phone_call', 'expert_review'] } }));
    await page.goto(href);
    const description = page.locator('textarea[name="description"]');
    await expect(description).toBeEditable();
    await expect(description).toHaveValue(fields.get('draft_description'));
    await expect(page.locator('select[name="category"]')).toHaveValue(entry === 'find_help' ? 'phone_call' : 'expert_review');
    expect(writes).toEqual([]);
  });
}
