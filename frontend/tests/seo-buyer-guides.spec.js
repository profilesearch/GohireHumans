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
