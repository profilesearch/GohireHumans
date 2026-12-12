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

  test('fee comparison sends readers to the buyer total on Pricing', async ({ page }) => {
    await openCanonical(page, feeGuide);
    await contextualLink(page.locator('article .prose'), '/pricing.html', /buyer total/i);
    await openCanonical(page, '/pricing.html');
    await expect(page.locator('main')).toContainText('processing charge');
  });
});
