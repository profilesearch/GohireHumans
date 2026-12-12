const { test, expect } = require('@playwright/test');

test.beforeEach(async ({ page }) => {
  await page.route('**/*', route => {
    const req = route.request();
    if (req.method() === 'GET' && new URL(req.url()).hostname === '127.0.0.1') return route.continue();
    return route.fulfill({ status: 204, body: '' });
  });
});

test('pricing gives a crawlable worked example before actions and links to rounding details', async ({ page }) => {
  const response = await page.goto('/pricing.html');
  expect(response.status()).toBe(200);
  expect(response.request().redirectedFrom()).toBeNull();
  await expect(page.locator('link[rel="canonical"]')).toHaveAttribute('href', 'https://www.gohirehumans.com/pricing.html');
  const example = page.locator('.pub-hero-lead + #fee-example');
  await expect(example).toHaveCount(1);
  await expect(example).toContainText('Worker payout: $25');
  await expect(example).toContainText('$0.25 platform + $0.75 processing');
  await expect(example).toContainText('Buyer total: $26');
  const box = await example.boundingBox();
  expect(box.y + box.height).toBeLessThanOrEqual(page.viewportSize().height);
  expect(box.y).toBeLessThan((await page.locator('.pub-hero-actions').boundingBox()).y);
  await example.getByRole('link', { name: /fee details/i }).click();
  await expect(page).toHaveURL(/pricing\.html#fee-heading$/);
  await expect(page.locator('#fee-heading')).toBeInViewport();
  const rows = page.locator('section[aria-labelledby="fee-heading"] tbody tr');
  await expect(rows).toHaveCount(2);
  for (const [i, amounts] of [['$25.50', '$0.26', '$0.77', '$26.53'], ['$0.01', '$0.01', '$0.01', '$0.03']].entries()) {
    await expect(rows.nth(i).locator('th, td')).toHaveText(amounts);
  }
});
