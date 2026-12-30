const { test, expect } = require('@playwright/test');

// The offer is a promise to buyers: price, delivery, refund and "pay only after five people are ready" must all show.
for (const viewport of [{ width: 390, height: 844 }, { width: 1280, height: 900 }]) {
  test(`five-person test page states the whole offer at ${viewport.width}px`, async ({ page }) => {
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await page.setViewportSize(viewport);
    await page.route('**/*', route => {
      if (new URL(route.request().url()).hostname === '127.0.0.1') return route.continue();
      return route.fulfill({ status: 204, body: '' });
    });
    const response = await page.goto('/five-person-test.html');
    expect(response.status()).toBe(200);
    await expect(page.getByRole('heading', { level: 1 })).toHaveText('Five real people test it before your customers do.');
    const facts = page.locator('.pub-hero-facts');
    await expect(facts).toContainText('$249 in total for one product and five people');
    await expect(facts).toContainText('Three working days after payment and working access');
    await expect(facts).toContainText('You get the full $249 back');
    await expect(page.locator('#scope-card')).toContainText('You pay by card only after we have five people ready');
    await expect(page.locator('#scope-card')).toContainText('you pay nothing');
    await expect(page.getByText('Sample: made up, not a real customer')).toBeVisible();
    await expect(page.locator('#sample-report tbody tr')).toHaveCount(5);
    await expect(page.locator('main')).toContainText('no past customer results to show yet');
    await expect(page.locator('main')).toContainText('starting the working day after you\'ve paid');
    await expect(page.locator('main')).toContainText('yours to test');
    await expect(page.locator('main')).toContainText('Testers are everyday people from GoHireHumans or hired for your test.');
    const asks = page.getByRole('link', { name: 'Ask for a test' });
    await expect(asks).toHaveCount(2);
    for (const ask of await asks.all()) {
      await expect(ask).toHaveAttribute('href', /^mailto:gohirehumans\.operations@agentmail\.to\?subject=Five-person%20test&body=/);
    }
    // Nothing on the page may publish a task or take payment.
    await expect(page.locator('main a[href*="post-job"], main form')).toHaveCount(0);
    const overflow = await page.evaluate(() => document.documentElement.scrollWidth - document.documentElement.clientWidth);
    expect(overflow).toBeLessThanOrEqual(0);
    expect(errors).toEqual([]);
  });
}
