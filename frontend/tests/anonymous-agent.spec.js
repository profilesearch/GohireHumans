const { test, expect } = require('@playwright/test');

for (const pageName of ['agent-onboarding', 'api-docs', 'ai-integration']) {
  test(`${pageName}: start with a public read, not credentials`, async ({ page, baseURL }, testInfo) => {
    const unexpected = [];
    await page.route('**/*', route => {
      const req = route.request();
      if (req.method() !== 'GET' || ['xhr', 'fetch'].includes(req.resourceType())) unexpected.push(req.url());
      return req.url().startsWith(baseURL + '/') ? route.continue() : route.abort();
    });
    await page.addInitScript(() => Object.defineProperty(navigator, 'clipboard', {
      value: { async writeText(text) {
        if (window.copied) throw new Error('denied');
        window.copied = text;
      } }
    }));
    await page.goto(`/${pageName}.html`);
    const demo = page.locator('.pub-hero');
    const copy = demo.getByRole('button', { name: 'Copy GET' });
    await expect(copy).toHaveCount(1, { timeout: 1200 });
    await expect(copy).toBeInViewport();
    await expect(demo).toContainText('services');
    for (const field of ['title', 'category', 'price']) await expect(demo).toContainText(field);
    await expect(demo.getByRole('link', { name: /MCP/ })).toHaveAttribute('href', /#mcp-server$/);
    await copy.press('Enter');
    await expect(demo.getByRole('status')).toContainText('Copied');
    expect(await page.evaluate(() => window.copied)).toBe(
      'curl -X GET "https://gohirehumans-production.up.railway.app/services?search=data+entry&page=1&per_page=5"');
    await copy.click();
    await expect(demo.getByRole('status')).toContainText('manually');
    await page.screenshot({ path: testInfo.outputPath('quickstart.png') });
    await page.setViewportSize({ width: 320, height: 640 });
    expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
    expect(unexpected).toEqual([]);
  });
}
