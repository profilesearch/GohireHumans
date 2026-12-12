const {test,expect}=require('@playwright/test');

test.beforeEach(async ({page}) => {
  await page.route('**/*', route => {
    const r = route.request();
    if (new URL(r.url()).hostname === '127.0.0.1') return route.continue();
    if (r.resourceType() === 'fetch' && r.method() === 'GET') return route.fulfill({json:{services:[],total:0, categories:[]}});
    return route.abort();
  });
});

test('guest header on a guide goes to the composer, not a login screen', async ({page}) => {
  await page.setViewportSize({width:390, height:844});
  await page.goto('/pricing.html');
  const start = page.locator('.lp-nav-actions .btn-primary');
  await start.focus();
  await page.keyboard.press('Enter');
  const task = page.locator('#guided-task-need');
  await expect(task).toBeFocused({timeout:3000});
  await expect(task).toBeInViewport();
  await expect(task).toHaveAccessibleName(/what|task|describe|need/i);
  await page.setViewportSize({width:390, height:410}); // compressed visual area during typing
  await page.keyboard.type('Check a sign-up form');
  await expect(task).toHaveValue('Check a sign-up form');
  expect(await page.evaluate(() => location.hash)).not.toMatch(/login|register/);
});

test('narrow sign-in keeps legible fields, accessible keyboard focus and reflow', async ({page}) => {
  await page.setViewportSize({width:320, height:660});
  await page.emulateMedia({reducedMotion:'reduce'});
  await page.goto('/#/login');
  const email = page.locator('input[type=email]').first();
  await expect(email).toBeVisible();
  await email.focus();
  await page.keyboard.press('Tab');
  const pass = page.locator('input[type=password]').first();
  await expect(pass).toBeFocused();
  await expect(pass).toHaveAccessibleName(/password/i);
  expect(await pass.evaluate(el => parseFloat(getComputedStyle(el).fontSize))).toBeGreaterThanOrEqual(16);
  expect(await pass.evaluate(el => el.getBoundingClientRect().height)).toBeGreaterThanOrEqual(44);
  expect(await pass.evaluate(el => getComputedStyle(el).outlineColor)).not.toBe('rgba(0, 0, 0, 0)');
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(320);
});
