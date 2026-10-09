const { test, expect } = require('@playwright/test');

// No analytics, fonts or API requests can leave the local test server.
let errors;
test.beforeEach(async ({ page }) => {
  errors = [];
  page.on('pageerror', e => errors.push(e.message));
  await page.addInitScript(() => {
    window.demoEvents = [];
    window.gtag = (...args) => window.demoEvents.push(args);
    window.GOHIREHUMANS_API_URL = '/__demos-test-api';
  });
  await page.route('**/*', route => {
    const url = new URL(route.request().url());
    if (!['127.0.0.1', 'localhost'].includes(url.hostname)) return route.abort();
    if (url.pathname === '/config.js') return route.fulfill({ contentType: 'application/javascript', body: '' });
    if (url.pathname.startsWith('/__demos-test-api')) return route.fulfill({ contentType: 'application/json', body: '{"services":[],"categories":[],"jobs":[]}' });
    return route.continue();
  });
});
test.afterEach(() => expect(errors).toEqual([]));

const state = (page, name) => page.evaluate(n => window.productDemosState().find(c => c.name === n), name);
const events = page => page.evaluate(() => window.demoEvents.filter(a => a[1] === 'product_demo_view').map(a => a[2]));
const PAGES = [
  ['/', ['hire']],
  ['/how-it-works.html', ['hire', 'earn']],
  ['/earn/get-paid-for-human-tasks.html', ['earn']],
];
for (const [path, names] of PAGES) {
  test(`native demos have descriptions and controls on ${path}`, async ({ page }) => {
    await page.goto(path);
    const demos = page.locator('.ghh-demo');
    await expect(demos).toHaveCount(names.length);
    await expect(page.locator('.ghh-clip')).toHaveCount(0);
    for (let i = 0; i < names.length; i++) {
      const demo = demos.nth(i);
      await expect(demo).toHaveAttribute('data-demo', names[i]);
      await expect(demo.locator('.ghh-demo-caption')).toContainText('Illustrative example.');
      await expect(demo.locator('.ghh-demo-description')).toContainText('Animated walkthrough');
      await expect(demo.locator('.ghh-demo-panel')).toHaveAttribute('aria-hidden', 'true');
      await expect(demo.locator('.ghh-demo-toggle')).toHaveAttribute('aria-label', /animation: how (hiring|earning) works/);
    }
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1)).toBe(true);
  });
}

const STEP_OF = {
  hire: { describe: 1, post: 1, applicants: 2, fees: 2, approve: 3 },
  earn: { payouts: 1, browse: 2, apply: 2, deliver: 3, paid: 3 },
};
for (const [name, start2, start3, loop] of [['hire', 11.5, 23, 31], ['earn', 6, 19.5, 35]]) {
  test(`${name} starts in step 1 only at 40% visibility, then follows the three steps`, async ({ page }) => {
    await page.clock.install();
    await page.goto('/how-it-works.html');
    const demo = page.locator(`.ghh-demo[data-demo="${name}"]`);
    await page.clock.runFor(2000);
    expect(await state(page, name)).toMatchObject({ time: 0, step: 1, running: false, frames: 0 });
    expect(await events(page)).toEqual([]);
    // Less than 40% of the whole row is visible, even though it intersects.
    await demo.evaluate(el => window.scrollTo({ top: el.getBoundingClientRect().top + scrollY - innerHeight + el.offsetHeight * .25, behavior: 'instant' }));
    await page.waitForTimeout(100);
    expect(await state(page, name)).toMatchObject({ time: 0, running: false });
    await demo.scrollIntoViewIfNeeded();
    await expect.poll(() => state(page, name)).toMatchObject({ step: 1, running: true });
    expect((await state(page, name)).time).toBeLessThan(1);
    await page.clock.runFor(start2 * 1000 + 100);
    expect((await state(page, name)).step).toBe(2);
    await page.clock.runFor((start3 - start2) * 1000);
    expect((await state(page, name)).step).toBe(3);
    expect(await events(page)).toEqual([{ demo: name }]);
    await page.clock.runFor((loop - start3) * 1000);
    expect((await state(page, name)).step).toBe(1);
    expect(await events(page)).toEqual([{ demo: name }]);
  });
}

test('reduced motion shows the full fee table or paid notification without any animation frame or event', async ({ page }) => {
  await page.clock.install();
  await page.emulateMedia({ reducedMotion: 'reduce' });
  await page.goto('/how-it-works.html');
  const hire = page.locator('.ghh-demo[data-demo="hire"]');
  await hire.scrollIntoViewIfNeeded();
  await page.clock.runFor(5000);
  expect(await state(page, 'hire')).toMatchObject({ step: 2, state: 'fees', running: false, frames: 0 });
  for (const amount of ['$60.00', '$0.60', '$1.80', '$62.40']) await expect(hire.locator('.fee-breakdown')).toContainText(amount);
  expect(await hire.locator('.fee-breakdown > div').evaluateAll(rows => rows.every(row => getComputedStyle(row).opacity === '1'))).toBe(true);
  await expect(hire.locator('.ghh-demo-toggle')).toBeHidden();
  const earn = page.locator('.ghh-demo[data-demo="earn"]');
  await earn.scrollIntoViewIfNeeded();
  await page.clock.runFor(5000);
  expect(await state(page, 'earn')).toMatchObject({ step: 3, state: 'paid', running: false, frames: 0 });
  await expect(earn.locator('.notif-item-title').first()).toHaveText('Order completed — payment released!');
  await expect(earn.locator('.ghh-demo-description')).toContainText('after the buyer approves it');
  expect(await events(page)).toEqual([]);
});

test('homepage SPA disposes detached demos and rebuilds once without duplicating the view event', async ({ page }) => {
  await page.goto('/');
  const demo = page.locator('.ghh-demo[data-demo="hire"]');
  await demo.scrollIntoViewIfNeeded();
  await expect.poll(() => state(page, 'hire')).toMatchObject({ running: true });
  await expect.poll(() => events(page)).toEqual([{ demo: 'hire' }]);
  await page.evaluate(() => { window.firstDemo = document.querySelector('.ghh-demo'); location.hash = '#/services'; });
  await expect(page.locator('.ghh-demo')).toHaveCount(0);
  await expect.poll(() => page.evaluate(() => window.productDemosState().length)).toBe(0);
  expect(await page.evaluate(() => [window.firstDemo.isConnected, window.firstDemo.getAttribute('data-demo-running')])).toEqual([false, 'false']);
  await page.evaluate(() => { location.hash = '#/'; });
  await expect(demo).toHaveCount(1);
  expect(await page.evaluate(() => document.querySelector('.ghh-demo') !== window.firstDemo)).toBe(true);
  await expect(demo.locator('.ghh-demo-toggle')).toHaveCount(1);
  await demo.scrollIntoViewIfNeeded();
  await expect.poll(() => state(page, 'hire')).toMatchObject({ running: true });
  expect(await events(page)).toEqual([{ demo: 'hire' }]);
  expect(await page.evaluate(() => window.productDemosState().length)).toBe(1);
});

for (const [name, loop] of [['hire', 31], ['earn', 35]]) {
  test(`${name}: step copy matches the panel and every panel holds long enough to read`, async ({ page }) => {
    await page.clock.install();
    await page.goto('/how-it-works.html');
    const demo = page.locator(`.ghh-demo[data-demo="${name}"]`);
    await demo.scrollIntoViewIfNeeded();
    await expect.poll(() => state(page, name)).toMatchObject({ running: true });
    const samples = [];
    for (let i = 0; i < loop * 4; i++) {
      samples.push(await demo.evaluate(el => ({
        copy: Array.from(el.querySelectorAll('.ghh-demo-say')).map(n => getComputedStyle(n).opacity),
        scenes: Array.from(el.querySelectorAll('.ghh-demo-scene')).map(n => getComputedStyle(n).opacity),
        state: window.productDemosState().find(c => c.name === el.getAttribute('data-demo')).state,
      })));
      await page.clock.runFor(250);
    }
    for (const s of samples) {
      const shownCopy = s.copy.findIndex(o => o === '1');
      const shownScene = s.scenes.findIndex(o => o === '1');
      // Mid-fade samples show nothing fully; settled ones must agree.
      if (shownCopy >= 0 && shownScene >= 0) expect(shownCopy + 1).toBe(STEP_OF[name][s.state]);
    }
    const sceneCount = samples[0].scenes.length;
    for (let j = 0; j < sceneCount; j++) {
      let best = 0, run = 0;
      for (const s of samples) { run = s.scenes[j] === '1' ? run + 1 : 0; best = Math.max(best, run); }
      expect(best * 0.25, `${name} scene ${j} settled seconds`).toBeGreaterThanOrEqual(2.5);
    }
  });
}

test('the posted result remains fully settled for at least 1.5 seconds before applicants replace it', async ({ page }) => {
  await page.clock.install();
  await page.goto('/how-it-works.html');
  const demo = page.locator('.ghh-demo[data-demo="hire"]');
  await demo.scrollIntoViewIfNeeded();
  await expect.poll(() => state(page, 'hire')).toMatchObject({ running: true });
  // The installed clock also flows in real time, so measure from the demo's own time.
  await page.clock.runFor(Math.round((9.45 - (await state(page, 'hire')).time) * 1000));
  const scene = demo.locator('.ghh-demo-scene').nth(1);
  const toast = scene.locator('.toast');
  const t0 = (await state(page, 'hire')).time;
  expect(await scene.evaluate(el => getComputedStyle(el).opacity)).toBe('1');
  expect(await toast.evaluate(el => getComputedStyle(el).opacity)).toBe('1');
  await page.clock.runFor(1500);
  expect((await state(page, 'hire')).time - t0).toBeGreaterThanOrEqual(1.5);
  expect(await scene.evaluate(el => getComputedStyle(el).opacity)).toBe('1');
  expect(await toast.evaluate(el => getComputedStyle(el).opacity)).toBe('1');
});

test('pause survives time, scrolling and preference changes; play resumes from the held state', async ({ page }) => {
  await page.clock.install();
  await page.goto('/how-it-works.html');
  const demo = page.locator('.ghh-demo[data-demo="hire"]');
  await demo.scrollIntoViewIfNeeded();
  await expect.poll(() => state(page, 'hire')).toMatchObject({ running: true });
  await page.clock.runFor(4000);
  await demo.locator('.ghh-demo-toggle').click();
  const held = await state(page, 'hire');
  expect(held.running).toBe(false);
  await page.clock.runFor(10000);
  expect(await state(page, 'hire')).toEqual(held);
  await page.evaluate(() => window.scrollTo({ top: 0, behavior: 'instant' }));
  await page.waitForTimeout(100);
  await demo.scrollIntoViewIfNeeded();
  await page.waitForTimeout(100);
  expect((await state(page, 'hire')).time).toBe(held.time);
  expect((await state(page, 'hire')).running).toBe(false);
  await page.emulateMedia({ reducedMotion: 'reduce' });
  await expect(demo.locator('.ghh-demo-toggle')).toBeHidden();
  await page.emulateMedia({ reducedMotion: 'no-preference' });
  await expect(demo.locator('.ghh-demo-toggle')).toBeVisible();
  expect((await state(page, 'hire')).running).toBe(false);
  await demo.locator('.ghh-demo-toggle').click();
  await page.clock.runFor(1000);
  expect((await state(page, 'hire')).time).toBeGreaterThan(held.time + .8);
});

test('off-screen demos stop requesting frames and resume without skipping time', async ({ page }) => {
  await page.clock.install();
  await page.goto('/earn/get-paid-for-human-tasks.html');
  const demo = page.locator('.ghh-demo');
  await demo.scrollIntoViewIfNeeded();
  await expect.poll(() => state(page, 'earn')).toMatchObject({ running: true });
  await page.clock.runFor(3000);
  await page.evaluate(() => window.scrollTo({ top: 0, behavior: 'instant' }));
  await expect.poll(() => state(page, 'earn')).toMatchObject({ running: false, visible: false });
  const held = await state(page, 'earn');
  await page.clock.runFor(10000);
  expect(await state(page, 'earn')).toEqual(held);
  await demo.scrollIntoViewIfNeeded();
  await expect.poll(() => state(page, 'earn')).toMatchObject({ running: true });
  await page.clock.runFor(1000);
  expect((await state(page, 'earn')).time).toBeGreaterThan(held.time + .8);
  expect((await state(page, 'earn')).time).toBeLessThan(held.time + 2);
});

test('a live reduced-motion change cancels frames, shows a still and then resumes the saved time', async ({ page }) => {
  await page.clock.install();
  await page.goto('/earn/get-paid-for-human-tasks.html');
  const demo = page.locator('.ghh-demo');
  await demo.scrollIntoViewIfNeeded();
  await expect.poll(() => state(page, 'earn')).toMatchObject({ running: true });
  await page.clock.runFor(3000);
  await page.emulateMedia({ reducedMotion: 'reduce' });
  await expect.poll(() => state(page, 'earn')).toMatchObject({ running: false, step: 3, state: 'paid' });
  const held = await state(page, 'earn');
  await page.clock.runFor(10000);
  expect(await state(page, 'earn')).toEqual(held);
  await page.emulateMedia({ reducedMotion: 'no-preference' });
  await expect.poll(() => state(page, 'earn')).toMatchObject({ running: true });
  await page.clock.runFor(1000);
  expect((await state(page, 'earn')).time).toBeGreaterThan(held.time + .8);
  expect(await events(page)).toEqual([{ demo: 'earn' }]);
});

test('without IntersectionObserver the meaningful still replaces an unusable play control', async ({ page }) => {
  await page.addInitScript(() => { delete window.IntersectionObserver; });
  await page.goto('/how-it-works.html');
  expect(await state(page, 'hire')).toMatchObject({ state: 'fees', step: 2, running: false, frames: 0 });
  expect(await state(page, 'earn')).toMatchObject({ state: 'paid', step: 3, running: false, frames: 0 });
  await expect(page.locator('.ghh-demo-toggle').first()).toBeHidden();
  expect(await events(page)).toEqual([]);
});

test('unknown and inherited demo names build nothing; repeated init is idempotent', async ({ page }) => {
  await page.goto('/how-it-works.html');
  await page.evaluate(() => {
    for (const name of ['../../evil', 'constructor', 'toString', '__proto__']) {
      const node = document.createElement('div');
      node.className = 'ghh-demo bogus';
      node.setAttribute('data-demo', name);
      document.body.appendChild(node);
    }
    window.initProductDemos();
    window.initProductDemos();
  });
  await expect(page.locator('.bogus > *')).toHaveCount(0);
  await expect(page.locator('.ghh-demo-toggle')).toHaveCount(2);
  expect(await page.evaluate(() => window.productDemosState().length)).toBe(2);
  await expect(page.locator('link[href="/product-demos.css"]')).toHaveCount(1);
});

test('390px layouts keep the copy above a full-width legible panel on every placement', async ({ page }) => {
  await page.setViewportSize({ width: 390, height: 844 });
  await page.emulateMedia({ reducedMotion: 'reduce' });
  for (const [path] of PAGES) {
    await page.goto(path);
    for (const demo of await page.locator('.ghh-demo').all()) {
      const copy = await demo.locator('.ghh-demo-copy').boundingBox();
      const panel = await demo.locator('.ghh-demo-panel').boundingBox();
      const box = await demo.boundingBox();
      expect(copy.y + copy.height).toBeLessThan(panel.y);
      expect(Math.abs(box.width - panel.width)).toBeLessThan(1);
      expect(await demo.locator('.ghh-demo-panel').evaluate(el => Array.from(el.querySelectorAll('*')).filter(n => n.children.length === 0 && n.textContent.trim()).every(n => parseFloat(getComputedStyle(n).fontSize) >= 12))).toBe(true);
    }
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth + 1)).toBe(true);
  }
});
