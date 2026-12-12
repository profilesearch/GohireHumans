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

test('the proof matrix is keyboard-scrollable on narrow screens', async ({ page }) => {
  await page.setViewportSize({ width: 320, height: 844 });
  await page.goto('/proof-packs.html');
  const matrix = page.locator('main .table-wrap');
  expect(await matrix.evaluate(node => node.tabIndex)).toBe(0);
  await matrix.focus();
  await expect(matrix).toBeFocused();
  await page.keyboard.press('ArrowRight');
  await expect.poll(() => matrix.evaluate(el => el.scrollLeft > 0 || el.clientWidth >= el.scrollWidth)).toBe(true);
});

// Payouts are editable draft defaults, never a purchase or an assurance of staffing.
const starters = [
  ['AI Output Verification', 'ai_review', '99', /AI-generated output/],
  ['Automation QA Sprint', 'automation_verification', '199', /automation outputs\/runs/],
  ['Clay/GTM QA Sprint', 'clay_gtm_qa', '199', /Clay\/GTM table/],
  ['Real-World Check', 'phone_fact_check', '79', /short call or verify the fact/],
];
const samples = [
  ['Sample website QA report', 'website_qa', '35', /website flow/],
  ['Sample AI-output review scorecard', 'ai_review', '99', /AI-generated output/],
  ['Sample lead research spreadsheet preview', 'lead_research', '50', /focused list of leads/],
  ['Sample phone/local verification report', 'local_verification', '25', /local or phone-based detail/],
];

for (const [path, selector, offers] of [
  ['/starter-offers.html', '.starter-offer-card', starters],
  ['/pricing.html', '[aria-labelledby="starter-packages-heading"] .feature-item', starters],
  ['/examples/sample-deliverables.html', 'main .card', samples],
  ['/proof-packs.html', 'main tbody tr', starters],
]) {
  test(`${path} distinguishes proposed payouts from checkout and preserves scope`, async ({ page }) => {
    const writes = [];
    page.on('request', req => {
      if (!['GET', 'OPTIONS', 'HEAD'].includes(req.method())) writes.push(req.method());
    });
    await page.route('**/categories', route => route.fulfill({
      json: { categories: ['testing', 'research', 'phone_call', 'expert_review'] },
    }));
    await page.goto('/');
    await page.evaluate(() => saveSession('fixture', { id: 501, name: 'Local buyer' }));
    await page.goto(path);
    const main = await page.locator('main').innerText();
    expect(main).not.toMatch(/recommended first order/i);
    expect(main).toMatch(/posting seeks applicants/i);
    expect(main).toMatch(/does not (?:book|reserve|hire) a worker/i);
    await expect(page.locator(selector)).toHaveCount(offers.length);
    for (const [name, template, amount, scope] of offers) {
      const card = page.locator(selector).filter({ hasText: name });
      await expect(card).toContainText(`Proposed payout: $${amount}`);
      if (path === '/proof-packs.html') continue; // Matrix, not a draft chooser.
      const link = card.locator('a[href*="?template="]');
      await expect(link).toHaveAttribute('href', `/#/post-job?template=${template}`);
      await link.click();
      await expect(page).toHaveURL(`/#/post-job?template=${template}`);
      await expect(page.locator('#job-title')).toBeVisible();
      const draft = await page.evaluate(key => getTaskDraftTemplate(key), template);
      expect(draft.description).toMatch(scope);
      await expect(page.locator('#job-title')).toHaveValue(draft.title);
      await expect(page.locator('#job-description')).toHaveValue(draft.description);
      await expect(page.locator('#job-category')).toHaveValue(draft.category);
      await expect(page.locator('#jobBudgetType')).toHaveValue('fixed');
      await expect(page.locator('#jobBudgetAmount')).toHaveValue(amount);
      await expect(page.locator('#jobBudgetAmount')).toBeEditable();
      await page.goto(path);
    }
    expect(writes).toEqual([]);
  });
}
