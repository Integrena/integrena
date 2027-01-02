import { expect, test } from '@playwright/test';
import { assertWcag21AA, attachZeroErrorGuard, signInAs } from './fixtures/cockpit-auth';

test.describe('Operations Cockpit Live E2E & WCAG 2.1 AA Certification', () => {
  test('admin traverses Overview, Connections, Workflows, Lineage (<2s), Quarantine & Notifications', async ({
    page,
  }) => {
    const errors = attachZeroErrorGuard(page);
    await signInAs(page, 'admin');

    // 1. Operations Overview
    await expect(page.getByRole('main')).toBeVisible();
    await assertWcag21AA(page, '/ (Overview)');

    // 2. Connections (live seeded GridTwin connectors)
    await page.goto('/connections');
    await expect(page.getByText(/SAP IS-U|gridtwin-sap-isu/i).first()).toBeVisible();
    await assertWcag21AA(page, '/connections');

    // 3. Dedicated Workflows Catalog (CQRS index)
    await page.goto('/workflows');
    await expect(page.getByRole('main')).toBeVisible();
    await expect(page.getByText(/Workflow/i).first()).toBeVisible();
    await assertWcag21AA(page, '/workflows');

    // 4. Customer Support Lineage Search (<2s SLA)
    await page.goto('/lineage');
    const searchInput = page.getByRole('searchbox').or(page.getByPlaceholder(/search|meter|trace/i)).first();
    await expect(searchInput).toBeVisible();
    const t0 = Date.now();
    await searchInput.fill('LG-4200001');
    await searchInput.press('Enter');
    await expect(page.getByText(/LG-4200001/i).first()).toBeVisible();
    const lineageMs = Date.now() - t0;
    expect(lineageMs, `Lineage UI search took ${lineageMs}ms (>2000ms SLA)`).toBeLessThan(2000);
    await assertWcag21AA(page, '/lineage');

    // 5. Quarantine & Replay surface
    await page.goto('/quarantine');
    await expect(page.getByRole('main')).toBeVisible();
    await assertWcag21AA(page, '/quarantine');

    // 6. Notifications inbox
    await page.goto('/notifications');
    await expect(page.getByRole('main')).toBeVisible();
    await assertWcag21AA(page, '/notifications');

    errors.assertClean();
  });
});
