import { expect, test } from '@playwright/test';
import { assertWcag21AA, attachZeroErrorGuard, signInAs } from './fixtures/cockpit-auth';

test.describe('Connected Workflows Directory Tree & Run-to-Run Navigation', () => {
  test('renders connected workflow directories, toggles collapse/expand, and navigates parent-child runs', async ({
    page,
  }) => {
    const errors = attachZeroErrorGuard(page);
    await signInAs(page, 'admin');

    // 1. Catalog Directory/File Tree on /workflows (collapsed by default for both HESDB & Meter)
    await page.goto('/workflows');
    const dirBtn = page.getByRole('button', { name: /Instantaneous Profile Read \(Meter\)/i });
    const hesdbDirBtn = page.getByRole('button', { name: /Instantaneous Profile Read \(HESDB\)/i });
    await expect(dirBtn).toBeVisible();
    await expect(hesdbDirBtn).toBeVisible();
    await expect(dirBtn).toHaveAttribute('aria-expanded', 'false');
    await expect(hesdbDirBtn).toHaveAttribute('aria-expanded', 'false');
    await assertWcag21AA(page, '/workflows (connected directory tree collapsed)');

    // Expand, verify steps, collapse, and re-expand directory
    await dirBtn.click();
    await expect(dirBtn).toHaveAttribute('aria-expanded', 'true');
    await expect(page.getByText('Send Command to HES').first()).toBeVisible();
    await expect(page.getByText('Receive Data from HES').first()).toBeVisible();
    await assertWcag21AA(page, '/workflows (connected directory tree expanded)');

    await dirBtn.click();
    await expect(dirBtn).toHaveAttribute('aria-expanded', 'false');
    await dirBtn.click();
    await expect(dirBtn).toHaveAttribute('aria-expanded', 'true');

    // 2. Drill into Step 1 definition ("Send Command to HES") and open a live connected run if present
    await page.getByText('Send Command to HES').first().click();
    await expect(page.getByRole('main')).toBeVisible();
    const firstRunRow = page.locator('tbody tr').first();
    if (await firstRunRow.isVisible({ timeout: 5_000 }).catch(() => false)) {
      await firstRunRow.click();
      await expect(page.getByRole('tab', { name: /^Pipeline$/i })).toBeVisible();
      await assertWcag21AA(page, '/workflows/$id (parent run default Pipeline tab)');

      const linkedRunsTab = page.getByRole('tab', { name: /^Linked Runs/i });
      if (await linkedRunsTab.isVisible({ timeout: 5_000 }).catch(() => false)) {
        await linkedRunsTab.click();
        const linkedSection = page.getByRole('region', { name: /Linked workflow runs/i });
        await expect(linkedSection).toBeVisible();
        await assertWcag21AA(page, '/workflows/$id (parent run Linked Runs tab)');
        const firstLinkedRow = linkedSection.locator('tbody tr').first();
        if (await firstLinkedRow.isVisible().catch(() => false)) {
          await firstLinkedRow.click();
          await expect(page.getByRole('button', { name: /^Parent:/i })).toBeVisible({
            timeout: 10_000,
          });
          await assertWcag21AA(page, '/workflows/$id (child callback run Pipeline tab)');
          await page.getByRole('tab', { name: /^Linked Runs/i }).click();
          await expect(
            page.getByRole('region', { name: /Linked workflow runs/i }).getByText('Parent'),
          ).toBeVisible({ timeout: 10_000 });
          await assertWcag21AA(page, '/workflows/$id (child callback run Linked Runs tab)');
        }
      }
    }

    errors.assertClean();
  });
});
