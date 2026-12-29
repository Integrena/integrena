import { expect, test } from '@playwright/test';
import { assertWcag21AA, attachZeroErrorGuard, signInAs } from './fixtures/cockpit-auth';

test.describe('OIDC Authentication & 4-Layer RBAC UI Guardrails', () => {
  test('unauthenticated visitor lands on fail-closed email sign-in screen', async ({ page }) => {
    const errors = attachZeroErrorGuard(page);
    await page.goto('/');
    await expect(page.getByRole('heading', { name: 'Sign in to Integrena' })).toBeVisible();
    await expect(page.getByLabel('Work email')).toBeVisible();
    await assertWcag21AA(page, 'Sign-in Screen');
    errors.assertClean();
  });

  test('viewer role logs in via Keycloak OIDC and cannot see Audit Log nav item', async ({
    page,
  }) => {
    const errors = attachZeroErrorGuard(page);
    await signInAs(page, 'viewer');

    const nav = page.getByRole('navigation', { name: 'Operations Navigation' });
    await expect(nav.getByText('Workflows')).toBeVisible();
    await expect(nav.getByText('Audit Log')).toHaveCount(0);
    errors.assertClean();
  });

  test('admin role logs in via Keycloak OIDC and accesses Audit Log', async ({ page }) => {
    const errors = attachZeroErrorGuard(page);
    await signInAs(page, 'admin');

    const nav = page.getByRole('navigation', { name: 'Operations Navigation' });
    await expect(nav.getByText('Audit Log')).toBeVisible();
    await nav.getByText('Audit Log').click();
    await expect(page).toHaveURL(/\/audit-log/);
    await assertWcag21AA(page, '/audit-log');
    errors.assertClean();
  });
});
