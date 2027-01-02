import AxeBuilder from '@axe-core/playwright';
import { expect, type Page } from '@playwright/test';

export type CockpitRole = 'admin' | 'operator' | 'viewer';

const ROLE_EMAILS: Record<CockpitRole, string> = {
  admin: 'admin@utility.local',
  operator: 'operator@utility.local',
  viewer: 'viewer@utility.local',
};

const DEFAULT_PASSWORD = process.env.INTEGRENA_E2E_PASSWORD ?? 'integrena123';

export interface ZeroErrorTracker {
  readonly consoleErrors: string[];
  readonly pageErrors: string[];
  readonly failedApiResponses: string[];
  assertClean: () => void;
}

/**
 * Attaches listeners asserting zero browser console errors, zero uncaught page errors,
 * and zero 5xx API failures across every E2E journey.
 */
export function attachZeroErrorGuard(page: Page): ZeroErrorTracker {
  const consoleErrors: string[] = [];
  const pageErrors: string[] = [];
  const failedApiResponses: string[] = [];

  page.on('console', (msg) => {
    if (msg.type() === 'error') {
      consoleErrors.push(msg.text());
    }
  });
  page.on('pageerror', (err) => {
    pageErrors.push(err.message);
  });
  page.on('response', (resp) => {
    const url = resp.url();
    if (url.includes('/api/v1/') && resp.status() >= 500) {
      failedApiResponses.push(`${resp.status()} ${url}`);
    }
  });

  return {
    consoleErrors,
    pageErrors,
    failedApiResponses,
    assertClean: () => {
      expect(consoleErrors, `Unexpected console errors: ${consoleErrors.join('; ')}`).toEqual([]);
      expect(pageErrors, `Unexpected page errors: ${pageErrors.join('; ')}`).toEqual([]);
      expect(
        failedApiResponses,
        `Unexpected 5xx API responses: ${failedApiResponses.join('; ')}`,
      ).toEqual([]);
    },
  };
}

/**
 * Completes the real email-first OIDC Authorization Code + PKCE flow against Keycloak.
 */
export async function signInAs(page: Page, role: CockpitRole): Promise<void> {
  const email = ROLE_EMAILS[role];
  await page.goto('/');

  const emailInput = page.getByLabel('Work email');
  const alreadySignedIn = await page
    .getByRole('navigation', { name: 'Operations Navigation' })
    .isVisible()
    .catch(() => false);
  if (alreadySignedIn) {
    return;
  }

  await expect(emailInput).toBeVisible();
  await emailInput.fill(email);
  await page.getByRole('button', { name: 'Continue' }).click();

  // Keycloak login screen (username may be prefilled via login_hint)
  await page.waitForURL(/realms\/integrena\/protocol\/openid-connect\/auth/);
  const usernameField = page.locator('#username');
  if (await usernameField.isVisible()) {
    const current = await usernameField.inputValue();
    if (!current.trim()) {
      await usernameField.fill(email);
    }
  }
  await page.locator('#password').fill(DEFAULT_PASSWORD);
  await page.locator('#kc-login').click();

  await expect(page.getByRole('navigation', { name: 'Operations Navigation' })).toBeVisible();
}

/**
 * Enforces WCAG 2.1 Level AA automated accessibility with zero critical or serious violations.
 */
export async function assertWcag21AA(page: Page, routeLabel: string): Promise<void> {
  const results = await new AxeBuilder({ page })
    .withTags(['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa'])
    .analyze();

  const blocking = results.violations.filter(
    (v) => v.impact === 'critical' || v.impact === 'serious',
  );
  const details = blocking
    .map((v) => `[${v.impact}] ${v.id}: ${v.help} (${v.nodes.length} node(s))`)
    .join('\n');
  expect(
    blocking,
    `WCAG 2.1 AA critical/serious violations on ${routeLabel}:\n${details}`,
  ).toEqual([]);
}
