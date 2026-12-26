import { describe, expect, it } from 'vitest';
import {
  getCategoryBadgeClass,
  resolveCategoryTone,
  resolveWorkflowCategoryChip,
} from '../presentation/shared/category-badge';

describe('category-badge', () => {
  it('maps core workflow categories to distinct semantic pastel tones and short codes', () => {
    const sync = resolveWorkflowCategoryChip('CONNECTION_SYNC');
    const business = resolveWorkflowCategoryChip('BUSINESS');
    const system = resolveWorkflowCategoryChip('SYSTEM');
    const command = resolveWorkflowCategoryChip('COMMAND');
    const ingestion = resolveWorkflowCategoryChip('INGESTION');

    expect(sync.code).toBe('SYNC');
    expect(business.code).toBe('BIZ');
    expect(system.code).toBe('SYS');
    expect(command.code).toBe('CMD');
    expect(ingestion.code).toBe('ING');

    const distinctClasses = new Set([
      sync.className,
      business.className,
      system.className,
      command.className,
      ingestion.className,
    ]);
    expect(distinctClasses.size).toBe(5);
  });

  it('assigns distinct non-neutral pastel tones across arbitrary enum category labels', () => {
    expect(resolveCategoryTone('ENERGY')).toBe(resolveCategoryTone('energy'));
    expect(getCategoryBadgeClass('VOLTAGE')).toContain('border-');
    expect(resolveCategoryTone('RESIDENTIAL')).not.toBe('slate');
    expect(resolveCategoryTone('COMMERCIAL')).not.toBe('slate');
    expect(resolveCategoryTone('RESIDENTIAL')).not.toBe(resolveCategoryTone('COMMERCIAL'));
    expect(resolveCategoryTone(undefined)).toBe('slate');
  });
});
