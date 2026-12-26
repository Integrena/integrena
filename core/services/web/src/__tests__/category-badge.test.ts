import { describe, expect, it } from 'vitest';
import { getCategoryBadgeClass, resolveCategoryTone } from '../presentation/shared/category-badge';

describe('category-badge', () => {
  it('assigns deterministic pastel tones across semantic and arbitrary labels', () => {
    expect(resolveCategoryTone('SYNC')).toBe('indigo');
    expect(resolveCategoryTone('INGESTION')).toBe('sky');
    expect(resolveCategoryTone('COMMAND')).toBe('amber');
    expect(resolveCategoryTone('REPLAY')).toBe('teal');
    expect(resolveCategoryTone('ENERGY')).toBe(resolveCategoryTone('energy'));
    expect(getCategoryBadgeClass('VOLTAGE')).toContain('border-');
    expect(resolveCategoryTone('RESIDENTIAL')).not.toBe('slate');
    expect(resolveCategoryTone('COMMERCIAL')).not.toBe('slate');
    expect(resolveCategoryTone('RESIDENTIAL')).not.toBe(resolveCategoryTone('COMMERCIAL'));
    expect(resolveCategoryTone(undefined)).toBe('slate');
  });
});
