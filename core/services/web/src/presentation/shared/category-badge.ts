/**
 * Calm, low-saturation 6-tone categorical pastel palette (light + dark WCAG AA).
 * Strictly distinct from operational status greens/reds so categorical pills
 * add instant visual scannability without competing with health indicators.
 */
export type CategoryPastelTone =
  | 'indigo'
  | 'violet'
  | 'fuchsia'
  | 'sky'
  | 'amber'
  | 'teal'
  | 'slate';

const CATEGORY_TONE_CLASSES: Readonly<Record<CategoryPastelTone, string>> = {
  indigo:
    'border-indigo-200 bg-indigo-100/75 text-indigo-800 dark:border-indigo-500/35 dark:bg-indigo-500/18 dark:text-indigo-200',
  violet:
    'border-violet-200 bg-violet-100/75 text-violet-800 dark:border-violet-500/35 dark:bg-violet-500/18 dark:text-violet-200',
  fuchsia:
    'border-fuchsia-200 bg-fuchsia-100/75 text-fuchsia-800 dark:border-fuchsia-500/35 dark:bg-fuchsia-500/18 dark:text-fuchsia-200',
  sky: 'border-sky-200 bg-sky-100/75 text-sky-800 dark:border-sky-500/35 dark:bg-sky-500/18 dark:text-sky-200',
  amber:
    'border-amber-200 bg-amber-100/75 text-amber-900 dark:border-amber-500/35 dark:bg-amber-500/18 dark:text-amber-200',
  teal: 'border-teal-200 bg-teal-100/75 text-teal-800 dark:border-teal-500/35 dark:bg-teal-500/18 dark:text-teal-200',
  slate:
    'border-slate-300/80 bg-slate-100 text-slate-700 dark:border-slate-500/35 dark:bg-slate-500/18 dark:text-slate-200',
};

const TONE_ROTATION: readonly CategoryPastelTone[] = [
  'violet',
  'fuchsia',
  'teal',
  'sky',
  'amber',
];

const SEMANTIC_CATEGORY_TONE: Readonly<Record<string, CategoryPastelTone>> = {
  CONNECTION_SYNC: 'indigo',
  SYNC: 'indigo',
  BUSINESS: 'violet',
  INGESTION: 'sky',
  STREAM: 'sky',
  COMMAND: 'amber',
  SYSTEM: 'teal',
  REPLAY: 'teal',
  SCHEDULED: 'slate',
};

const WORKFLOW_CATEGORY_CODE: Readonly<Record<string, string>> = {
  CONNECTION_SYNC: 'SYNC',
  SYNC: 'SYNC',
  BUSINESS: 'BIZ',
  SYSTEM: 'SYS',
  INGESTION: 'ING',
  COMMAND: 'CMD',
  REPLAY: 'RPL',
  SCHEDULED: 'SCH',
};

function hashCategoryKey(value: string): number {
  let hash = 2166136261;
  for (let i = 0; i < value.length; i += 1) {
    hash ^= value.charCodeAt(i);
    hash = Math.imul(hash, 16777619);
  }
  return hash >>> 0;
}

export function resolveCategoryTone(category: string | undefined): CategoryPastelTone {
  if (!category) return 'slate';
  const normalized = category.trim().toUpperCase();
  if (!normalized) return 'slate';
  const explicit = SEMANTIC_CATEGORY_TONE[normalized];
  if (explicit) return explicit;
  return TONE_ROTATION[hashCategoryKey(normalized) % TONE_ROTATION.length] ?? 'indigo';
}

export function getCategoryBadgeClass(category: string | undefined): string {
  return CATEGORY_TONE_CLASSES[resolveCategoryTone(category)];
}

export function resolveWorkflowCategoryChip(category: string | undefined): {
  readonly code: string;
  readonly className: string;
} {
  const normalized = category?.trim().toUpperCase() ?? '';
  const code = normalized
    ? (WORKFLOW_CATEGORY_CODE[normalized] ?? normalized.slice(0, 4))
    : 'RUN';
  return {
    code,
    className: getCategoryBadgeClass(normalized || undefined),
  };
}
