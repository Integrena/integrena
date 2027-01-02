import React from 'react';

const INTEGRENA_LOGO_SRC = '/images/integrena-logo.webp';
const INTEGRENA_LOGO_WIDTH = 560;
const INTEGRENA_LOGO_HEIGHT = 90;

export type IntegrenaBrandLockupSize = 'sidebar' | 'auth';

const LOCKUP_WIDTH_CLASS: Record<IntegrenaBrandLockupSize, string> = {
  sidebar: 'w-[132px]',
  auth: 'w-[184px]',
};

export interface IntegrenaBrandLockupProps {
  readonly size?: IntegrenaBrandLockupSize;
}

/** Official Integrena logo artwork matching https://integrena.com 1:1. */
export function IntegrenaBrandLockup({
  size = 'sidebar',
}: IntegrenaBrandLockupProps): React.JSX.Element {
  return (
    <img
      src={INTEGRENA_LOGO_SRC}
      alt="Integrena"
      width={INTEGRENA_LOGO_WIDTH}
      height={INTEGRENA_LOGO_HEIGHT}
      decoding="async"
      className={`block h-auto shrink-0 ${LOCKUP_WIDTH_CLASS[size]} dark:brightness-0 dark:invert`}
    />
  );
}
