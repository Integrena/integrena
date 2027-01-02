import { StatusTone } from '@integrena/ui';
import { describe, expect, it } from 'vitest';
import { ConnectionStatus, ConnectionTestStatus } from '../domain';
import {
  formatLayerLabel,
  mapOpsStatusTone,
  resolveConnectionStatusBadge,
} from '../presentation/shared/status-mapping';

describe('resolveConnectionStatusBadge', () => {
  it('renders DISABLED connection as neutral even if last health test was HEALTHY', () => {
    const badge = resolveConnectionStatusBadge(
      ConnectionStatus.DISABLED,
      ConnectionTestStatus.HEALTHY,
    );
    expect(badge.label).toBe(ConnectionStatus.DISABLED);
    expect(badge.tone).toBe(StatusTone.NEUTRAL);
  });

  it('renders ERROR connection as critical even if last health test was HEALTHY', () => {
    const badge = resolveConnectionStatusBadge(
      ConnectionStatus.ERROR,
      ConnectionTestStatus.HEALTHY,
    );
    expect(badge.label).toBe(ConnectionStatus.ERROR);
    expect(badge.tone).toBe(StatusTone.CRITICAL);
  });

  it('prioritizes UNREACHABLE probe failure over ACTIVE status', () => {
    const badge = resolveConnectionStatusBadge(
      ConnectionStatus.ACTIVE,
      ConnectionTestStatus.UNREACHABLE,
    );
    expect(badge.label).toBe(ConnectionTestStatus.UNREACHABLE);
    expect(badge.tone).toBe(StatusTone.CRITICAL);
  });
});

describe('Operational status, severity, category & layer mappings', () => {
  it('maps operational incident status values to expected tones', () => {
    expect(mapOpsStatusTone('OPEN')).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone('ESCALATING')).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone('ESCALATED')).toBe(StatusTone.CRITICAL);
    expect(mapOpsStatusTone('RESOLVED')).toBe(StatusTone.HEALTHY);
  });

  it('maps severity values to expected tones', () => {
    expect(mapOpsStatusTone('SINGLE_METER')).toBe(StatusTone.NEUTRAL);
    expect(mapOpsStatusTone('TRANSFORMER')).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone('FEEDER')).toBe(StatusTone.CRITICAL);
  });

  it('maps event category values to expected tones', () => {
    expect(mapOpsStatusTone('OUTAGE')).toBe(StatusTone.CRITICAL);
    expect(mapOpsStatusTone('TAMPER')).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone('POWER_QUALITY')).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone('HARDWARE')).toBe(StatusTone.WARNING);
    expect(mapOpsStatusTone('COMMUNICATION')).toBe(StatusTone.NEUTRAL);
  });

  it('formats METER_EVENT trace layer label cleanly', () => {
    expect(formatLayerLabel('METER_EVENT')).toBe('Meter Event');
  });
});
