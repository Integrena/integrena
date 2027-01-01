import { describe, expect, it } from 'vitest';
import { formatSupportFailure } from '../presentation/shared';

describe('formatSupportFailure', () => {
  it('translates HTTP 503 upstream codes into plain English without screaming snake case', () => {
    const res = formatSupportFailure({
      code: 'UPSTREAM_HTTP_503',
      detail: 'OMS is temporarily unavailable (service error).',
      httpStatusCode: 503,
      targetSystem: 'OMS',
    });
    expect(res.headline).toBe('Destination app temporarily unavailable');
    expect(res.reason).toBe('OMS is temporarily unavailable (service error).');
    expect(res.action).toContain('Replay');
    expect(res.headline).not.toMatch(/[A-Z]+_[A-Z]+/);
  });

  it('translates auth rejection codes into clear credential guidance', () => {
    const res = formatSupportFailure({
      code: 'UPSTREAM_TARGET_AUTH_REJECTED',
      detail: null,
      httpStatusCode: 401,
      targetSystem: 'Oracle MDM',
    });
    expect(res.headline).toBe('Connection credentials rejected');
    expect(res.reason).toContain('credentials');
    expect(res.action).toContain('Connections');
  });

  it('humanizes unknown snake-case error codes instead of showing raw identifiers', () => {
    const res = formatSupportFailure({
      code: 'CUSTOM_GATEWAY_TIMEOUT',
      detail: 'The gateway did not answer within 30 seconds.',
    });
    expect(res.headline).toBe('Custom gateway timeout');
    expect(res.reason).toBe('The gateway did not answer within 30 seconds.');
  });
});
