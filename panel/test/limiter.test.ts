import { test } from 'node:test';
import assert from 'node:assert/strict';
import { clientIp, FailureLimiter } from '../src/server/auth.ts';

test('10 failures in 15 minutes block, then the window slides', () => {
  const l = new FailureLimiter(10, 15 * 60_000);
  const t0 = 1_000_000;
  for (let i = 0; i < 9; i++) l.fail('k', t0 + i * 1000);
  assert.equal(l.blocked('k', t0 + 10_000), false);
  l.fail('k', t0 + 10_000);
  assert.equal(l.blocked('k', t0 + 10_001), true);
  assert.equal(l.retryAfter('k', t0 + 10_001), Math.ceil((15 * 60_000 - 10_001) / 1000));
  assert.equal(l.blocked('other', t0), false);
  assert.equal(l.blocked('k', t0 + 15 * 60_000 + 1), false); // the first failure expired
  l.reset('k');
  assert.equal(l.blocked('k', t0 + 10_002), false);
});

test('client IP: X-Forwarded-For only from a private peer, right to left', () => {
  assert.equal(clientIp('203.0.113.9', '1.2.3.4'), '203.0.113.9'); // public peer: header ignored
  assert.equal(clientIp('172.18.0.5', '1.2.3.4'), '1.2.3.4');
  assert.equal(clientIp('::ffff:172.18.0.5', '6.6.6.6, 1.2.3.4'), '1.2.3.4'); // spoofed left entry ignored
  assert.equal(clientIp('10.0.0.2', '1.2.3.4, 10.0.0.9'), '1.2.3.4');
  assert.equal(clientIp('10.0.0.2', '192.168.1.5'), '192.168.1.5');
  assert.equal(clientIp('10.0.0.2', undefined), '10.0.0.2');
  assert.equal(clientIp(undefined, undefined), 'unknown');
});
