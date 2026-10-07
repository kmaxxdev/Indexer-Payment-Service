import { test } from 'node:test';
import assert from 'node:assert/strict';
import { isSecretKey, maskValue } from '../src/server/mask.ts';

test('secret keys by suffix and by name', () => {
  for (const k of ['TRON_API_KEY', 'INDEXER_ADMIN_TOKEN', 'HELIUS_WEBHOOK_SECRET', 'DB_PASSWORD', 'SMTP_PASS', 'EVM_RPC_URLS', 'HELIUS_RPC_URL',
    'HELIUS_WS_URL', 'DATABASE_URL', 'DRAGONFLY_URL', 'TENANT_0_DATABASE_URL', 'BUS_DRAGONFLY_URL', 'CLICKHOUSE_URL', 'RABBIT_URL'])
    assert.equal(isSecretKey(k), true, k);
  for (const k of ['TRON_NETWORK', 'TENANT_0_SQL', 'EVM_CHAIN', 'PRUNE_AT_GB', 'TONAPI_BASE', 'KEYS_COUNT', 'PASSWORD_HINT_URL'])
    assert.equal(isSecretKey(k), false, k);
});

test('masking shows the last 4 characters only of long values', () => {
  assert.equal(maskValue('abcdefghijkl'), '••••ijkl');
  assert.equal(maskValue('short'), '••••');
  assert.equal(maskValue('12345678'), '••••');
  assert.equal(maskValue(''), '');
  assert.equal(maskValue(null), null);
});
