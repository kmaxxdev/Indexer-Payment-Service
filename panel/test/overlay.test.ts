import { test } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { getComponent } from '../src/server/components.ts';
import { effectiveEnv, envRows, exportLine, renderModeEnv, shellQuote, wrapperBody } from '../src/server/overlay.ts';

test("shell quoting: every ' becomes '\\''", () => {
  assert.equal(shellQuote('plain'), "'plain'");
  assert.equal(shellQuote("it's"), "'it'\\''s'");
  assert.equal(shellQuote("''"), "''\\'''\\'''");
  assert.equal(exportLine('A_B', 'x y'), "export A_B='x y'");
  assert.equal(exportLine('A', ''), 'unset A');
  assert.throws(() => exportLine('a-b', 'x'));
  assert.throws(() => exportLine('1A', 'x'));
  assert.throws(() => exportLine('A', 'line\nbreak'));
});

test('the wrapper body round-trips through sh exactly', () => {
  const nasty = `it's a "test" $HOME \`id\` $(id) \\ ; & | * ? ~ ! # ''' end`;
  const body = wrapperBody('x', null, {}, { NASTY: nasty, EMPTY: '', DOLLAR: '$$' }, null);
  const out = execFileSync('sh', ['-c', `EMPTY=was-set; ${body.replaceAll('\n', '\n')}\nprintf '%s|%s|%s' "$NASTY" "\${EMPTY-unset}" "$DOLLAR"`], { encoding: 'utf8' });
  assert.equal(out, `${nasty}|unset|$$`);
});

test('wrapper body: only mode + override keys, sorted, HUB_DISABLED by state row', () => {
  const b = wrapperBody('tron-indexer', 'own', { TRON_HTTP_ENDPOINTS: 'http://tron-node:8090', TRON_API_KEY: '' }, { TRON_API_KEY: 'k', A: '1' }, null);
  assert.deepEqual(b.trim().split('\n'), [
    '# indexer-hub overlay for tron-indexer (mode own)',
    "export A='1'",
    "export TRON_API_KEY='k'",
    "export TRON_HTTP_ENDPOINTS='http://tron-node:8090'",
  ]);
  assert.match(wrapperBody('x', null, {}, {}, true), /^export HUB_DISABLED='1'$/m);
  assert.match(wrapperBody('x', null, {}, {}, false), /^unset HUB_DISABLED$/m);
  assert.doesNotMatch(wrapperBody('x', null, {}, {}, null), /HUB_DISABLED/);
  // an override can never smuggle the flag
  assert.doesNotMatch(wrapperBody('x', null, {}, { HUB_DISABLED: '0' }, null), /HUB_DISABLED/);
});

test('mode templates: fields, {public}, list cleanup, empty = unset', () => {
  const eth = getComponent('ethereum-indexer')!;
  const qn = eth.modes.find((m) => m.id === 'quicknode')!;
  assert.deepEqual(renderModeEnv(eth, qn, { url: 'https://x.quiknode.pro/k/' }), {
    EVM_RPC_URLS: 'https://x.quiknode.pro/k/,https://ethereum-rpc.publicnode.com,https://eth.drpc.org',
  });
  assert.deepEqual(renderModeEnv(eth, qn, {}), { EVM_RPC_URLS: 'https://ethereum-rpc.publicnode.com,https://eth.drpc.org' });
  const bsc = getComponent('bsc-indexer')!;
  assert.deepEqual(renderModeEnv(bsc, bsc.modes.find((m) => m.id === 'public')!, {}), { EVM_RPC_URLS: 'https://bsc-rpc.publicnode.com,https://bsc-dataseed.bnbchain.org' });
  // the four v2 chains have their own public lists, the first one the indexer's default
  for (const [id, first] of [
    ['polygon-indexer', 'https://polygon-bor-rpc.publicnode.com'],
    ['base-indexer', 'https://base-rpc.publicnode.com'],
    ['arbitrum-indexer', 'https://arbitrum-one-rpc.publicnode.com'],
    ['optimism-indexer', 'https://optimism-rpc.publicnode.com'],
  ] as const) {
    const c = getComponent(id)!;
    const v = renderModeEnv(c, c.modes.find((m) => m.id === 'public')!, {}).EVM_RPC_URLS!;
    assert.equal(v.split(',')[0], first);
    assert.equal(v.split(',').length, 2);
  }
  const tron = getComponent('tron-indexer')!;
  assert.deepEqual(renderModeEnv(tron, tron.modes.find((m) => m.id === 'own')!, {}), {
    TRON_HTTP_ENDPOINTS: 'http://tron-node:8090',
    TRON_API_KEY: '',
    TRON_NODE_TOKEN: '',
  });
  assert.deepEqual(renderModeEnv(tron, tron.modes.find((m) => m.id === 'custom')!, { endpoints: ' a , ,b ', api_key: 'K' }), {
    TRON_HTTP_ENDPOINTS: 'a,b',
    TRON_API_KEY: 'K',
    TRON_NODE_TOKEN: '',
  });
  const obs = getComponent('pumpfun-observer')!;
  assert.deepEqual(renderModeEnv(obs, obs.modes.find((m) => m.id === 'helius')!, { api_key: 'h' }), {
    HELIUS_API_KEY: 'h',
    HELIUS_WS_URL: 'wss://mainnet.helius-rpc.com/?api-key=',
  });
});

test('precedence: compose < mode < override; empty = unset', () => {
  const eff = effectiveEnv({ A: 'compose', B: 'compose', C: 'compose', D: 'compose' }, { B: 'mode', C: 'mode', D: '' }, { C: 'override', E: '' });
  assert.deepEqual(Object.fromEntries([...eff].map(([k, v]) => [k, v])), {
    A: { value: 'compose', source: 'compose' },
    B: { value: 'mode', source: 'mode' },
    C: { value: 'override', source: 'override' },
    D: { value: null, source: 'mode' },
    E: { value: null, source: 'override' },
  });
});

test('env rows: known keys listed even when unset, secrets masked everywhere', () => {
  const tron = getComponent('tron-indexer')!;
  const rows = envRows(tron, { TRON_API_KEY: 'compose-key-1234', EXTRA: 'x' }, { TRON_API_KEY: '' }, { TRON_API_KEY: 'override-key-9999' });
  const k = rows.find((r) => r.key === 'TRON_API_KEY')!;
  assert.deepEqual(k, {
    key: 'TRON_API_KEY',
    default: '••••1234',
    override: '••••9999',
    effective: '••••9999',
    secret: true,
    source: 'override',
    description: tron.env.TRON_API_KEY,
  });
  const net = rows.find((r) => r.key === 'TRON_NETWORK')!;
  assert.equal(net.default, null);
  assert.equal(net.effective, null);
  assert.ok(net.description);
  assert.equal(rows.find((r) => r.key === 'EXTRA')!.description, null);
  assert.equal(rows.at(-1)!.key, 'EXTRA'); // unknown keys after the known ones
});
