import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { COMPONENTS, getComponent } from '../src/server/components.ts';
import { renderModeEnv } from '../src/server/overlay.ts';

const compose = readFileSync(new URL('../../compose.yaml', import.meta.url), 'utf8');

test('own EVM nodes: registered as wrapped nodes, off by default, in compose with HUB_DISABLED default 1', () => {
  for (const id of ['eth-node', 'bsc-node']) {
    const c = getComponent(id)!;
    assert.ok(c, id);
    assert.equal(c.kind, 'node');
    assert.equal(c.service, id);
    assert.equal(c.wrapped, true);
    assert.equal(c.defaultEnabled, false);
    assert.equal(c.stopTimeoutS, 300);
    assert.deepEqual(c.ports, [], `${id}: the RPC is never offered as an edge upstream`);
    assert.match(compose, new RegExp(`\\n  ${id}:\\n`), `${id} service in compose.yaml`);
    assert.match(compose, new RegExp(`HUB_COMPONENT: ${id}\\n\\s+HUB_INTERNAL_TOKEN: .*\\n\\s+HUB_DISABLED: \\$\\{[A-Z_]+_DISABLED:-1\\}`));
  }
});

test('EVM indexers: public (default), QuickNode, custom; own node only for ethereum and bsc', () => {
  const evm = COMPONENTS.filter((c) => c.tenantPrefix === 'EVM');
  assert.equal(evm.length, 6);
  for (const c of evm) {
    const ids = c.modes.map((m) => m.id);
    const ownNode = c.chain === 'ethereum' || c.chain === 'bsc';
    assert.deepEqual(ids, ['public', 'quicknode', 'own', ...(ownNode ? ['hub-node'] : [])], c.id);
    assert.deepEqual(c.modes.filter((m) => m.default).map((m) => m.id), ['public']);
    const custom = c.modes.find((m) => m.id === 'own')!;
    assert.deepEqual(renderModeEnv(c, custom, { url: 'https://a.example/k, ,http://b:8545' }), { EVM_RPC_URLS: 'https://a.example/k,http://b:8545' });
  }
  const eth = getComponent('ethereum-indexer')!;
  assert.deepEqual(renderModeEnv(eth, eth.modes.find((m) => m.id === 'hub-node')!, {}), { EVM_RPC_URLS: 'http://eth-node:8545' });
  const bsc = getComponent('bsc-indexer')!;
  assert.deepEqual(renderModeEnv(bsc, bsc.modes.find((m) => m.id === 'hub-node')!, {}), { EVM_RPC_URLS: 'http://bsc-node:8545' });
  const pub = renderModeEnv(eth, eth.modes.find((m) => m.id === 'public')!, {});
  assert.ok(pub.EVM_RPC_URLS!.startsWith('https://ethereum-rpc.publicnode.com,'));
});

test('non-EVM provider modes keep their ids', () => {
  assert.deepEqual(getComponent('tron-indexer')!.modes.map((m) => m.id), ['own', 'trongrid', 'custom']);
  assert.deepEqual(getComponent('sol-indexer')!.modes.map((m) => m.id), ['helius']);
  assert.deepEqual(getComponent('ton-indexer')!.modes.map((m) => m.id), ['tonapi']);
});
