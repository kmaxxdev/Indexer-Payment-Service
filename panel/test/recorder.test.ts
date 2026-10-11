import { test } from 'node:test';
import assert from 'node:assert/strict';
import { openDb } from '../src/server/db.ts';
import { silentLogger } from '../src/server/log.ts';
import { depositCounts, depositPage, parseDeposit, Recorder, type DepositSource, type StreamEntry } from '../src/server/recorder.ts';

const dep = (over: Record<string, string> = {}): Record<string, string> => ({
  tenant: 'zenith',
  network: 'tron',
  asset: 'USDT',
  contract: 'TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t',
  txid: 'abc',
  log_index: '3',
  block: '100',
  to: 'TTo',
  from: 'TFrom',
  amount_raw: '1500000',
  decimals: '6',
  confirmations: '20',
  block_ts_ms: '1790000000000',
  ...over,
});

/** A stream with a pending list per consumer, like XREADGROUP: '>' delivers new, an id re-reads pending. */
class FakeSource implements DepositSource {
  entries: StreamEntry[] = [];
  delivered = new Set<string>();
  acked = new Set<string>();
  log: string[] = [];
  failNext: string | null = null;
  groupCreated = 0;
  private seq = 0;
  closed = false;
  push(fields: Record<string, string> | null) {
    this.entries.push({ id: `${++this.seq}-0`, fields });
  }
  async ensureGroup() {
    if (this.failNext) {
      const m = this.failNext;
      this.failNext = null;
      throw new Error(m);
    }
    this.groupCreated++;
  }
  async read(id: string, count: number, blockMs: number | null): Promise<StreamEntry[]> {
    this.log.push(`read ${id} ${blockMs}`);
    if (this.failNext) {
      const m = this.failNext;
      this.failNext = null;
      throw new Error(m);
    }
    if (id === '>') {
      const fresh = this.entries.filter((e) => !this.delivered.has(e.id)).slice(0, count);
      for (const e of fresh) this.delivered.add(e.id);
      if (!fresh.length) await new Promise((r) => setTimeout(r, 2));
      return fresh;
    }
    const after = Number(id.split('-')[0]);
    return this.entries.filter((e) => this.delivered.has(e.id) && !this.acked.has(e.id) && Number(e.id.split('-')[0]) > after).slice(0, count);
  }
  async ack(ids: string[]) {
    this.log.push(`ack ${ids.join(',')}`);
    for (const i of ids) this.acked.add(i);
  }
  close() {
    this.closed = true;
  }
}

const until = async (cond: () => boolean, ms = 2000) => {
  const t0 = Date.now();
  while (!cond()) {
    if (Date.now() - t0 > ms) throw new Error('timed out');
    await new Promise((r) => setTimeout(r, 5));
  }
};

test('parse: the indexers flat fields; entries without network/tenant/txid/to are skipped', () => {
  assert.deepEqual(parseDeposit(dep()), {
    chain: 'tron',
    tenant: 'zenith',
    txid: 'abc',
    log_index: '3',
    to_addr: 'TTo',
    from_addr: 'TFrom',
    asset: 'USDT',
    contract: 'TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t',
    amount_raw: '1500000',
    decimals: 6,
    block: '100',
    block_ts_ms: 1790000000000,
  });
  assert.equal(parseDeposit(null), null);
  assert.equal(parseDeposit(dep({ network: 'doge' })), null);
  assert.equal(parseDeposit(dep({ tenant: '' })), null);
  assert.equal(parseDeposit(dep({ to: '' })), null);
  const p = parseDeposit(dep({ log_index: '', decimals: 'x', block_ts_ms: '' }))!;
  assert.deepEqual([p.log_index, p.decimals, p.block_ts_ms], ['0', null, null]);
});

test('record: INSERT OR IGNORE on (chain, tenant, txid, log_index, to) — duplicates from the hub stream collapse', () => {
  const db = openDb(':memory:');
  const r = new Recorder(db, new FakeSource(), silentLogger);
  const a = { id: '1-0', fields: dep() };
  assert.deepEqual(r.record([a, { id: '2-0', fields: dep() }, { id: '3-0', fields: dep({ to: 'TOther' }) }, { id: '4-0', fields: null }]), { inserted: 2, skipped: 1 });
  assert.deepEqual(r.record([a]), { inserted: 0, skipped: 0 });
  assert.deepEqual(r.record([{ id: '5-0', fields: dep({ network: 'solana' }) }]), { inserted: 1, skipped: 0 });
  assert.equal((db.prepare('SELECT COUNT(*) AS n FROM deposits').get() as any).n, 3);
  const page = depositPage(db, 'zenith', { limit: 10 });
  assert.equal(page.items.length, 3);
  assert.equal(page.items[2]!.amountRaw, '1500000');
  assert.equal(page.items[2]!.blockTsMs, 1790000000000);
  assert.deepEqual(depositCounts(db, 'zenith', 'tron'), { d1: 2, d7: 2 });
});

test('loop: own pending entries first, then new ones; ack only after the insert; status; reconnect with backoff', async () => {
  const db = openDb(':memory:');
  const src = new FakeSource();
  // a previous run got 1-0 and 2-0 delivered but died before the ack
  src.push(dep({ txid: 'p1' }));
  src.push(dep({ txid: 'p2' }));
  src.delivered.add('1-0').add('2-0');
  src.push(dep({ txid: 'n1' }));
  const rec = new Recorder(db, src, silentLogger, ['secret-pw']);
  rec.backoff = { minMs: 5, maxMs: 20 };
  assert.equal(rec.status().ok, false);
  rec.start();
  await until(() => src.acked.size === 3);
  assert.deepEqual(src.log.slice(0, 4), ['read 0 null', 'ack 1-0,2-0', 'read 2-0 null', 'read > 5000']);
  assert.deepEqual(
    (db.prepare('SELECT txid FROM deposits ORDER BY id').all() as any[]).map((r) => r.txid),
    ['p1', 'p2', 'n1'],
  );
  assert.equal(rec.status().ok, true);
  assert.ok(rec.status().lastAt);

  // the connection drops: status shows it (scrubbed), the loop reconnects and goes on
  src.failNext = 'connect ECONNREFUSED redis://default:secret-pw@dragonfly:6379';
  await until(() => rec.status().ok === false);
  assert.ok(!rec.status().error!.includes('secret-pw'), rec.status().error!);
  src.push(dep({ txid: 'n2' }));
  await until(() => src.acked.has('4-0'));
  await until(() => rec.status().ok);
  assert.ok(src.groupCreated >= 2);
  await rec.stop();
  assert.equal(src.closed, true);
  assert.equal((db.prepare('SELECT COUNT(*) AS n FROM deposits').get() as any).n, 4);
});
