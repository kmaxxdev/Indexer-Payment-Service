// SQLite (node:sqlite) with idempotent migrations. Synchronous by design: every query is tiny.

import { mkdirSync } from 'node:fs';
import path from 'node:path';
import { DatabaseSync } from 'node:sqlite';
import { decrypt, encrypt } from './crypto.ts';

export type DB = DatabaseSync;

const MIGRATIONS: string[] = [
  // 1: initial schema
  `
  CREATE TABLE IF NOT EXISTS users (
    id INTEGER PRIMARY KEY,
    login TEXT NOT NULL UNIQUE,
    pw_hash TEXT NOT NULL,
    disabled INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    last_login_at TEXT
  );
  CREATE TABLE IF NOT EXISTS sessions (
    id_hash TEXT PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    created_at TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    ip TEXT,
    user_agent TEXT
  );
  CREATE INDEX IF NOT EXISTS sessions_user ON sessions(user_id);
  CREATE TABLE IF NOT EXISTS component_state (
    id TEXT PRIMARY KEY,
    enabled INTEGER NOT NULL DEFAULT 1,
    mode TEXT,
    mode_fields_enc TEXT,
    updated_at TEXT NOT NULL,
    updated_by TEXT
  );
  CREATE TABLE IF NOT EXISTS env_overrides (
    component TEXT NOT NULL,
    key TEXT NOT NULL,
    value_enc TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    updated_by TEXT,
    PRIMARY KEY (component, key)
  );
  CREATE TABLE IF NOT EXISTS routes (
    id TEXT PRIMARY KEY,
    host TEXT NOT NULL DEFAULT '',
    path_prefix TEXT NOT NULL DEFAULT '/',
    strip_prefix INTEGER NOT NULL DEFAULT 0,
    upstream TEXT NOT NULL,
    auth TEXT NOT NULL DEFAULT 'none',
    auth_header TEXT NOT NULL DEFAULT 'X-Hub-Token',
    token_ids TEXT NOT NULL DEFAULT '[]',
    allow_ips TEXT NOT NULL DEFAULT '[]',
    enabled INTEGER NOT NULL DEFAULT 1,
    note TEXT NOT NULL DEFAULT '',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
  );
  CREATE TABLE IF NOT EXISTS tokens (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    value_enc TEXT NOT NULL,
    last4 TEXT,
    created_at TEXT NOT NULL,
    created_by TEXT
  );
  CREATE TABLE IF NOT EXISTS audit (
    id INTEGER PRIMARY KEY,
    at TEXT NOT NULL,
    actor TEXT,
    ip TEXT,
    action TEXT NOT NULL,
    target TEXT,
    detail TEXT
  );
  CREATE INDEX IF NOT EXISTS audit_at ON audit(at);
  CREATE TABLE IF NOT EXISTS kv (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at TEXT NOT NULL
  );
  `,
  // 2: enabled_set = 0 → the row does not decide on/off (a mode saved before any switch)
  `ALTER TABLE component_state ADD COLUMN enabled_set INTEGER NOT NULL DEFAULT 1;`,
  // 3: v2 projects (tenants), their chains, and the deposits the recorder saw on hub:deposits
  `
  CREATE TABLE IF NOT EXISTS projects (
    id INTEGER PRIMARY KEY,
    slug TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1,
    token_hash TEXT,
    token_last4 TEXT,
    created_at TEXT NOT NULL,
    created_by TEXT
  );
  CREATE TABLE IF NOT EXISTS project_chains (
    project_id INTEGER NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
    chain TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 0,
    tenant_id INTEGER,
    database_url_enc TEXT,
    sql TEXT,
    wallets_sql TEXT,
    stream TEXT,
    updated_at TEXT NOT NULL,
    UNIQUE (project_id, chain),
    UNIQUE (chain, tenant_id)
  );
  CREATE TABLE IF NOT EXISTS deposits (
    id INTEGER PRIMARY KEY,
    chain TEXT NOT NULL,
    tenant TEXT NOT NULL,
    txid TEXT NOT NULL,
    log_index TEXT NOT NULL,
    to_addr TEXT NOT NULL,
    from_addr TEXT NOT NULL DEFAULT '',
    asset TEXT NOT NULL DEFAULT '',
    contract TEXT NOT NULL DEFAULT '',
    amount_raw TEXT NOT NULL DEFAULT '',
    decimals INTEGER,
    block TEXT NOT NULL DEFAULT '',
    block_ts_ms INTEGER,
    stream_id TEXT,
    recorded_at TEXT NOT NULL,
    UNIQUE (chain, tenant, txid, log_index, to_addr)
  );
  CREATE INDEX IF NOT EXISTS deposits_tenant_id ON deposits(tenant, id);
  CREATE INDEX IF NOT EXISTS deposits_tenant_recorded ON deposits(tenant, recorded_at);
  `,
  // 4: the indexer's service wallets query (TENANT_<id>_SERVICE_SQL): NULL = the default, '' = off
  `ALTER TABLE project_chains ADD COLUMN service_sql TEXT;`,
  // 5: health/search: per-chain recency, txid and address lookups (case-insensitive, prefix LIKE)
  `
  CREATE INDEX IF NOT EXISTS deposits_chain_recorded ON deposits(chain, recorded_at);
  CREATE INDEX IF NOT EXISTS deposits_txid ON deposits(txid COLLATE NOCASE);
  CREATE INDEX IF NOT EXISTS deposits_to ON deposits(to_addr COLLATE NOCASE);
  `,
];

export function openDb(file: string): DB {
  if (file !== ':memory:') mkdirSync(path.dirname(path.resolve(file)), { recursive: true });
  const db = new DatabaseSync(file);
  db.exec('PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON; PRAGMA busy_timeout = 5000; PRAGMA synchronous = NORMAL;');
  migrate(db);
  return db;
}

export function migrate(db: DB): void {
  db.exec('CREATE TABLE IF NOT EXISTS schema_version (version INTEGER NOT NULL)');
  const row = db.prepare('SELECT version FROM schema_version').get() as { version: number } | undefined;
  let v = row?.version ?? 0;
  if (!row) db.prepare('INSERT INTO schema_version (version) VALUES (0)').run();
  for (; v < MIGRATIONS.length; v++) {
    db.exec('BEGIN');
    try {
      db.exec(MIGRATIONS[v]!);
      db.prepare('UPDATE schema_version SET version = ?').run(v + 1);
      db.exec('COMMIT');
    } catch (e) {
      db.exec('ROLLBACK');
      throw e;
    }
  }
}

export function now(): string {
  return new Date().toISOString();
}

// ── kv cache ──
export function kvGet<T>(db: DB, key: string): { value: T; updatedAt: string } | null {
  const r = db.prepare('SELECT value, updated_at FROM kv WHERE key = ?').get(key) as { value: string; updated_at: string } | undefined;
  if (!r) return null;
  try {
    return { value: JSON.parse(r.value) as T, updatedAt: r.updated_at };
  } catch {
    return null;
  }
}

export function kvSet(db: DB, key: string, value: unknown): void {
  db.prepare('INSERT INTO kv (key, value, updated_at) VALUES (?, ?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at').run(
    key,
    JSON.stringify(value),
    now(),
  );
}

// ── audit ──
export type AuditInput = { actor: string | null; ip: string | null; action: string; target?: string | null; detail?: unknown };

/** Never pass secret values in `detail`: key names and counts only. */
export function audit(db: DB, a: AuditInput): void {
  db.prepare('INSERT INTO audit (at, actor, ip, action, target, detail) VALUES (?, ?, ?, ?, ?, ?)').run(
    now(),
    a.actor,
    a.ip,
    a.action,
    a.target ?? null,
    a.detail === undefined ? null : typeof a.detail === 'string' ? a.detail : JSON.stringify(a.detail),
  );
}

export const AUDIT_KEEP_DAYS = 180;
export const AUDIT_KEEP_FAILED_LOGINS = 1000;

/** Drop audit rows older than 180 days and all but the newest 1000 `login.failed` rows. */
export function pruneAudit(db: DB, nowMs = Date.now()): number {
  const cutoff = new Date(nowMs - AUDIT_KEEP_DAYS * 86400_000).toISOString();
  let n = Number(db.prepare('DELETE FROM audit WHERE at < ?').run(cutoff).changes);
  n += Number(
    db
      .prepare(
        `DELETE FROM audit WHERE action = 'login.failed' AND id NOT IN
           (SELECT id FROM audit WHERE action = 'login.failed' ORDER BY id DESC LIMIT ?)`,
      )
      .run(AUDIT_KEEP_FAILED_LOGINS).changes,
  );
  return n;
}

const KEY_CHECK = 'crypto:key-check';
const KEY_CHECK_PLAIN = 'indexer-hub master key check v1';

/**
 * A known value encrypted with HUB_MASTER_KEY on the first boot; a later boot with another key
 * cannot decrypt it ('mismatch') and must not start (it would neither read nor safely write secrets).
 */
export function checkMasterKey(db: DB, key: Buffer): 'created' | 'ok' | 'mismatch' {
  const v = kvGet<string>(db, KEY_CHECK);
  if (!v) {
    kvSet(db, KEY_CHECK, encrypt(key, KEY_CHECK_PLAIN));
    return 'created';
  }
  try {
    return decrypt(key, v.value) === KEY_CHECK_PLAIN ? 'ok' : 'mismatch';
  } catch {
    return 'mismatch';
  }
}
