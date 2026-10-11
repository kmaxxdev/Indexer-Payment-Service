// Users (created only by the CLI), sessions, login rate limit, client IP.

import { isIP } from 'node:net';
import { cidrSet, DEFAULT_TRUSTED_PROXIES, normIp } from './net.ts';
import { dummyPasswordHash, generatePassword, hashPassword, randomToken, sha256, verifyPassword } from './crypto.ts';
import { now, type DB } from './db.ts';
import type { User } from '../shared/types.ts';

export const SESSION_COOKIE = 'hub_session';
/**
 * `__Host-hub_session` (Secure, Path=/, no Domain); under the admin mask `__Secure-hub_session` (Secure,
 * Path=/<mask>/: `__Host-` requires Path=/, and the session must not travel to /v1/, /hooks/, /node/ and
 * the user routes on the same domain); plain `hub_session` only for HUB_INSECURE_COOKIE=1.
 */
export function sessionCookieName(insecure: boolean, scoped = false): string {
  return insecure ? SESSION_COOKIE : scoped ? `__Secure-${SESSION_COOKIE}` : `__Host-${SESSION_COOKIE}`;
}
export const SESSION_TTL_MS = 24 * 3600_000;
export const LOGIN_RE = /^[a-z0-9][a-z0-9._-]{1,31}$/;

export type SessionUser = { id: number; login: string };

// ── rate limiter: N attempts per window per key, with a hard cap on the number of keys ──
export class FailureLimiter {
  private readonly max: number;
  private readonly windowMs: number;
  private readonly maxKeys: number;
  private readonly hits = new Map<string, number[]>();

  constructor(max = 10, windowMs = 15 * 60_000, maxKeys = 10_000) {
    this.max = max;
    this.windowMs = windowMs;
    this.maxKeys = maxKeys;
  }

  private recent(key: string, nowMs: number): number[] {
    const list = (this.hits.get(key) ?? []).filter((t) => nowMs - t < this.windowMs);
    if (list.length) this.hits.set(key, list);
    else this.hits.delete(key);
    return list;
  }

  count(key: string, nowMs = Date.now()): number {
    return this.recent(key, nowMs).length;
  }

  blocked(key: string, nowMs = Date.now()): boolean {
    return this.recent(key, nowMs).length >= this.max;
  }

  /** Seconds until the oldest attempt in the window expires (0 = not blocked). */
  retryAfter(key: string, nowMs = Date.now()): number {
    const l = this.recent(key, nowMs);
    if (l.length < this.max) return 0;
    return Math.ceil((l[0]! + this.windowMs - nowMs) / 1000);
  }

  /** Count an attempt (before it is checked; `refund` gives it back on success). */
  fail(key: string, nowMs = Date.now()): void {
    const l = this.recent(key, nowMs);
    l.push(nowMs);
    this.hits.delete(key); // re-insert: Map order = least recently used first
    this.hits.set(key, l);
    while (this.hits.size > this.maxKeys) {
      const oldest = this.hits.keys().next().value as string;
      this.hits.delete(oldest);
    }
  }

  /** Undo the most recent attempt of `key`. */
  refund(key: string): void {
    const l = this.hits.get(key);
    if (!l) return;
    l.pop();
    if (!l.length) this.hits.delete(key);
  }

  reset(key: string): void {
    this.hits.delete(key);
  }

  get size(): number {
    return this.hits.size;
  }
}

/** At most `max` concurrent tasks, at most `queue` waiting; beyond that `run` returns null at once. */
export class Gate {
  private readonly max: number;
  private readonly queueMax: number;
  private active = 0;
  private waiting: (() => void)[] = [];

  constructor(max = 2, queue = 8) {
    this.max = max;
    this.queueMax = queue;
  }

  async run<T>(fn: () => Promise<T>): Promise<{ value: T } | null> {
    if (this.active >= this.max) {
      if (this.waiting.length >= this.queueMax) return null;
      await new Promise<void>((res) => this.waiting.push(res));
    } else {
      this.active++;
    }
    try {
      return { value: await fn() };
    } finally {
      const next = this.waiting.shift();
      if (next) next(); // the slot passes to the next waiter
      else this.active--;
    }
  }
}

// ── client IP behind Traefik ──
/**
 * The client address: X-Forwarded-For is honoured only when the direct peer is a trusted proxy;
 * the chain is read right to left and the first untrusted hop is the client (all trusted: the leftmost).
 */
export function clientIp(remote: string | undefined, xff: string | undefined, trusted: (ip: string) => boolean = cidrSet(DEFAULT_TRUSTED_PROXIES)): string {
  const peer = normIp(remote ?? '') || 'unknown';
  if (!xff || !trusted(peer)) return peer;
  const chain = xff
    .split(',')
    .map((s) => normIp(s))
    .filter((s) => isIP(s));
  for (let i = chain.length - 1; i >= 0; i--) if (!trusted(chain[i]!)) return chain[i]!;
  return chain[0] ?? peer;
}

// ── users ──
type UserRow = { id: number; login: string; pw_hash: string; disabled: number; created_at: string; last_login_at: string | null };

export class Users {
  private readonly db: DB;
  constructor(db: DB) {
    this.db = db;
  }

  private row(login: string): UserRow | undefined {
    return this.db.prepare('SELECT * FROM users WHERE login = ?').get(login) as UserRow | undefined;
  }

  list(): User[] {
    const rows = this.db
      .prepare(
        `SELECT u.login, u.created_at, u.last_login_at, u.disabled,
           (SELECT COUNT(*) FROM sessions s WHERE s.user_id = u.id AND s.expires_at > ?) AS sessions
         FROM users u ORDER BY u.login`,
      )
      .all(Date.now()) as { login: string; created_at: string; last_login_at: string | null; disabled: number; sessions: number }[];
    return rows.map((r) => ({ login: r.login, createdAt: r.created_at, lastLoginAt: r.last_login_at, disabled: r.disabled === 1, sessions: r.sessions }));
  }

  exists(login: string): boolean {
    return !!this.row(login);
  }

  /** Creates the user with a generated 24-character password and returns it (shown once). */
  async add(login: string): Promise<string> {
    if (!LOGIN_RE.test(login)) throw new Error('login: 2-32 characters a-z 0-9 . _ - (starting with a letter or digit)');
    if (this.row(login)) throw new Error(`user ${login} exists`);
    const pw = generatePassword(24);
    this.db.prepare('INSERT INTO users (login, pw_hash, created_at) VALUES (?, ?, ?)').run(login, await hashPassword(pw), now());
    return pw;
  }

  async reset(login: string): Promise<string> {
    const u = this.row(login);
    if (!u) throw new Error(`no user ${login}`);
    const pw = generatePassword(24);
    this.db.prepare('UPDATE users SET pw_hash = ? WHERE id = ?').run(await hashPassword(pw), u.id);
    this.revokeSessions(login);
    return pw;
  }

  setDisabled(login: string, disabled: boolean): void {
    const u = this.row(login);
    if (!u) throw new Error(`no user ${login}`);
    this.db.prepare('UPDATE users SET disabled = ? WHERE id = ?').run(disabled ? 1 : 0, u.id);
    if (disabled) this.revokeSessions(login);
  }

  delete(login: string): void {
    const u = this.row(login);
    if (!u) throw new Error(`no user ${login}`);
    this.db.prepare('DELETE FROM sessions WHERE user_id = ?').run(u.id);
    this.db.prepare('DELETE FROM users WHERE id = ?').run(u.id);
  }

  revokeSessions(login: string): number {
    const u = this.row(login);
    if (!u) throw new Error(`no user ${login}`);
    return Number(this.db.prepare('DELETE FROM sessions WHERE user_id = ?').run(u.id).changes);
  }

  /** Verifies the password in constant time whether or not the login exists. */
  async verify(login: string, password: string): Promise<SessionUser | null> {
    const u = LOGIN_RE.test(login) ? this.row(login) : undefined;
    const ok = await verifyPassword(password, u?.pw_hash ?? (await dummyPasswordHash()));
    if (!u || !ok || u.disabled === 1) return null;
    return { id: u.id, login: u.login };
  }

  // ── sessions ──
  createSession(user: SessionUser, ip: string, userAgent: string): string {
    const token = randomToken(32);
    const t = Date.now();
    this.db.prepare('DELETE FROM sessions WHERE expires_at <= ?').run(t);
    this.db
      .prepare('INSERT INTO sessions (id_hash, user_id, created_at, expires_at, ip, user_agent) VALUES (?, ?, ?, ?, ?, ?)')
      .run(sha256(token), user.id, now(), t + SESSION_TTL_MS, ip, userAgent.slice(0, 300));
    this.db.prepare('UPDATE users SET last_login_at = ? WHERE id = ?').run(now(), user.id);
    return token;
  }

  session(token: string | undefined): SessionUser | null {
    if (!token || token.length > 128) return null;
    const r = this.db
      .prepare(
        `SELECT u.id, u.login FROM sessions s JOIN users u ON u.id = s.user_id
         WHERE s.id_hash = ? AND s.expires_at > ? AND u.disabled = 0`,
      )
      .get(sha256(token), Date.now()) as SessionUser | undefined;
    return r ?? null;
  }

  endSession(token: string | undefined): void {
    if (token) this.db.prepare('DELETE FROM sessions WHERE id_hash = ?').run(sha256(token));
  }
}
