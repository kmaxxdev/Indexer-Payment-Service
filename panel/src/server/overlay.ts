// Config precedence: container (compose) env < active mode template < tenants (generated from the
// projects) < manual overrides.
// Pure functions here; the stored state lives in state.ts.

import { LIST_KEYS, publicRpcFor, type ComponentDef } from './components.ts';
import { isSecretKey, maskIf } from './mask.ts';
import type { EnvRow, ModeDef } from '../shared/types.ts';

export const KEY_RE = /^[A-Z_][A-Z0-9_]*$/;
export const MAX_KEY_LEN = 128;
export const MAX_VALUE_LEN = 64 * 1024;

export function validKey(key: string): boolean {
  return key.length <= MAX_KEY_LEN && KEY_RE.test(key);
}

/** Why a value cannot go into the overlay, or null when it can. One line per variable: no CR/LF/NUL. */
export function invalidValue(v: string): string | null {
  if (v.length > MAX_VALUE_LEN) return `longer than ${MAX_VALUE_LEN} characters`;
  if (/[\r\n\0]/.test(v)) return 'contains a line break or NUL';
  return null;
}

/** POSIX single quoting: every ' becomes '\'' */
export function shellQuote(v: string): string {
  return `'${v.replaceAll("'", `'\\''`)}'`;
}

export function exportLine(key: string, value: string): string {
  if (!validKey(key)) throw new Error(`invalid env key ${JSON.stringify(key)}`);
  if (invalidValue(value)) throw new Error(`invalid value for ${key}: ${invalidValue(value)}`);
  return value === '' ? `unset ${key}` : `export ${key}=${shellQuote(value)}`;
}

export function parseContainerEnv(env: string[] | null | undefined): Record<string, string> {
  const out: Record<string, string> = {};
  for (const line of env ?? []) {
    const i = line.indexOf('=');
    if (i <= 0) continue;
    out[line.slice(0, i)] = line.slice(i + 1);
  }
  return out;
}

/** Fill a mode's env templates: {field} from the saved fields, {public} from the registry. '' = unset. */
export function renderModeEnv(comp: Pick<ComponentDef, 'id'>, mode: ModeDef, fields: Record<string, string>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [key, tpl] of Object.entries(mode.env)) {
    let v = tpl.replace(/\{([a-z_]+)\}/g, (_, name: string) => (name === 'public' ? publicRpcFor(comp.id) : (fields[name] ?? '')));
    if (LIST_KEYS.has(key))
      v = v
        .split(',')
        .map((s) => s.trim())
        .filter(Boolean)
        .join(',');
    out[key] = v;
  }
  return out;
}

export type EffectiveEntry = { value: string | null; source: EnvRow['source'] };

/** compose < mode < tenants < overrides; '' in mode/tenants/overrides means unset (value null). */
export function effectiveEnv(
  compose: Record<string, string>,
  modeEnv: Record<string, string>,
  overrides: Record<string, string>,
  tenants: Record<string, string> = {},
): Map<string, EffectiveEntry> {
  const m = new Map<string, EffectiveEntry>();
  for (const [k, v] of Object.entries(compose)) m.set(k, { value: v, source: 'compose' });
  for (const [k, v] of Object.entries(modeEnv)) m.set(k, { value: v === '' ? null : v, source: 'mode' });
  for (const [k, v] of Object.entries(tenants)) {
    // an unset of a key nobody set is no information: leave it out of the table
    if (v === '' && !m.has(k)) continue;
    m.set(k, { value: v === '' ? null : v, source: 'tenants' });
  }
  for (const [k, v] of Object.entries(overrides)) m.set(k, { value: v === '' ? null : v, source: 'override' });
  return m;
}

/** The value a component sees for `key` (null = unset). */
export function effectiveValue(eff: Map<string, EffectiveEntry>, key: string): string | null {
  return eff.get(key)?.value ?? null;
}

/**
 * The /internal/env body: mode + tenants + override keys only (never the compose env), sorted, and
 * the HUB_DISABLED flag when the component has a state row (disabled: true/false; null = no row).
 */
export function wrapperBody(
  id: string,
  mode: string | null,
  modeEnv: Record<string, string>,
  overrides: Record<string, string>,
  disabled: boolean | null,
  tenants: Record<string, string> = {},
): string {
  const merged: Record<string, string> = { ...modeEnv, ...tenants, ...overrides };
  delete merged.HUB_DISABLED;
  const lines = [`# indexer-hub overlay for ${id}${mode ? ` (mode ${mode})` : ''}`];
  for (const key of Object.keys(merged).sort()) {
    if (!validKey(key) || invalidValue(merged[key]!)) {
      lines.push(`# skipped an invalid entry`);
      continue;
    }
    lines.push(exportLine(key, merged[key]!));
  }
  if (disabled === true) lines.push(`export HUB_DISABLED='1'`);
  else if (disabled === false) lines.push('unset HUB_DISABLED');
  return lines.join('\n') + '\n';
}

/**
 * The env table of the detail view: known keys, container keys, mode keys, generated tenant keys
 * (only those with a value or shadowing a container key), override keys.
 */
export function envRows(
  comp: Pick<ComponentDef, 'env'>,
  compose: Record<string, string>,
  modeEnv: Record<string, string>,
  overrides: Record<string, string>,
  tenants: Record<string, string> = {},
  tenantNotes: Record<string, string> = {},
): EnvRow[] {
  const eff = effectiveEnv(compose, modeEnv, overrides, tenants);
  const keys = new Set([
    ...Object.keys(comp.env),
    ...Object.keys(compose),
    ...Object.keys(modeEnv),
    ...Object.keys(tenants).filter((k) => eff.get(k)?.source === 'tenants'),
    ...Object.keys(overrides),
  ]);
  const rows: EnvRow[] = [];
  for (const key of keys) {
    const secret = isSecretKey(key);
    const e = eff.get(key);
    rows.push({
      key,
      default: maskIf(secret, compose[key] ?? null),
      override: maskIf(secret, overrides[key] ?? null),
      effective: maskIf(secret, e?.value ?? null),
      secret,
      source: e?.source ?? 'compose',
      description: comp.env[key] ?? tenantNotes[key] ?? null,
    });
  }
  const known = (k: string) => (k in comp.env ? 0 : 1);
  return rows.sort((a, b) => known(a.key) - known(b.key) || a.key.localeCompare(b.key));
}
