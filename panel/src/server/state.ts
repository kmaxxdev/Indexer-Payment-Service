// Stored per-component state: enabled flag, active mode + its fields, manual env overrides.
// Mode fields (all modes, so switching back keeps them) and override values are AES-GCM encrypted.

import type { ComponentDef } from './components.ts';
import { decrypt, encrypt } from './crypto.ts';
import { now, type DB } from './db.ts';
import { invalidValue, renderModeEnv, validKey } from './overlay.ts';
import { isReservedKey, isTenantKey, validateSetting } from './components.ts';
import { silentLogger, type Logger } from './log.ts';
import { isMasked, maskValue } from './mask.ts';
import { HttpError } from './errors.ts';

export type StateRow = {
  /** null = never switched in the panel: the compose default (HUB_DISABLED) applies */
  enabled: boolean | null;
  mode: string | null;
  /** modeId → field → value */
  fields: Record<string, Record<string, string>>;
};

export class StateStore {
  private readonly db: DB;
  private readonly key: Buffer;
  private readonly log: Logger;
  constructor(db: DB, key: Buffer, log: Logger = silentLogger) {
    this.db = db;
    this.key = key;
    this.log = log;
  }

  /** null when the component has no row yet (compose defaults apply). */
  get(id: string): StateRow | null {
    const r = this.db.prepare('SELECT enabled, enabled_set, mode, mode_fields_enc FROM component_state WHERE id = ?').get(id) as
      | { enabled: number; enabled_set: number; mode: string | null; mode_fields_enc: string | null }
      | undefined;
    if (!r) return null;
    let fields: StateRow['fields'] = {};
    if (r.mode_fields_enc) {
      try {
        fields = JSON.parse(decrypt(this.key, r.mode_fields_enc)) as StateRow['fields'];
      } catch {
        this.log.error(`${id}: the saved mode fields cannot be decrypted (HUB_MASTER_KEY changed?); they are ignored`);
      }
    }
    return { enabled: r.enabled_set === 1 ? r.enabled === 1 : null, mode: r.mode, fields };
  }

  private upsert(id: string, s: StateRow, actor: string | null): void {
    const enc = Object.keys(s.fields).length ? encrypt(this.key, JSON.stringify(s.fields)) : null;
    this.db
      .prepare(
        `INSERT INTO component_state (id, enabled, enabled_set, mode, mode_fields_enc, updated_at, updated_by) VALUES (?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(id) DO UPDATE SET enabled = excluded.enabled, enabled_set = excluded.enabled_set, mode = excluded.mode,
           mode_fields_enc = excluded.mode_fields_enc, updated_at = excluded.updated_at, updated_by = excluded.updated_by`,
      )
      .run(id, s.enabled === false ? 0 : 1, s.enabled === null ? 0 : 1, s.mode, enc, now(), actor);
  }

  /** The row, or a fresh one that leaves the on/off state to the compose default. */
  getOrDefault(id: string): StateRow {
    return this.get(id) ?? { enabled: null, mode: null, fields: {} };
  }

  setEnabled(id: string, enabled: boolean, actor: string | null): void {
    const s = this.getOrDefault(id);
    this.upsert(id, { ...s, enabled }, actor);
  }

  /**
   * Switch the mode. `input` fields: absent or the masked form of the saved value = keep,
   * '' = clear, anything else = set. Returns the names of fields that changed.
   */
  setMode(comp: ComponentDef, mode: string | null, input: Record<string, unknown>, actor: string | null): string[] {
    const s = this.getOrDefault(comp.id);
    if (mode === null) {
      this.upsert(comp.id, { ...s, mode: null }, actor);
      return [];
    }
    const def = comp.modes.find((m) => m.id === mode);
    if (!def) throw new HttpError(400, 'unknown_mode', `${comp.id} has no mode ${JSON.stringify(mode)}`);
    const prev = s.fields[mode] ?? {};
    const next: Record<string, string> = {};
    const changed: string[] = [];
    for (const f of def.fields) {
      const raw = input[f.name];
      let v = prev[f.name] ?? '';
      if (raw !== undefined && raw !== null) {
        if (typeof raw !== 'string') throw new HttpError(400, 'bad_field', `field ${f.name} must be a string`);
        const t = raw.trim();
        const keep = isMasked(t) && prev[f.name] !== undefined && maskValue(prev[f.name]!) === t;
        if (!keep) {
          const bad = invalidValue(t);
          if (bad) throw new HttpError(400, 'bad_field', `field ${f.name}: ${bad}`);
          if (isMasked(t)) throw new HttpError(400, 'bad_field', `field ${f.name}: enter the value, not its masked form`);
          if (t !== v) changed.push(f.name);
          v = t;
        }
      }
      if (f.required && v === '') throw new HttpError(400, 'missing_field', `field ${f.name} is required for mode ${mode}`);
      if (v !== '') next[f.name] = v;
    }
    for (const k of Object.keys(input)) {
      if (!def.fields.some((f) => f.name === k)) throw new HttpError(400, 'bad_field', `mode ${mode} has no field ${k}`);
    }
    this.upsert(comp.id, { ...s, mode, fields: { ...s.fields, [mode]: next } }, actor);
    return changed;
  }

  /** The active mode's env (values '' = unset), or {} when no mode is active. */
  modeEnv(comp: ComponentDef, s: StateRow | null): Record<string, string> {
    if (!s?.mode) return {};
    const def = comp.modes.find((m) => m.id === s.mode);
    if (!def) return {};
    return renderModeEnv(comp, def, s.fields[s.mode] ?? {});
  }

  overrides(id: string): Record<string, string> {
    const rows = this.db.prepare('SELECT key, value_enc FROM env_overrides WHERE component = ? ORDER BY key').all(id) as { key: string; value_enc: string }[];
    const out: Record<string, string> = {};
    for (const r of rows) {
      try {
        out[r.key] = decrypt(this.key, r.value_enc);
      } catch {
        this.log.error(`${id}: the override of ${r.key} cannot be decrypted (HUB_MASTER_KEY changed?); it is skipped`);
      }
    }
    return out;
  }

  /** `set`: KEY → value (string, '' = unset in the component) or null (drop the override). */
  setOverrides(id: string, set: Record<string, unknown>, actor: string | null): { set: string[]; dropped: string[] } {
    const entries = Object.entries(set);
    if (entries.length === 0) throw new HttpError(400, 'bad_request', 'nothing to change');
    if (entries.length > 200) throw new HttpError(400, 'bad_request', 'too many keys');
    for (const [k, v] of entries) {
      if (!validKey(k)) throw new HttpError(400, 'bad_key', `invalid env key ${JSON.stringify(k)} (must match ^[A-Z_][A-Z0-9_]*$)`);
      if (isReservedKey(k)) throw new HttpError(400, 'reserved_key', `${k} cannot be overridden from the panel`);
      // dropping a stale one (from before v2) is allowed
      if (isTenantKey(k) && v !== null)
        throw new HttpError(400, 'managed_key', `${k} is generated from the Projects page (tenants): edit the project instead of overriding it`);
      if (v !== null && typeof v !== 'string') throw new HttpError(400, 'bad_value', `${k}: value must be a string or null`);
      if (typeof v === 'string') {
        const bad = invalidValue(v);
        if (bad) throw new HttpError(400, 'bad_value', `${k}: ${bad}`);
        if (isMasked(v)) throw new HttpError(400, 'bad_value', `${k}: enter the value, not its masked form`);
        const bad2 = validateSetting(id, k, v);
        if (bad2) throw new HttpError(400, 'bad_value', `${k}: ${bad2}`);
      }
    }
    const res = { set: [] as string[], dropped: [] as string[] };
    this.db.exec('BEGIN');
    try {
      for (const [k, v] of entries) {
        if (v === null) {
          this.db.prepare('DELETE FROM env_overrides WHERE component = ? AND key = ?').run(id, k);
          res.dropped.push(k);
        } else {
          this.db
            .prepare(
              `INSERT INTO env_overrides (component, key, value_enc, updated_at, updated_by) VALUES (?, ?, ?, ?, ?)
               ON CONFLICT(component, key) DO UPDATE SET value_enc = excluded.value_enc, updated_at = excluded.updated_at, updated_by = excluded.updated_by`,
            )
            .run(id, k, encrypt(this.key, v as string), now(), actor);
          res.set.push(k);
        }
      }
      this.db.exec('COMMIT');
    } catch (e) {
      this.db.exec('ROLLBACK');
      throw e;
    }
    return res;
  }
}
