import { A, useParams, useSearchParams } from '@solidjs/router';
import { type Accessor, type JSX, createEffect, createMemo, createSignal, For, Index, on, onCleanup, Show } from 'solid-js';
import { api, type ComponentDetail, type EnvRow, type Mode } from '../api';
import { confirmSaveRestart, runAction, runSetEnabled } from '../actions';
import { fmtAgo, fmtBytes, fmtPct, fmtTime, since } from '../format';
import { t, type Key } from '../i18n';
import { createPoll } from '../poll';
import { ActionButton, Empty, ErrorNote, JsonTree, Spinner, StateBadge, Switch, toast, toastErr } from '../ui';

const TABS = ['mode', 'env', 'status', 'logs'] as const;
type Tab = (typeof TABS)[number];
const TAB_KEYS: Record<Tab, Key> = { mode: 'tab_mode', env: 'tab_env', status: 'tab_status', logs: 'tab_logs' };

export default function ComponentPage() {
  const params = useParams<{ id: string }>();
  return (
    <Show when={params.id} keyed>
      {(id) => <Detail id={id} />}
    </Show>
  );
}

function Detail(props: { id: string }) {
  const [sp, setSp] = useSearchParams<{ tab?: string }>();
  const tab = (): Tab => (TABS.includes(sp.tab as Tab) ? (sp.tab as Tab) : 'mode');
  const poll = createPoll(() => api.component(props.id), () => 10_000);
  const d = () => poll.data();

  return (
    <div>
      <div class="mb-2 text-xs">
        <A href="/" class="muted hover:underline">
          ← {t('nav_overview')}
        </A>
      </div>

      <Show when={poll.error() && !d()}>
        <ErrorNote>{poll.errorStatus() === 404 ? t('dt_not_found') : t('load_failed', { msg: poll.error() ?? '' })}</ErrorNote>
      </Show>
      <Show when={!d() && !poll.error()}>
        <div class="muted flex items-center gap-2 py-8 text-sm">
          <Spinner /> {t('loading')}
        </div>
      </Show>

      <Show when={d()}>
        {(det) => (
          <>
            <HeaderCard d={det} reload={() => void poll.refresh()} />
            <Show when={poll.error()}>
              <div class="mb-3">
                <ErrorNote>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorNote>
              </div>
            </Show>
            <div class="no-scrollbar mb-3 flex gap-1 overflow-x-auto border-b border-zinc-200 dark:border-zinc-800" role="tablist">
              <For each={TABS}>
                {(x) => (
                  <button
                    role="tab"
                    aria-selected={tab() === x}
                    class="-mb-px border-b-2 px-3 py-1.5 text-[13px] font-medium whitespace-nowrap"
                    classList={{
                      'border-emerald-500 text-zinc-900 dark:text-white': tab() === x,
                      'border-transparent text-zinc-500 hover:text-zinc-800 dark:text-zinc-400 dark:hover:text-zinc-200': tab() !== x,
                    }}
                    onClick={() => setSp({ tab: x === 'mode' ? undefined : x }, { replace: true })}
                  >
                    {t(TAB_KEYS[x])}
                  </button>
                )}
              </For>
            </div>
            <Show when={tab() === 'mode'}>
              <ModeTab d={det} reload={poll.refresh} />
            </Show>
            <Show when={tab() === 'env'}>
              <EnvTab d={det} reload={poll.refresh} />
            </Show>
            <Show when={tab() === 'status'}>
              <StatusTab d={det} reload={poll.refresh} />
            </Show>
            <Show when={tab() === 'logs'}>
              <LogsTab id={props.id} />
            </Show>
          </>
        )}
      </Show>
    </div>
  );
}

function HeaderCard(props: { d: Accessor<ComponentDetail>; reload: () => void }) {
  const c = () => props.d();
  const running = () => c().container?.state === 'running';
  const act = async (a: 'start' | 'stop' | 'restart') => {
    if (await runAction(c(), a)) props.reload();
  };
  return (
    <div class="card mb-3 p-3">
      <div class="flex flex-wrap items-center gap-2">
        <h1 class="text-lg font-semibold">{c().label}</h1>
        <span class="muted mono text-xs">{c().id}</span>
        <StateBadge c={c()} />
        <span class="badge badge-blue">{c().mode ?? t('mode_none')}</span>
        <div class="ml-auto flex items-center gap-2">
          <span class="muted text-xs">{c().enabled ? t('enabled') : t('disabled')}</span>
          <Switch
            checked={c().enabled}
            label={c().enabled ? t('enabled') : t('disabled')}
            onChange={async (v) => {
              if (await runSetEnabled(c(), v)) props.reload();
            }}
          />
        </div>
      </div>
      <Show when={c().health}>
        {(h) => (
          <div class="mt-1.5 text-sm" classList={{ 'text-red-600 dark:text-red-400': !h().ok, 'muted': h().ok }}>
            {h().summary}
          </div>
        )}
      </Show>
      <dl class="mt-2 grid grid-cols-2 gap-x-4 gap-y-1.5 text-xs sm:grid-cols-3 lg:grid-cols-6">
        <Info label={t('version')} value={c().container?.version} mono />
        <Info label={t('dt_image')} value={c().container?.image} mono />
        <Info
          label={t('dt_started')}
          value={c().container?.startedAt ? `${fmtTime(c().container!.startedAt)}${running() ? ` (${since(c().container!.startedAt) ?? ''})` : ''}` : null}
        />
        <Info label={t('cpu')} value={c().stats ? fmtPct(c().stats!.cpuPct) : null} />
        <Info label={t('mem')} value={c().stats ? `${fmtBytes(c().stats!.memBytes)}${c().stats!.memLimit ? ` / ${fmtBytes(c().stats!.memLimit)}` : ''}` : null} />
        <Info label={t('disk')} value={c().disk ? fmtBytes(c().disk!.bytes) : null} />
      </dl>
      <div class="mt-3 flex flex-wrap gap-1.5">
        <ActionButton disabled={running() || !c().container} run={() => act('start')}>
          {t('start')}
        </ActionButton>
        <ActionButton disabled={!running()} run={() => act('stop')}>
          {t('stop')}
        </ActionButton>
        <ActionButton disabled={!c().container} run={() => act('restart')}>
          {t('restart')}
        </ActionButton>
        <Show when={c().id === 'tron-node'}>
          <A href="/node/tron" class="btn btn-ghost text-emerald-700 dark:text-emerald-400">
            {t('open_node_page')} →
          </A>
        </Show>
      </div>
    </div>
  );
}

function Info(props: { label: string; value: string | null | undefined; mono?: boolean }) {
  return (
    <div class="min-w-0">
      <dt class="muted">{props.label}</dt>
      <dd class="truncate" classList={{ mono: props.mono }} title={props.value ?? ''}>
        {props.value || t('na')}
      </dd>
    </div>
  );
}

// ---------------- Mode ----------------

function ModeTab(props: { d: Accessor<ComponentDetail>; reload: () => Promise<void> }) {
  const NONE = '__none__';
  const current = () => props.d().mode ?? NONE;
  const [selected, setSelected] = createSignal<string>(current());
  const [values, setValues] = createSignal<Record<string, string>>({});
  const [busy, setBusy] = createSignal(false);

  const modeOf = (id: string): Mode | undefined => props.d().modes.find((m) => m.id === id);
  const initValues = (id: string) => {
    const m = modeOf(id);
    const v: Record<string, string> = {};
    if (m && id === current()) for (const f of m.fields) if (!f.secret) v[f.name] = props.d().modeFields[f.name] ?? '';
    setValues(v);
  };
  initValues(selected());

  const select = (id: string) => {
    setSelected(id);
    initValues(id);
  };

  const dirty = createMemo(() => {
    if (selected() !== current()) return true;
    const m = modeOf(selected());
    if (!m) return false;
    return m.fields.some((f) => (f.secret ? !!values()[f.name] : (values()[f.name] ?? '') !== (props.d().modeFields[f.name] ?? '')));
  });

  const save = async (restart: boolean) => {
    if (restart && !(await confirmSaveRestart(props.d()))) return;
    const id = selected();
    const m = modeOf(id);
    const fields: Record<string, string> = {};
    if (m)
      for (const f of m.fields) {
        const v = values()[f.name] ?? '';
        // Empty = keep what is stored: always for secrets; for plain fields unless the user cleared a
        // value of the active mode (switching modes must not wipe values remembered for that mode).
        if (!v && (f.secret || id !== current() || !props.d().modeFields[f.name])) continue;
        fields[f.name] = v;
      }
    setBusy(true);
    try {
      await api.setMode(props.d().id, id === NONE ? null : id, fields, restart);
      toast(t('saved'));
      await props.reload();
      setSelected(current());
      initValues(current());
    } catch (e) {
      toastErr(e);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Show when={props.d().modes.length > 0} fallback={<Empty>{t('mode_no_modes')}</Empty>}>
      <p class="muted mb-3 text-sm">{t('mode_intro')}</p>
      <div class="grid grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-4" role="radiogroup" aria-label={t('mode')}>
        <ModeCard id={NONE} label={t('mode_none_label')} desc={t('mode_none_desc')} selected={selected() === NONE} active={current() === NONE} onSelect={select} />
        <For each={props.d().modes}>
          {(m) => (
            <ModeCard
              id={m.id}
              label={m.label}
              desc={m.fields.length ? m.fields.map((f) => f.label).join(', ') : t('mode_no_fields')}
              selected={selected() === m.id}
              active={current() === m.id}
              onSelect={select}
            />
          )}
        </For>
      </div>

      <Show when={modeOf(selected())}>
        {(m) => (
          <div class="card mt-3 space-y-3 p-3">
            <Show when={m().fields.length > 0} fallback={<p class="muted text-sm">{t('mode_no_fields')}</p>}>
              <For each={m().fields}>
                {(f) => {
                  const masked = () => (selected() === current() ? props.d().modeFields[f.name] : undefined);
                  return (
                    <label class="block">
                      <span class="label">
                        {f.label}
                        <Show when={f.required}>
                          <span class="text-red-500"> *</span>
                        </Show>{' '}
                        <span class="mono font-normal opacity-70">({f.name})</span>
                      </span>
                      <input
                        class="input mono"
                        type={f.secret ? 'password' : 'text'}
                        autocomplete={f.secret ? 'new-password' : 'off'}
                        spellcheck={false}
                        placeholder={f.secret ? (masked() ?? f.placeholder ?? '') : (f.placeholder ?? '')}
                        value={values()[f.name] ?? ''}
                        onInput={(e) => setValues({ ...values(), [f.name]: e.currentTarget.value })}
                      />
                      <Show when={f.secret && masked()}>
                        <span class="muted mt-0.5 block text-[11px]">{t('mode_secret_keep')}</span>
                      </Show>
                    </label>
                  );
                }}
              </For>
            </Show>
          </div>
        )}
      </Show>

      <div class="mt-3 flex flex-wrap gap-2">
        <button class="btn btn-primary" disabled={!dirty() || busy()} onClick={() => void save(false)}>
          <Show when={busy()}>
            <Spinner />
          </Show>
          {t('save')}
        </button>
        <button class="btn" disabled={!dirty() || busy()} onClick={() => void save(true)}>
          {t('save_restart')}
        </button>
        <Show when={dirty()}>
          <button class="btn btn-ghost" disabled={busy()} onClick={() => select(current())}>
            {t('env_undo')}
          </button>
        </Show>
      </div>
    </Show>
  );
}

function ModeCard(props: { id: string; label: string; desc: string; selected: boolean; active: boolean; onSelect: (id: string) => void }) {
  return (
    <button
      type="button"
      role="radio"
      aria-checked={props.selected}
      class="card flex flex-col items-start gap-1 p-3 text-left transition-colors"
      classList={{
        '!border-emerald-500 ring-1 ring-emerald-500': props.selected,
        'hover:border-zinc-400 dark:hover:border-zinc-600': !props.selected,
      }}
      onClick={() => props.onSelect(props.id)}
    >
      <div class="flex w-full items-center gap-2">
        <span
          class="inline-block size-3.5 shrink-0 rounded-full border-2"
          classList={{ 'border-emerald-500 bg-emerald-500 shadow-[inset_0_0_0_2px_white] dark:shadow-[inset_0_0_0_2px_#18181b]': props.selected, 'border-zinc-400 dark:border-zinc-600': !props.selected }}
        />
        <span class="font-medium">{props.label}</span>
        <Show when={props.active}>
          <span class="badge badge-green ml-auto">{t('mode_active')}</span>
        </Show>
      </div>
      <span class="muted text-xs">{props.desc}</span>
    </button>
  );
}

// ---------------- Environment ----------------

const KEY_RE = /^[A-Z_][A-Z0-9_]*$/;
const REVEAL_MS = 30_000;

function EnvTab(props: { d: Accessor<ComponentDetail>; reload: () => Promise<void> }) {
  // key → new override (string) or null (drop). Absent = untouched.
  const [draft, setDraft] = createSignal<Record<string, string | null>>({});
  const [editing, setEditing] = createSignal<Record<string, boolean>>({});
  const [revealed, setRevealed] = createSignal<Record<string, string>>({});
  const [newKey, setNewKey] = createSignal('');
  const [newVal, setNewVal] = createSignal('');
  const [keyErr, setKeyErr] = createSignal(false);
  const [busy, setBusy] = createSignal(false);
  const timers = new Map<string, ReturnType<typeof setTimeout>>();
  onCleanup(() => timers.forEach((x) => clearTimeout(x)));

  const rows = createMemo(() => {
    const env = props.d().env;
    const known = new Set(env.map((r) => r.key));
    const extra: EnvRow[] = Object.keys(draft())
      .filter((k) => !known.has(k))
      .map((k) => ({ key: k, default: null, override: null, effective: null, secret: false, source: 'override', description: null }));
    return [...env, ...extra];
  });
  const pending = () => Object.keys(draft()).length;

  const setOverride = (k: string, v: string | null) => setDraft({ ...draft(), [k]: v });
  const undo = (k: string) => {
    const { [k]: _, ...rest } = draft();
    setDraft(rest);
    setEditing({ ...editing(), [k]: false });
  };

  const reveal = async (k: string) => {
    if (revealed()[k] !== undefined) {
      const { [k]: _, ...rest } = revealed();
      setRevealed(rest);
      return;
    }
    try {
      const v = await api.reveal(props.d().id, k);
      setRevealed({ ...revealed(), [k]: v });
      clearTimeout(timers.get(k));
      timers.set(
        k,
        setTimeout(() => {
          const { [k]: _, ...rest } = revealed();
          setRevealed(rest);
        }, REVEAL_MS),
      );
    } catch (e) {
      toastErr(e);
    }
  };

  const addNew = () => {
    const k = newKey().trim().toUpperCase();
    if (!KEY_RE.test(k)) {
      setKeyErr(true);
      return;
    }
    setKeyErr(false);
    setOverride(k, newVal());
    setNewKey('');
    setNewVal('');
  };

  const save = async (restart: boolean) => {
    if (restart && !(await confirmSaveRestart(props.d()))) return;
    setBusy(true);
    try {
      await api.setEnv(props.d().id, draft(), restart);
      toast(t('saved'));
      setDraft({});
      setEditing({});
      await props.reload();
    } catch (e) {
      toastErr(e);
    } finally {
      setBusy(false);
    }
  };

  const grid = 'md:grid md:grid-cols-[minmax(9rem,1.1fr)_minmax(6rem,1fr)_minmax(10rem,1.3fr)_minmax(6rem,1fr)_5.5rem] md:gap-2 md:items-start';

  return (
    <div>
      <div class="card overflow-hidden">
        <div class={`hidden border-b border-zinc-200 px-3 py-1.5 text-xs font-medium text-zinc-500 dark:border-zinc-800 dark:text-zinc-400 ${grid}`}>
          <div>{t('env_key')}</div>
          <div>{t('env_default')}</div>
          <div>{t('env_override')}</div>
          <div>{t('env_effective')}</div>
          <div>{t('env_source')}</div>
        </div>
        <Show when={rows().length > 0} fallback={<Empty>{t('env_no_rows')}</Empty>}>
          <Index each={rows()}>
            {(r) => {
              const k = () => r().key;
              const changed = () => k() in draft();
              const dv = () => draft()[k()];
              return (
                <div
                  class={`space-y-1 border-b border-zinc-100 px-3 py-2 text-[13px] last:border-b-0 md:space-y-0 dark:border-zinc-800/60 ${grid}`}
                  classList={{ 'bg-amber-50 dark:bg-amber-950/20': changed() }}
                >
                  <div class="min-w-0">
                    <div class="mono font-medium break-all">{k()}</div>
                    <Show when={r().description}>
                      <div class="muted text-[11px] leading-snug">{r().description}</div>
                    </Show>
                  </div>
                  <Cell label={t('env_default')}>
                    <Val v={r().default} />
                  </Cell>
                  <Cell label={t('env_override')}>
                    <Show
                      when={editing()[k()] || (changed() && dv() !== null)}
                      fallback={
                        <div class="flex flex-wrap items-center gap-1">
                          <Show when={changed() && dv() === null} fallback={<Val v={r().override} />}>
                            <span class="text-amber-700 line-through dark:text-amber-400">
                              <Val v={r().override} />
                            </span>
                            <span class="badge badge-amber">{t('env_will_drop')}</span>
                          </Show>
                          <Show when={!changed()}>
                            <button class="btn btn-ghost btn-sm" title={t('env_edit_override')} onClick={() => setEditing({ ...editing(), [k()]: true })}>
                              ✎
                            </button>
                            <Show when={r().override !== null}>
                              <button class="btn btn-ghost btn-sm" title={t('env_drop_override')} onClick={() => setOverride(k(), null)}>
                                ✕
                              </button>
                            </Show>
                          </Show>
                          <Show when={changed()}>
                            <button class="btn btn-ghost btn-sm" onClick={() => undo(k())}>
                              {t('env_undo')}
                            </button>
                          </Show>
                        </div>
                      }
                    >
                      <div class="flex items-center gap-1">
                        <input
                          ref={(el) => queueMicrotask(() => el.focus())}
                          class="input mono"
                          type={r().secret ? 'password' : 'text'}
                          autocomplete="off"
                          spellcheck={false}
                          placeholder={r().secret ? (r().override ?? t('env_secret_new')) : ''}
                          value={dv() ?? (r().secret ? '' : (r().override ?? ''))}
                          onInput={(e) => setOverride(k(), e.currentTarget.value)}
                        />
                        <button class="btn btn-ghost btn-sm" title={t('env_undo')} onClick={() => undo(k())}>
                          ↺
                        </button>
                      </div>
                    </Show>
                  </Cell>
                  <Cell label={t('env_effective')}>
                    <div class="flex items-start gap-1">
                      <span class="min-w-0 flex-1">
                        <Show when={revealed()[k()] !== undefined} fallback={<Val v={r().effective} />}>
                          <span class="mono break-all text-amber-700 dark:text-amber-300">{revealed()[k()] || '""'}</span>
                        </Show>
                      </span>
                      <Show when={r().secret && r().effective}>
                        <button class="btn btn-ghost btn-sm shrink-0" onClick={() => void reveal(k())}>
                          {revealed()[k()] !== undefined ? t('env_hide') : t('env_reveal')}
                        </button>
                      </Show>
                    </div>
                  </Cell>
                  <Cell label={t('env_source')}>
                    <SourceBadge s={r().source} />
                  </Cell>
                </div>
              );
            }}
          </Index>
        </Show>
      </div>

      <div class="card mt-3 p-3">
        <div class="section-title">{t('env_add')}</div>
        <div class="flex flex-col gap-2 sm:flex-row">
          <input
            class="input mono sm:max-w-64"
            placeholder={t('env_new_key')}
            spellcheck={false}
            autocapitalize="characters"
            value={newKey()}
            onInput={(e) => {
              setNewKey(e.currentTarget.value);
              setKeyErr(false);
            }}
            onKeyDown={(e) => e.key === 'Enter' && addNew()}
          />
          <input
            class="input mono"
            placeholder={t('env_new_value')}
            spellcheck={false}
            value={newVal()}
            onInput={(e) => setNewVal(e.currentTarget.value)}
            onKeyDown={(e) => e.key === 'Enter' && addNew()}
          />
          <button class="btn" onClick={addNew} disabled={!newKey().trim()}>
            {t('add')}
          </button>
        </div>
        <Show when={keyErr()}>
          <p class="mt-1 text-xs text-red-600 dark:text-red-400">{t('env_bad_key')}</p>
        </Show>
        <p class="muted mt-1 text-[11px]">{t('env_empty_unsets')}</p>
      </div>

      <div class="sticky bottom-0 mt-3 flex flex-wrap items-center gap-2 bg-zinc-100/90 py-2 backdrop-blur dark:bg-zinc-950/90">
        <button class="btn btn-primary" disabled={!pending() || busy()} onClick={() => void save(false)}>
          <Show when={busy()}>
            <Spinner />
          </Show>
          {t('save')}
        </button>
        <button class="btn" disabled={!pending() || busy()} onClick={() => void save(true)}>
          {t('save_restart')}
        </button>
        <Show when={pending()}>
          <span class="text-xs text-amber-700 dark:text-amber-400">{t('env_pending', { n: pending() })}</span>
          <button
            class="btn btn-ghost btn-sm"
            onClick={() => {
              setDraft({});
              setEditing({});
            }}
          >
            {t('env_undo')}
          </button>
        </Show>
      </div>
    </div>
  );
}

function Cell(props: { label: string; children: JSX.Element }) {
  return (
    <div class="flex min-w-0 gap-2 md:block">
      <span class="muted w-28 shrink-0 text-xs md:hidden">{props.label}</span>
      <div class="min-w-0 flex-1">{props.children}</div>
    </div>
  );
}

function Val(props: { v: string | null }) {
  return (
    <Show when={props.v !== null} fallback={<span class="muted">{t('na')}</span>}>
      <span class="mono break-all">{props.v === '' ? <span class="muted">""</span> : props.v}</span>
    </Show>
  );
}

function SourceBadge(props: { s: EnvRow['source'] }) {
  const cls = () => (props.s === 'override' ? 'badge-amber' : props.s === 'mode' ? 'badge-blue' : props.s === 'tenants' ? 'badge-violet' : 'badge-grey');
  const key = (): Key => (props.s === 'override' ? 'src_override' : props.s === 'mode' ? 'src_mode' : props.s === 'tenants' ? 'src_tenants' : 'src_compose');
  return <span class={`badge ${cls()}`}>{t(key())}</span>;
}

// ---------------- Status ----------------

function StatusTab(props: { d: Accessor<ComponentDetail>; reload: () => Promise<void> }) {
  // Snapshot: the 10 s poll must not collapse what the user expanded.
  const [snap, setSnap] = createSignal<unknown>(props.d().status);
  const [meta, setMeta] = createSignal({ error: props.d().statusError, at: props.d().statusAt });
  const [open, setOpen] = createSignal(true);
  const [busy, setBusy] = createSignal(false);
  return (
    <div class="card p-3">
      <div class="mb-2 flex flex-wrap items-center gap-2">
        <span class="section-title mr-auto mb-0">{t('status_raw')}</span>
        <button class="btn btn-sm" onClick={() => setOpen(true)}>
          {t('expand_all')}
        </button>
        <button class="btn btn-sm" onClick={() => setOpen(false)}>
          {t('collapse_all')}
        </button>
        <button
          class="btn btn-sm"
          disabled={busy()}
          onClick={async () => {
            setBusy(true);
            await props.reload();
            setSnap(() => props.d().status);
            setMeta({ error: props.d().statusError, at: props.d().statusAt });
            setBusy(false);
          }}
        >
          <Show when={busy()}>
            <Spinner />
          </Show>
          {t('refresh')}
        </button>
      </div>
      <Show when={meta().at}>
        <p class="muted mb-2 text-xs" title={fmtTime(meta().at)}>
          {t('status_at', { x: fmtAgo(meta().at) })}
        </p>
      </Show>
      <Show when={meta().error}>
        <div class="mb-2">
          <ErrorNote>{meta().error}</ErrorNote>
        </div>
      </Show>
      <Show when={snap() !== null && snap() !== undefined} fallback={<Empty>{t('status_none')}</Empty>}>
        <div class="max-h-[70vh] overflow-auto rounded bg-zinc-50 p-2 dark:bg-zinc-950">
          <JsonTree value={snap()} open={open()} />
        </div>
      </Show>
    </div>
  );
}

// ---------------- Logs ----------------

// eslint-disable-next-line no-control-regex
const ANSI = /\x1b\[[0-9;]*[A-Za-z]/g;

function LogsTab(props: { id: string }) {
  const [follow, setFollow] = createSignal(false);
  const [filter, setFilter] = createSignal('');
  const poll = createPoll(() => api.logs(props.id, 300), () => (follow() ? 5000 : false));
  let box: HTMLDivElement | undefined;

  const lines = createMemo(() => {
    const all = (poll.data() ?? []).map((l) => l.replace(ANSI, ''));
    const f = filter().trim().toLowerCase();
    return f ? all.filter((l) => l.toLowerCase().includes(f)) : all;
  });

  const toBottom = () => queueMicrotask(() => box && (box.scrollTop = box.scrollHeight));
  createEffect(on(lines, () => (follow() || !filter()) && toBottom()));

  const tone = (l: string) => {
    const s = l.toLowerCase();
    if (/\b(error|fatal|panic|exception)\b/.test(s)) return 'text-red-400';
    if (/\b(warn|warning)\b/.test(s)) return 'text-amber-300';
    return '';
  };

  return (
    <div class="card p-3">
      <div class="mb-2 flex flex-wrap items-center gap-2">
        <input class="input max-w-xs" placeholder={t('filter')} value={filter()} onInput={(e) => setFilter(e.currentTarget.value)} />
        <label class="flex items-center gap-1.5 text-[13px]">
          <Switch checked={follow()} onChange={setFollow} label={t('logs_follow')} />
          {t('logs_follow')}
        </label>
        <button class="btn btn-sm" disabled={poll.loading()} onClick={() => void poll.refresh()}>
          <Show when={poll.loading()}>
            <Spinner />
          </Show>
          {t('refresh')}
        </button>
        <span class="muted ml-auto text-xs">{t('logs_lines', { n: lines().length })}</span>
      </div>
      <Show when={poll.error()}>
        <div class="mb-2">
          <ErrorNote>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorNote>
        </div>
      </Show>
      <div ref={box} class="mono h-[65vh] overflow-auto rounded bg-zinc-950 p-2 text-[12px] leading-[1.45] text-zinc-200">
        <Show when={lines().length > 0} fallback={<div class="text-zinc-500">{poll.data() ? t('logs_empty') : t('loading')}</div>}>
          <For each={lines()}>{(l) => <div class={`break-all whitespace-pre-wrap ${tone(l)}`}>{l || ' '}</div>}</For>
        </Show>
      </div>
    </div>
  );
}
