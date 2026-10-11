import { createMemo, createSignal, For, Show } from 'solid-js';
import { api, type ApplyResult, type Route, type RouteInput, type Token } from '../api';
import { fmtAgo, fmtTime } from '../format';
import { t } from '../i18n';
import { createPoll } from '../poll';
import { ActionButton, confirmAction, Empty, ErrorNote, Field, PageHeader, SidePanel, Spinner, Switch, ToneBadge, toast, toastErr } from '../ui';

/** Known upstreams (docs/PLAN.md components registry). */
const UPSTREAMS: { value: string; hint: string }[] = [
  { value: 'tron-node:8090', hint: 'TRON node HTTP (/wallet)' },
  { value: 'tron-node:8091', hint: 'TRON node solidity (/walletsolidity)' },
  { value: 'tron-indexer:21040', hint: 'TRON indexer' },
  { value: 'sol-indexer:21041', hint: 'Solana indexer' },
  { value: 'ton-indexer:21042', hint: 'TON indexer' },
  { value: 'ethereum-indexer:21043', hint: 'Ethereum indexer' },
  { value: 'bsc-indexer:21044', hint: 'BNB Chain indexer' },
  { value: 'polygon-indexer:21045', hint: 'Polygon indexer' },
  { value: 'base-indexer:21046', hint: 'Base indexer' },
  { value: 'arbitrum-indexer:21047', hint: 'Arbitrum indexer' },
  { value: 'optimism-indexer:21048', hint: 'Optimism indexer' },
  { value: 'pumpfun-observer:9090', hint: 'pump.fun observer' },
];
const CUSTOM = '__custom__';

const IPV4 = /^(25[0-5]|2[0-4]\d|1?\d?\d)(\.(25[0-5]|2[0-4]\d|1?\d?\d)){3}(\/(3[0-2]|[12]?\d))?$/;
const IPV6 = /^[0-9a-fA-F:]+(\/(12[0-8]|1[01]\d|\d?\d))?$/;
const isCidr = (s: string) => IPV4.test(s) || (s.includes(':') && IPV6.test(s));

const blank = (): RouteInput => ({
  host: '',
  path_prefix: '/',
  strip_prefix: false,
  upstream: UPSTREAMS[0].value,
  auth: 'none',
  auth_header: 'X-Hub-Token',
  token_ids: [],
  allow_ips: [],
  enabled: true,
  note: '',
});

export default function RoutesPage() {
  const poll = createPoll(() => api.routes());
  const tokens = createPoll(() => api.tokens());
  const [lastApply, setLastApply] = createSignal<ApplyResult | null>(null);
  const [editing, setEditing] = createSignal<{ id: string | null; draft: RouteInput } | null>(null);

  // The newest of: what the server reports (it also re-pushes on every route change) and our own apply.
  const apply = () => {
    const mine = lastApply();
    const srv = poll.data()?.lastApply ?? null;
    if (!mine || !srv) return mine ?? srv;
    return (srv.at ?? '') > (mine.at ?? '') ? srv : mine;
  };
  const rows = createMemo(() =>
    [...(poll.data()?.routes ?? [])].sort((a, b) => a.host.localeCompare(b.host) || b.path_prefix.length - a.path_prefix.length || a.path_prefix.localeCompare(b.path_prefix)),
  );
  const tokenName = (id: string) => tokens.data()?.find((x) => x.id === id)?.name ?? id;

  const toInput = (r: Route): RouteInput => {
    const { id: _, ...rest } = r;
    return { ...rest, token_ids: [...r.token_ids], allow_ips: [...r.allow_ips] };
  };

  const toggle = async (r: Route, enabled: boolean) => {
    if (!enabled) {
      const ok = await confirmAction({ title: t('cf_disable_title', { name: `${r.host}${r.path_prefix}` }), body: t('rt_delete_body'), confirmLabel: t('disable') });
      if (!ok) return;
    }
    try {
      await api.updateRoute(r.id, { ...toInput(r), enabled });
      await poll.refresh();
    } catch (e) {
      toastErr(e);
    }
  };

  const del = async (r: Route) => {
    const ok = await confirmAction({ title: t('rt_delete_title', { name: `${r.host}${r.path_prefix}` }), body: t('rt_delete_body'), confirmLabel: t('delete') });
    if (!ok) return;
    try {
      await api.deleteRoute(r.id);
      toast(t('done'));
      setEditing(null);
      await poll.refresh();
    } catch (e) {
      toastErr(e);
    }
  };

  const runApply = async () => {
    try {
      const r = await api.applyRoutes();
      setLastApply(r);
      if (r.ok) toast(t('rt_apply_ok'));
      else toast(`${t('rt_apply_fail')}: ${r.error ?? ''}`, 'err');
    } catch (e) {
      setLastApply({ ok: false, at: new Date().toISOString(), error: e instanceof Error ? e.message : String(e) });
      toastErr(e);
    }
  };

  return (
    <div>
      <PageHeader title={t('rt_title')} sub={t('rt_intro')}>
        <button class="btn" onClick={() => setEditing({ id: null, draft: blank() })}>
          + {t('rt_new')}
        </button>
        <ActionButton class="btn-primary" run={runApply}>
          {t('rt_apply')}
        </ActionButton>
      </PageHeader>

      <div class="card mb-3 flex flex-wrap items-center gap-2 px-3 py-2 text-[12.5px]">
        <span class="muted">{t('rt_last_apply')}:</span>
        <Show when={apply()} fallback={<span class="muted">{t('rt_never_applied')}</span>}>
          {(a) => (
            <>
              <ToneBadge tone={a().ok ? 'green' : 'red'}>{a().ok ? t('rt_apply_ok') : t('rt_apply_fail')}</ToneBadge>
              <Show when={a().at}>
                <span title={fmtTime(a().at)}>{fmtAgo(a().at)}</span>
              </Show>
              <Show when={a().error}>
                <span class="mono break-all text-red-600 dark:text-red-400">{a().error}</span>
              </Show>
            </>
          )}
        </Show>
      </div>

      <Show when={poll.error()}>
        <div class="mb-3">
          <ErrorNote>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorNote>
        </div>
      </Show>

      <div class="card overflow-x-auto">
        <Show
          when={poll.data()}
          fallback={
            <div class="muted flex items-center gap-2 p-4 text-sm">
              <Spinner /> {t('loading')}
            </div>
          }
        >
          <Show when={rows().length > 0} fallback={<Empty>{t('rt_empty')}</Empty>}>
            <table class="tbl">
              <thead>
                <tr>
                  <th>{t('rt_host')}</th>
                  <th>{t('rt_path')}</th>
                  <th>{t('rt_upstream')}</th>
                  <th>{t('rt_auth')}</th>
                  <th>{t('rt_ips')}</th>
                  <th>{t('rt_enabled')}</th>
                  <th />
                </tr>
              </thead>
              <tbody>
                <For each={rows()}>
                  {(r) => (
                    <tr class="cursor-pointer hover:bg-zinc-50 dark:hover:bg-zinc-800/40" classList={{ 'opacity-60': !r.enabled }} onClick={() => setEditing({ id: r.id, draft: toInput(r) })}>
                      <td class="mono whitespace-nowrap">{r.host || <span class="muted">{t('rt_any_host')}</span>}</td>
                      <td class="mono whitespace-nowrap">
                        {r.path_prefix}
                        <Show when={r.strip_prefix}>
                          <span class="badge badge-grey ml-1" title={t('rt_strip')}>
                            strip
                          </span>
                        </Show>
                      </td>
                      <td class="mono whitespace-nowrap">{r.upstream}</td>
                      <td>
                        <Show when={r.auth === 'token'} fallback={<span class="muted">{t('rt_auth_none')}</span>}>
                          <span class="badge badge-violet" title={r.token_ids.map(tokenName).join(', ')}>
                            {r.auth_header} · {t('rt_tokens_n', { n: r.token_ids.length })}
                          </span>
                        </Show>
                      </td>
                      <td class="mono text-[12.5px]">
                        <Show when={r.allow_ips.length > 0} fallback={<span class="muted">{t('rt_any')}</span>}>
                          {r.allow_ips.join(', ')}
                        </Show>
                      </td>
                      <td onClick={(e) => e.stopPropagation()}>
                        <Switch checked={r.enabled} label={t('rt_enabled')} onChange={(v) => void toggle(r, v)} />
                      </td>
                      <td class="text-right whitespace-nowrap">
                        <button
                          class="btn btn-ghost btn-sm"
                          onClick={(e) => {
                            e.stopPropagation();
                            void del(r);
                          }}
                        >
                          {t('delete')}
                        </button>
                      </td>
                    </tr>
                  )}
                </For>
              </tbody>
            </table>
          </Show>
        </Show>
      </div>

      <Show when={(poll.data()?.system.length ?? 0) > 0}>
        <SystemRoutes routes={poll.data()!.system} />
      </Show>

      <Show when={editing()}>
        {(ed) => (
          <RouteForm
            id={ed().id}
            initial={ed().draft}
            tokens={tokens.data() ?? []}
            upstreams={poll.data()?.upstreams ?? []}
            onClose={() => setEditing(null)}
            onDelete={ed().id ? () => void del(rows().find((x) => x.id === ed().id)!) : undefined}
            onSaved={async () => {
              setEditing(null);
              await poll.refresh();
            }}
          />
        )}
      </Show>
    </div>
  );
}

function RouteForm(props: { id: string | null; initial: RouteInput; tokens: Token[]; upstreams: string[]; onClose: () => void; onSaved: () => Promise<void>; onDelete?: () => void }) {
  const init = props.initial;
  // Built-in list plus whatever the server offers (e.g. the Dragonfly ports).
  const choices = [...UPSTREAMS, ...props.upstreams.filter((u) => !UPSTREAMS.some((x) => x.value === u)).map((u) => ({ value: u, hint: '' }))];
  const known = choices.some((u) => u.value === init.upstream);
  const [d, setD] = createSignal<RouteInput>({ ...init });
  const [upSel, setUpSel] = createSignal(known ? init.upstream : CUSTOM);
  const [custom, setCustom] = createSignal(known ? '' : init.upstream);
  const [ips, setIps] = createSignal(init.allow_ips.join('\n'));
  const [err, setErr] = createSignal<string | null>(null);
  const [busy, setBusy] = createSignal(false);
  const set = <K extends keyof RouteInput>(k: K, v: RouteInput[K]) => setD({ ...d(), [k]: v });

  const toggleToken = (id: string, on: boolean) => {
    const cur = new Set(d().token_ids);
    if (on) cur.add(id);
    else cur.delete(id);
    set('token_ids', [...cur]);
  };

  const save = async () => {
    setErr(null);
    const host = d().host.trim().toLowerCase(); // '' = any host
    const upstream = upSel() === CUSTOM ? custom().trim() : upSel();
    if (!upstream) return setErr(t('rt_need_upstream'));
    const allow = ips()
      .split(/[\n,]+/)
      .map((s) => s.trim())
      .filter(Boolean);
    const bad = allow.find((s) => !isCidr(s));
    if (bad) return setErr(t('rt_bad_cidr', { v: bad }));
    let path = d().path_prefix.trim() || '/';
    if (!path.startsWith('/')) path = `/${path}`;
    const body: RouteInput = {
      ...d(),
      host,
      path_prefix: path,
      upstream,
      allow_ips: allow,
      auth_header: d().auth_header.trim() || 'X-Hub-Token',
      token_ids: d().auth === 'token' ? d().token_ids : [],
      note: d().note.trim(),
    };
    setBusy(true);
    try {
      if (props.id) await api.updateRoute(props.id, body);
      else await api.createRoute(body);
      toast(t('saved'));
      await props.onSaved();
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <SidePanel
      open
      title={props.id ? t('rt_edit') : t('rt_new')}
      onClose={props.onClose}
      footer={
        <>
          <Show when={props.onDelete}>
            <button class="btn btn-ghost mr-auto text-red-600 dark:text-red-400" onClick={() => props.onDelete?.()}>
              {t('delete')}
            </button>
          </Show>
          <button class="btn" onClick={props.onClose}>
            {t('cancel')}
          </button>
          <button class="btn btn-primary" disabled={busy()} onClick={() => void save()}>
            <Show when={busy()}>
              <Spinner />
            </Show>
            {t('save')}
          </button>
        </>
      }
    >
      <Field label={t('rt_host')}>
        <input class="input mono" placeholder={`node.example.com · ${t('rt_any_host')}`} autocapitalize="none" spellcheck={false} value={d().host} onInput={(e) => set('host', e.currentTarget.value)} />
      </Field>
      <Field label={t('rt_path')}>
        <input class="input mono" placeholder="/" spellcheck={false} value={d().path_prefix} onInput={(e) => set('path_prefix', e.currentTarget.value)} />
      </Field>
      <label class="flex items-center gap-2 text-[13px]">
        <input type="checkbox" class="accent-accent" checked={d().strip_prefix} onChange={(e) => set('strip_prefix', e.currentTarget.checked)} />
        {t('rt_strip')}
      </label>
      <Field label={t('rt_upstream')}>
        <select class="input mono" value={upSel()} onChange={(e) => setUpSel(e.currentTarget.value)}>
          <For each={choices}>
            {(u) => (
              <option value={u.value}>
                {u.hint ? `${u.value} — ${u.hint}` : u.value}
              </option>
            )}
          </For>
          <option value={CUSTOM}>{t('rt_custom')}</option>
        </select>
      </Field>
      <Show when={upSel() === CUSTOM}>
        <input class="input mono" placeholder={t('rt_custom_ph')} spellcheck={false} value={custom()} onInput={(e) => setCustom(e.currentTarget.value)} />
      </Show>

      <Field label={t('rt_auth')}>
        <div class="flex gap-3 text-[13px]">
          <For each={['none', 'token'] as const}>
            {(a) => (
              <label class="flex items-center gap-1.5">
                <input type="radio" name="auth" class="accent-accent" checked={d().auth === a} onChange={() => set('auth', a)} />
                {a === 'none' ? t('rt_auth_none') : t('rt_auth_token')}
              </label>
            )}
          </For>
        </div>
      </Field>
      <Show when={d().auth === 'token'}>
        <Field label={t('rt_header')}>
          <input class="input mono" spellcheck={false} value={d().auth_header} onInput={(e) => set('auth_header', e.currentTarget.value)} />
        </Field>
        <div>
          <span class="label">{t('rt_tokens')}</span>
          <Show when={props.tokens.length > 0} fallback={<p class="muted text-[12.5px]">{t('rt_no_tokens')}</p>}>
            <div class="max-h-48 space-y-1 overflow-y-auto rounded-md border border-zinc-300 p-2 dark:border-zinc-700">
              <For each={props.tokens}>
                {(tk) => (
                  <label class="flex items-center gap-2 text-[13px]">
                    <input type="checkbox" class="accent-accent" checked={d().token_ids.includes(tk.id)} onChange={(e) => toggleToken(tk.id, e.currentTarget.checked)} />
                    <span class="mono">{tk.name}</span>
                    <span class="badge badge-grey">{tk.source}</span>
                    <Show when={tk.last4}>
                      <span class="muted mono text-[12.5px]">…{tk.last4}</span>
                    </Show>
                  </label>
                )}
              </For>
            </div>
          </Show>
        </div>
      </Show>

      <Field label={t('rt_ips')}>
        <textarea class="input mono min-h-20" placeholder={t('rt_ips_ph')} spellcheck={false} value={ips()} onInput={(e) => setIps(e.currentTarget.value)} />
      </Field>
      <div class="flex items-center gap-2 text-[13px]">
        <Switch checked={d().enabled} onChange={(v) => set('enabled', v)} label={t('rt_enabled')} />
        {t('rt_enabled')}
      </div>
      <Field label={t('rt_note')}>
        <input class="input" value={d().note} onInput={(e) => set('note', e.currentTarget.value)} />
      </Field>
      <Show when={err()}>
        <ErrorNote>{err()}</ErrorNote>
      </Show>
    </SidePanel>
  );
}

/** Routes the panel generates (docs/PLAN.md, "Edge v2"): shown, never edited. */
function SystemRoutes(props: { routes: Route[] }) {
  return (
    <section class="mt-5">
      <h2 class="section-title">
        {t('rt_system')} <span class="font-normal normal-case">· {props.routes.length}</span>
      </h2>
      <p class="muted mb-2 text-[12.5px]">{t('rt_system_sub')}</p>
      <div class="card overflow-x-auto">
        <table class="tbl">
          <thead>
            <tr>
              <th>{t('rt_host')}</th>
              <th>{t('rt_path')}</th>
              <th>{t('rt_upstream')}</th>
              <th>{t('rt_auth')}</th>
              <th>{t('rt_note')}</th>
            </tr>
          </thead>
          <tbody>
            <For each={props.routes}>
              {(r) => (
                <tr classList={{ 'opacity-60': !r.enabled }}>
                  <td class="mono whitespace-nowrap">{r.host || <span class="muted">{t('rt_any_host')}</span>}</td>
                  <td class="mono whitespace-nowrap">
                    {r.path_prefix}
                    <Show when={r.strip_prefix}>
                      <span class="badge badge-grey ml-1" title={t('rt_strip')}>
                        strip
                      </span>
                    </Show>
                  </td>
                  <td class="mono whitespace-nowrap">{r.upstream}</td>
                  <td>
                    <Show when={r.auth === 'token'} fallback={<span class="muted">{t('rt_auth_none')}</span>}>
                      <span class="badge badge-violet">{r.auth_header}</span>
                    </Show>
                  </td>
                  <td class="muted text-[12.5px]">{r.note}</td>
                </tr>
              )}
            </For>
          </tbody>
        </table>
      </div>
    </section>
  );
}
