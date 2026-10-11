import { type Accessor, createSignal, Index, type JSX, Show } from 'solid-js';
import { api, type ChainTest, type ProjectChain, type ProjectChainInput } from '../api';
import { CHAIN_META, defaultServiceSql, defaultSql, defaultStream, defaultWalletsSql } from '../chains';
import { fmtInt } from '../format';
import { t } from '../i18n';
import { ActionButton, confirmAction, ErrorNote, Spinner, Switch, ToneBadge, toast, toastErr } from '../ui';
import type { ProjectCtx } from './Project';
import { ChainBadge } from './Projects';

export function ChainsTab(props: { ctx: ProjectCtx }) {
  return (
    <div class="space-y-2">
      <p class="muted text-xs">{t('pj_chains_intro')}</p>
      {/* Index, not For: the nine rows keep their place, so drafts survive the 30 s refresh. */}
      <Index each={props.ctx.p().chainsDetail}>{(pc) => <ChainCard ctx={props.ctx} pc={pc} />}</Index>
    </div>
  );
}

function ChainCard(props: { ctx: ProjectCtx; pc: Accessor<ProjectChain> }) {
  const pc = props.pc;
  const slug = () => props.ctx.p().slug;
  const meta = () => CHAIN_META[pc().chain];
  const [open, setOpen] = createSignal(false);
  const [draft, setDraft] = createSignal<ProjectChainInput>({});
  const [tenantText, setTenantText] = createSignal('');
  const [dbEdit, setDbEdit] = createSignal(false);
  const [streamEdit, setStreamEdit] = createSignal(false);
  const [busy, setBusy] = createSignal(false);
  const [err, setErr] = createSignal<string | null>(null);
  const [test, setTest] = createSignal<ChainTest | null>(null);
  const [testErr, setTestErr] = createSignal<string | null>(null);

  const dirty = () => Object.keys(draft()).length > 0;
  const configured = () => pc().enabled || pc().tenantId !== null || pc().databaseUrl !== null;

  /** set a draft field, or drop it when it equals the saved value */
  const put = <K extends keyof ProjectChainInput>(k: K, v: ProjectChainInput[K] | undefined, saved?: unknown) => {
    const d = { ...draft() };
    if (v === undefined || v === saved) delete d[k];
    else d[k] = v;
    setDraft(d);
  };
  const val = (k: 'sql' | 'walletsSql' | 'stream') => draft()[k] ?? pc()[k];
  // serviceSql: absent = the saved value, null = back to the default, '' = off
  const svcDef = () => defaultServiceSql(pc().chain);
  const svc = () => {
    const d = draft().serviceSql;
    return d === undefined ? pc().serviceSql : (d ?? svcDef());
  };
  const putSvc = (v: string | null) => {
    const saved = pc().serviceSql;
    const same = v === null ? saved === svcDef() : v === saved || (v.trim() === '' && saved === '');
    put('serviceSql', same ? undefined : v);
  };
  const svcToggle = (on: boolean) => putSvc(on ? (pc().serviceSql !== '' ? pc().serviceSql : null) : '');

  const discard = () => {
    setDraft({});
    setTenantText('');
    setDbEdit(false);
    setStreamEdit(false);
    setErr(null);
  };

  const save = async () => {
    setErr(null);
    const tt = tenantText().trim();
    if (pc().tenantId === null && tt !== '' && !/^\d{1,2}$/.test(tt)) return setErr(`${t('pj_tenant_id')}: 0..63`);
    setBusy(true);
    try {
      const d = await api.updateChain(slug(), pc().chain, draft());
      props.ctx.set(d);
      discard();
      toast(`${meta().label}: ${t('saved')}`);
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  const toggle = async (v: boolean) => {
    const vars = { chain: meta().label, name: props.ctx.p().name };
    if (!v) {
      const ok = await confirmAction({ title: t('pj_chain_off_title', vars), body: t('pj_chain_off_body'), confirmLabel: t('disable') });
      if (!ok) return;
    }
    try {
      // unsaved edits go along with the switch so a new chain is enabled with its settings
      const d = await api.updateChain(slug(), pc().chain, { ...draft(), enabled: v });
      props.ctx.set(d);
      discard();
      toast(`${meta().label}: ${v ? t('enabled') : t('disabled')}`);
      if (v) setOpen(true);
    } catch (e) {
      toastErr(e);
    }
  };

  const runTest = async () => {
    setTest(null);
    setTestErr(null);
    try {
      setTest(await api.testChain(slug(), pc().chain));
    } catch (e) {
      setTestErr(e instanceof Error ? e.message : String(e));
    }
  };

  return (
    <div class="card" classList={{ 'opacity-75': !pc().enabled && !open() }}>
      <div class="flex flex-wrap items-center gap-2 px-3 py-2">
        <button class="flex min-w-0 flex-1 items-center gap-2 text-left" onClick={() => setOpen(!open())} aria-expanded={open()}>
          <span class="muted inline-block w-3 text-xs transition-transform" classList={{ 'rotate-90': open() }}>
            ▸
          </span>
          <ChainBadge chain={pc().chain} />
          <span class="muted mono hidden truncate text-xs sm:inline">{pc().component}</span>
          <Show when={pc().tenantId !== null}>
            <span class="badge badge-grey mono" title={t('pj_tenant_id')}>
              #{pc().tenantId}
            </span>
          </Show>
          <Show when={configured()}>
            <span class="muted mono hidden min-w-0 truncate text-xs md:inline" title={t('pj_db_url')}>
              {pc().databaseUrl ?? t('pj_db_none')}
            </span>
          </Show>
        </button>
        <Show when={pc().pending}>
          <ToneBadge tone="amber">{t('pj_pending')}</ToneBadge>
        </Show>
        <Show when={dirty()}>
          <span class="badge badge-blue">{t('pj_unsaved')}</span>
        </Show>
        <Switch checked={pc().enabled} label={pc().enabled ? t('enabled') : t('disabled')} onChange={(v) => void toggle(v)} />
      </div>

      <Show when={open()}>
        <div class="space-y-3 border-t border-zinc-200 px-3 py-3 dark:border-zinc-800">
          <div class="grid grid-cols-1 gap-3 sm:grid-cols-[10rem_1fr]">
            <div>
              <span class="label">{t('pj_tenant_id')}</span>
              <Show
                when={pc().tenantId === null}
                fallback={
                  <div class="mono py-1 text-[13px]" title={t('pj_tenant_fixed')}>
                    {pc().tenantId} <span class="muted">🔒</span>
                  </div>
                }
              >
                <input
                  class="input mono"
                  inputmode="numeric"
                  placeholder={t('pj_tenant_auto')}
                  value={tenantText()}
                  onInput={(e) => {
                    const s = e.currentTarget.value.trim();
                    setTenantText(s);
                    put('tenantId', /^\d{1,2}$/.test(s) ? Number(s) : undefined);
                  }}
                />
              </Show>
            </div>
            <div class="min-w-0">
              <span class="label">{t('pj_db_url')}</span>
              <Show
                when={dbEdit()}
                fallback={
                  <div class="flex items-center gap-2">
                    <span class="mono min-w-0 flex-1 truncate py-1 text-[13px]" classList={{ muted: !pc().databaseUrl }}>
                      {pc().databaseUrl ?? t('pj_db_none')}
                    </span>
                    <button
                      class="btn btn-sm"
                      onClick={() => {
                        setDbEdit(true);
                        put('databaseUrl', '');
                      }}
                    >
                      {t('pj_db_change')}
                    </button>
                  </div>
                }
              >
                <div class="flex items-center gap-2">
                  <input
                    class="input mono"
                    autocomplete="off"
                    spellcheck={false}
                    placeholder="postgres://user:pass@host:5432/db"
                    value={draft().databaseUrl ?? ''}
                    onInput={(e) => setDraft({ ...draft(), databaseUrl: e.currentTarget.value.trim() })}
                    ref={(el) => queueMicrotask(() => el.focus())}
                  />
                  <button
                    class="btn btn-sm"
                    onClick={() => {
                      setDbEdit(false);
                      put('databaseUrl', undefined);
                    }}
                  >
                    {t('pj_db_keep')}
                  </button>
                </div>
                <span class="muted mt-0.5 block text-[11px]">{t('pj_db_hint')}</span>
              </Show>
            </div>
          </div>

          <SqlField
            label={t('pj_sql')}
            value={val('sql')}
            def={defaultSql(pc().chain)}
            onInput={(v) => put('sql', v, pc().sql)}
          />
          <SqlField
            label={t('pj_wallets_sql')}
            hint={t('pj_wallets_sql_hint')}
            value={val('walletsSql')}
            def={defaultWalletsSql(pc().chain)}
            onInput={(v) => put('walletsSql', v, pc().walletsSql)}
          />
          <SqlField
            label={t('pj_service_sql')}
            hint={t('pj_service_sql_hint')}
            value={svc()}
            def={svcDef()}
            placeholder={t('pj_service_off')}
            onInput={putSvc}
            onReset={() => putSvc(null)}
            toggle={<Switch checked={svc().trim() !== ''} label={svc().trim() !== '' ? t('enabled') : t('disabled')} onChange={svcToggle} />}
          />

          <div>
            <span class="label">{t('pj_stream')}</span>
            <Show
              when={streamEdit()}
              fallback={
                <div class="flex items-center gap-2">
                  <code class="mono min-w-0 flex-1 truncate py-1 text-[13px]">{val('stream')}</code>
                  <button class="btn btn-ghost btn-sm" onClick={() => setStreamEdit(true)}>
                    {t('edit')}
                  </button>
                </div>
              }
            >
              <div class="flex items-center gap-2">
                <input class="input mono" spellcheck={false} value={val('stream')} onInput={(e) => put('stream', e.currentTarget.value.trim(), pc().stream)} />
                <Show when={val('stream') !== defaultStream(pc().chain, slug())}>
                  <button class="btn btn-sm" onClick={() => put('stream', defaultStream(pc().chain, slug()), pc().stream)}>
                    {t('pj_reset_default')}
                  </button>
                </Show>
              </div>
              <span class="muted mt-0.5 block text-[11px]">{t('pj_stream_hint')}</span>
            </Show>
          </div>

          <Show when={err()}>
            <ErrorNote>{err()}</ErrorNote>
          </Show>

          <div class="flex flex-wrap items-center gap-2">
            <ActionButton run={runTest} disabled={!configured()}>
              {t('pj_test')}
            </ActionButton>
            <Show when={test()}>{(r) => <TestResult r={r()} />}</Show>
            <Show when={testErr()}>
              <span class="mono text-xs break-all text-red-600 dark:text-red-400">{testErr()}</span>
            </Show>
            <div class="ml-auto flex gap-2">
              <Show when={dirty()}>
                <button class="btn" onClick={discard}>
                  {t('env_undo')}
                </button>
              </Show>
              <button class="btn btn-primary" disabled={!dirty() || busy()} onClick={() => void save()}>
                <Show when={busy()}>
                  <Spinner />
                </Show>
                {t('save')}
              </button>
            </div>
          </div>
        </div>
      </Show>
    </div>
  );
}

function SqlField(props: {
  label: string;
  hint?: string;
  value: string;
  def: string;
  onInput: (v: string) => void;
  onReset?: () => void;
  placeholder?: string;
  toggle?: JSX.Element;
}) {
  return (
    <div>
      <div class="mb-1 flex items-end gap-2">
        <span class="label mb-0 flex-1">{props.label}</span>
        <Show when={props.value.trim() !== props.def}>
          <button class="btn btn-ghost btn-sm" onClick={() => (props.onReset ? props.onReset() : props.onInput(props.def))}>
            ↺ {t('pj_reset_default')}
          </button>
        </Show>
        {props.toggle}
      </div>
      <textarea
        class="input mono min-h-16 text-[12px] leading-5"
        rows={2}
        spellcheck={false}
        placeholder={props.placeholder}
        value={props.value}
        onInput={(e) => props.onInput(e.currentTarget.value)}
      />
      <Show when={props.hint}>
        <span class="muted mt-0.5 block text-[11px]">{props.hint}</span>
      </Show>
    </div>
  );
}

function TestResult(props: { r: ChainTest }) {
  return (
    <span class="flex min-w-0 flex-wrap items-center gap-1.5 text-xs">
      <ToneBadge tone={props.r.ok ? 'green' : 'red'}>{props.r.ok ? t('pj_test_ok') : t('pj_test_fail')}</ToneBadge>
      <Show when={props.r.watched !== null}>
        <span>{t('pj_test_watched', { n: fmtInt(props.r.watched) })}</span>
      </Show>
      <Show when={props.r.wallets !== null}>
        <span>· {t('pj_test_wallets', { n: fmtInt(props.r.wallets) })}</span>
      </Show>
      <Show when={props.r.service !== null}>
        <span>· {t('pj_test_service', { n: fmtInt(props.r.service) })}</span>
      </Show>
      <Show when={props.r.ms !== null}>
        <span class="muted">· {props.r.ms} ms</span>
      </Show>
      <Show when={props.r.error}>
        <span class="mono w-full break-all text-red-600 dark:text-red-400">{props.r.error}</span>
      </Show>
      {/* the service query never fails the test: its error is a warning */}
      <Show when={props.r.serviceError}>
        <span class="mono w-full break-all text-amber-700 dark:text-amber-400">{props.r.serviceError}</span>
      </Show>
    </span>
  );
}
