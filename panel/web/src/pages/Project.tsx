import { A, useNavigate, useParams, useSearchParams } from '@solidjs/router';
import { type Accessor, createMemo, createSignal, For, onCleanup, Show } from 'solid-js';
import { api, type ChainStats, type ConnectInfo, type ProjectDetail } from '../api';
import { applyPending, refreshApply, runApply } from '../apply';
import { CHAIN_META, CHAINS } from '../chains';
import { fmtAgo, fmtInt, fmtTime } from '../format';
import { t, type Key } from '../i18n';
import { createPoll } from '../poll';
import { ActionButton, confirmAction, CopyButton, Dot, Empty, ErrorNote, Modal, OnceNote, SecretValue, Spinner, Switch, ToneBadge, toast, toastErr } from '../ui';
import { ChainBadge } from './Projects';
import { ChainsTab } from './ProjectChains';
import { DepositsTab, WalletsTab } from './ProjectData';

const TABS = ['overview', 'chains', 'wallets', 'deposits', 'connect'] as const;
type Tab = (typeof TABS)[number];
const TAB_KEYS: Record<Tab, Key> = {
  overview: 'pj_tab_overview',
  chains: 'pj_tab_chains',
  wallets: 'pj_tab_wallets',
  deposits: 'pj_tab_deposits',
  connect: 'pj_tab_connect',
};

export type ProjectCtx = {
  p: Accessor<ProjectDetail>;
  /** replace the project with a fresh server answer (PUT responses) */
  set: (d: ProjectDetail) => void;
  reload: () => Promise<void>;
};

export default function ProjectPage() {
  const params = useParams<{ slug: string }>();
  return (
    <Show when={params.slug} keyed>
      {(slug) => <Detail slug={slug} />}
    </Show>
  );
}

function Detail(props: { slug: string }) {
  const [sp, setSp] = useSearchParams<{ tab?: string }>();
  const tab = (): Tab => (TABS.includes(sp.tab as Tab) ? (sp.tab as Tab) : 'overview');
  const poll = createPoll(() => api.project(props.slug), () => 30_000);

  return (
    <div>
      <div class="mb-2 text-xs">
        <A href="/projects" class="muted hover:underline">
          ← {t('pj_back')}
        </A>
      </div>
      <Show when={poll.error() && !poll.data()}>
        <ErrorNote>{poll.errorStatus() === 404 ? t('pj_not_found') : t('load_failed', { msg: poll.error() ?? '' })}</ErrorNote>
      </Show>
      <Show when={!poll.data() && !poll.error()}>
        <div class="muted flex items-center gap-2 py-8 text-sm">
          <Spinner /> {t('loading')}
        </div>
      </Show>
      <Show when={poll.data()}>
        {(p) => {
          const ctx: ProjectCtx = {
            p,
            set: (d) => {
              poll.mutate(d);
              void refreshApply();
            },
            reload: poll.refresh,
          };
          return (
            <>
              <HeaderCard ctx={ctx} />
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
                      onClick={() => setSp({ tab: x === 'overview' ? undefined : x }, { replace: true })}
                    >
                      {t(TAB_KEYS[x])}
                      <Show when={x === 'chains' && p().chainsDetail.some((c) => c.pending)}>
                        <span class="ml-1 inline-block size-1.5 rounded-full bg-amber-500 align-middle" />
                      </Show>
                    </button>
                  )}
                </For>
              </div>
              <Show when={tab() === 'overview'}>
                <OverviewTab ctx={ctx} />
              </Show>
              <Show when={tab() === 'chains'}>
                <ChainsTab ctx={ctx} />
              </Show>
              <Show when={tab() === 'wallets'}>
                <WalletsTab ctx={ctx} />
              </Show>
              <Show when={tab() === 'deposits'}>
                <DepositsTab ctx={ctx} />
              </Show>
              <Show when={tab() === 'connect'}>
                <ConnectTab ctx={ctx} />
              </Show>
            </>
          );
        }}
      </Show>
    </div>
  );
}

function HeaderCard(props: { ctx: ProjectCtx }) {
  const p = () => props.ctx.p();
  const [renaming, setRenaming] = createSignal(false);
  const [name, setName] = createSignal('');
  const pendingHere = createMemo(() => {
    const mine = new Set([...p().pending, ...p().chainsDetail.filter((c) => c.pending).map((c) => c.component)]);
    // the global list is fresher than the project answer after an Apply
    const global = applyPending();
    return [...mine].filter((id) => global.length === 0 || global.includes(id));
  });

  const saveName = async () => {
    const n = name().trim();
    if (!n || n === p().name) return setRenaming(false);
    try {
      props.ctx.set(await api.updateProject(p().slug, { name: n }));
      setRenaming(false);
      toast(t('saved'));
    } catch (e) {
      toastErr(e);
    }
  };

  const setEnabled = async (v: boolean) => {
    if (!v) {
      const ok = await confirmAction({ title: t('pj_disable_title', { name: p().name }), body: t('pj_disable_body'), confirmLabel: t('disable') });
      if (!ok) return;
    }
    try {
      props.ctx.set(await api.updateProject(p().slug, { enabled: v }));
      toast(`${p().name}: ${v ? t('enabled') : t('disabled')}`);
    } catch (e) {
      toastErr(e);
    }
  };

  return (
    <div class="card mb-3 p-3">
      <div class="flex flex-wrap items-center gap-2">
        <Show
          when={renaming()}
          fallback={
            <>
              <h1 class="text-lg font-semibold">{p().name}</h1>
              <button
                class="btn btn-ghost btn-sm"
                onClick={() => {
                  setName(p().name);
                  setRenaming(true);
                }}
              >
                {t('pj_rename')}
              </button>
            </>
          }
        >
          <form
            class="flex items-center gap-1.5"
            onSubmit={(e) => {
              e.preventDefault();
              void saveName();
            }}
          >
            <input class="input w-56" value={name()} onInput={(e) => setName(e.currentTarget.value)} ref={(el) => queueMicrotask(() => el.focus())} onKeyDown={(e) => e.key === 'Escape' && setRenaming(false)} />
            <button type="submit" class="btn btn-sm btn-primary">
              {t('save')}
            </button>
            <button type="button" class="btn btn-sm" onClick={() => setRenaming(false)}>
              {t('cancel')}
            </button>
          </form>
        </Show>
        <span class="muted mono text-xs">{p().slug}</span>
        <ToneBadge tone={p().enabled ? 'green' : 'grey'}>{p().enabled ? t('enabled') : t('disabled')}</ToneBadge>
        <div class="ml-auto flex items-center gap-2">
          <span class="muted text-xs">{t('pj_project_enabled')}</span>
          <Switch checked={p().enabled} label={t('pj_project_enabled')} onChange={(v) => void setEnabled(v)} />
        </div>
      </div>
      <dl class="mt-2 grid grid-cols-2 gap-x-4 gap-y-1.5 text-xs sm:grid-cols-4">
        <div>
          <dt class="muted">{t('pj_token')}</dt>
          <dd class="mono">{p().tokenLast4 ? `••••${p().tokenLast4}` : t('na')}</dd>
        </div>
        <div>
          <dt class="muted">{t('pj_df_user')}</dt>
          <dd class="mono">{p().dragonflyUser}</dd>
        </div>
        <div>
          <dt class="muted">{t('pj_created')}</dt>
          <dd title={fmtTime(p().createdAt)}>{fmtAgo(p().createdAt)}</dd>
        </div>
        <div>
          <dt class="muted">{t('pj_deposits24h')}</dt>
          <dd class="tabular-nums">{fmtInt(p().deposits24h)}</dd>
        </div>
      </dl>
      <div class="mt-2 flex flex-wrap items-center gap-1">
        <For each={p().chains} fallback={<span class="muted text-xs">{t('pj_no_chains')}</span>}>
          {(c) => <ChainBadge chain={c.chain} off={!c.enabled} />}
        </For>
      </div>
      <Show when={pendingHere().length > 0}>
        <div class="mt-2 flex flex-wrap items-center gap-2 rounded-md border border-amber-300 bg-amber-50 px-2 py-1.5 text-xs text-amber-900 dark:border-amber-900 dark:bg-amber-950/50 dark:text-amber-200">
          <span>
            {t('pj_pending')}: <span class="mono">{pendingHere().join(', ')}</span>
          </span>
          <ActionButton class="btn-sm btn-primary ml-auto" run={async () => (await runApply(pendingHere())) && props.ctx.reload()}>
            {t('ap_apply')}
          </ActionButton>
        </div>
      </Show>
    </div>
  );
}

// ---------------- Overview ----------------

function OverviewTab(props: { ctx: ProjectCtx }) {
  const p = () => props.ctx.p();
  const stats = createPoll(() => api.stats(p().slug), () => 30_000);
  const [now, setNow] = createSignal(Date.now());
  const tick = setInterval(() => setNow(Date.now()), 10_000);
  onCleanup(() => clearInterval(tick));
  const [deleting, setDeleting] = createSignal(false);

  const cards = createMemo(() => {
    const s = stats.data()?.chains ?? [];
    const enabled = new Set(p().chainsDetail.filter((c) => c.enabled).map((c) => c.chain));
    return CHAINS.filter((c) => enabled.has(c) || s.some((x) => x.chain === c)).map(
      (c) => s.find((x) => x.chain === c) ?? ({ chain: c, wallets: null, wallets24h: null, deposits24h: null, deposits7d: null, watched: null, error: null } as ChainStats),
    );
  });
  const pc = (c: string) => p().chainsDetail.find((x) => x.chain === c);

  return (
    <div class="space-y-3">
      <div class="flex flex-wrap items-center gap-2 text-xs">
        <Show when={stats.data()?.recorder}>
          {(r) => (
            <span class="card inline-flex flex-wrap items-center gap-1.5 px-2.5 py-1">
              <Dot tone={r().ok ? 'green' : 'red'} />
              <span class="font-medium">{t('pj_recorder')}:</span>
              <span>{r().ok ? t('pj_recorder_ok') : t('pj_recorder_down')}</span>
              <span class="muted">·</span>
              <span class="muted" title={fmtTime(r().lastAt)}>
                {r().lastAt ? t('pj_recorder_last', { x: fmtAgo(r().lastAt, now()) }) : t('pj_recorder_none')}
              </span>
              <Show when={r().error}>
                <span class="mono break-all text-red-600 dark:text-red-400">{r().error}</span>
              </Show>
            </span>
          )}
        </Show>
        <span class="muted ml-auto">
          {t('pj_stats_auto')}
          <Show when={stats.paused()}> · {t('ov_paused')}</Show>
        </span>
        <button class="btn btn-sm" onClick={() => void stats.refresh()} disabled={stats.loading()}>
          <Show when={stats.loading()}>
            <Spinner />
          </Show>
          {t('refresh')}
        </button>
      </div>
      <Show when={stats.error()}>
        <ErrorNote>{t('load_failed', { msg: stats.error() ?? '' })}</ErrorNote>
      </Show>
      <Show when={!stats.data() && !stats.error()}>
        <div class="muted flex items-center gap-2 py-6 text-sm">
          <Spinner /> {t('loading')}
        </div>
      </Show>
      <Show when={stats.data()}>
        <Show when={cards().length > 0} fallback={<div class="card"><Empty>{t('pj_no_enabled')}</Empty></div>}>
          <div class="grid grid-cols-1 gap-2.5 sm:grid-cols-2 lg:grid-cols-3">
            <For each={cards()}>
              {(s) => (
                <div class="card flex flex-col gap-2 p-3" classList={{ 'opacity-60': !pc(s.chain)?.enabled }}>
                  <div class="flex items-center gap-2">
                    <ChainBadge chain={s.chain} />
                    <span class="muted mono min-w-0 flex-1 truncate text-xs">{pc(s.chain)?.component ?? CHAIN_META[s.chain].component}</span>
                    <Show when={pc(s.chain)?.tenantId != null}>
                      <span class="badge badge-grey mono" title={t('pj_tenant_id')}>
                        #{pc(s.chain)!.tenantId}
                      </span>
                    </Show>
                    <Show when={pc(s.chain)?.pending}>
                      <ToneBadge tone="amber">{t('pj_pending')}</ToneBadge>
                    </Show>
                  </div>
                  <dl class="grid grid-cols-3 gap-2 text-xs">
                    <div>
                      <dt class="muted">{t('pj_wallets')}</dt>
                      <dd class="text-base font-semibold tabular-nums">{fmtInt(s.wallets)}</dd>
                      <Show when={s.wallets24h !== null}>
                        <dd class="muted tabular-nums">
                          +{fmtInt(s.wallets24h)} {t('pj_new24h')}
                        </dd>
                      </Show>
                    </div>
                    <div>
                      <dt class="muted">{t('pj_dep24h')}</dt>
                      <dd class="text-base font-semibold tabular-nums">{fmtInt(s.deposits24h)}</dd>
                    </div>
                    <div>
                      <dt class="muted">{t('pj_dep7d')}</dt>
                      <dd class="text-base font-semibold tabular-nums">{fmtInt(s.deposits7d)}</dd>
                    </div>
                  </dl>
                  <div class="text-xs">
                    <span class="muted">{t('pj_watched')}: </span>
                    <Show when={s.watched && Object.keys(s.watched).length > 0} fallback={<span class="muted">{t('na')}</span>}>
                      <span class="tabular-nums">
                        {Object.entries(s.watched!)
                          .map(([k, n]) => `${k} ${fmtInt(n)}`)
                          .join(' · ')}
                      </span>
                    </Show>
                  </div>
                  <Show when={s.error}>
                    <div class="mono line-clamp-3 text-xs break-all text-red-600 dark:text-red-400" title={s.error ?? ''}>
                      {s.error}
                    </div>
                  </Show>
                </div>
              )}
            </For>
          </div>
        </Show>
      </Show>

      <div class="card mt-6 flex flex-wrap items-center gap-2 border-red-300 p-3 dark:border-red-900/70">
        <div class="mr-auto min-w-0 text-xs">
          <div class="font-medium text-red-700 dark:text-red-400">{t('pj_delete')}</div>
          <div class="muted max-w-2xl">{t('pj_delete_body')}</div>
        </div>
        <button class="btn btn-danger" onClick={() => setDeleting(true)}>
          {t('pj_delete')}
        </button>
      </div>
      <Show when={deleting()}>
        <DeleteModal ctx={props.ctx} onClose={() => setDeleting(false)} />
      </Show>
    </div>
  );
}

function DeleteModal(props: { ctx: ProjectCtx; onClose: () => void }) {
  const navigate = useNavigate();
  const p = () => props.ctx.p();
  const [typed, setTyped] = createSignal('');
  const [busy, setBusy] = createSignal(false);
  const [err, setErr] = createSignal<string | null>(null);
  const del = async () => {
    if (typed() !== p().slug) return;
    setBusy(true);
    setErr(null);
    try {
      await api.deleteProject(p().slug);
      toast(t('pj_deleted'));
      void refreshApply();
      props.onClose();
      navigate('/projects', { replace: true });
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };
  return (
    <Modal
      open
      title={t('pj_delete_title', { name: p().name })}
      onClose={props.onClose}
      footer={
        <>
          <button class="btn" onClick={props.onClose}>
            {t('cancel')}
          </button>
          <button class="btn btn-danger" disabled={busy() || typed() !== p().slug} onClick={() => void del()}>
            <Show when={busy()}>
              <Spinner />
            </Show>
            {t('delete')}
          </button>
        </>
      }
    >
      <p class="leading-relaxed text-zinc-600 dark:text-zinc-300">{t('pj_delete_body')}</p>
      <label class="block">
        <span class="label">{t('pj_delete_type', { slug: p().slug })}</span>
        <input
          class="input mono"
          autocapitalize="none"
          autocomplete="off"
          spellcheck={false}
          placeholder={p().slug}
          value={typed()}
          ref={(el) => queueMicrotask(() => el.focus())}
          onInput={(e) => setTyped(e.currentTarget.value.trim())}
          onKeyDown={(e) => e.key === 'Enter' && void del()}
        />
      </label>
      <Show when={err()}>
        <ErrorNote>{err()}</ErrorNote>
      </Show>
    </Modal>
  );
}

// ---------------- Connect ----------------

function ConnectTab(props: { ctx: ProjectCtx }) {
  const p = () => props.ctx.p();
  const poll = createPoll(() => api.connect(p().slug));
  const [shown, setShown] = createSignal<{ title: string; value: string } | null>(null);

  const rotate = async (what: 'token' | 'dragonfly') => {
    const ok = await confirmAction(
      what === 'token'
        ? { title: t('pj_rotate_token_title', { name: p().name }), body: t('pj_rotate_token_body'), confirmLabel: t('pj_rotate_token') }
        : { title: t('pj_rotate_df_title', { name: p().name }), body: t('pj_rotate_df_body'), confirmLabel: t('pj_rotate_df') },
    );
    if (!ok) return;
    try {
      const value = await api.rotate(p().slug, what);
      setShown({ title: what === 'token' ? t('pj_cred_token') : t('pj_cred_df', { user: p().dragonflyUser }), value });
      void props.ctx.reload();
      void refreshApply();
    } catch (e) {
      toastErr(e);
    }
  };

  return (
    <div class="space-y-3">
      <div class="flex flex-wrap gap-2">
        <ActionButton run={() => rotate('token')}>{t('pj_rotate_token')}</ActionButton>
        <ActionButton run={() => rotate('dragonfly')}>{t('pj_rotate_df')}</ActionButton>
      </div>
      <Show when={poll.error()}>
        <ErrorNote>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorNote>
      </Show>
      <Show
        when={poll.data()}
        fallback={
          <Show when={!poll.error()}>
            <div class="muted flex items-center gap-2 py-6 text-sm">
              <Spinner /> {t('loading')}
            </div>
          </Show>
        }
      >
        {(c) => <ConnectBlocks c={c()} />}
      </Show>
      <Show when={shown()}>
        {(s) => (
          <Modal
            open
            persistent
            wide
            title={t('pj_rotated_title')}
            onClose={() => setShown(null)}
            footer={
              <button class="btn btn-primary" onClick={() => setShown(null)}>
                {t('done')}
              </button>
            }
          >
            <OnceNote>{t('pj_rotated_once')}</OnceNote>
            <SecretValue label={s().title} value={s().value} />
          </Modal>
        )}
      </Show>
    </div>
  );
}

function ConnectBlocks(props: { c: ConnectInfo }) {
  const privAddr = () => props.c.private.match(/\b\d{1,3}(?:\.\d{1,3}){3}\b/)?.[0] ?? '10.0.5.1';
  return (
    <>
      <div class="grid grid-cols-1 gap-3 lg:grid-cols-2">
        <EnvBlock title={t('pj_c_private')} sub={t('pj_c_private_sub', { addr: privAddr() })} text={props.c.private} />
        <Show when={props.c.public}>{(pub) => <EnvBlock title={t('pj_c_public')} sub={t('pj_c_public_sub')} text={pub()} />}</Show>
      </div>
      <div class="card p-3 text-[13px]">
        <h2 class="section-title">{t('pj_c_notes')}</h2>
        <ul class="list-disc space-y-1 pl-5 leading-relaxed">
          <li>{t('pj_c_placeholders')}</li>
          <For each={props.c.notes}>{(n) => <li>{n}</li>}</For>
        </ul>
      </div>
    </>
  );
}

function EnvBlock(props: { title: string; sub: string; text: string }) {
  return (
    <div class="card flex min-w-0 flex-col p-3">
      <div class="mb-2 flex items-start gap-2">
        <div class="min-w-0 flex-1">
          <h2 class="font-semibold">{props.title}</h2>
          <p class="muted text-xs">{props.sub}</p>
        </div>
        <CopyButton text={props.text} />
      </div>
      <pre class="mono flex-1 overflow-x-auto rounded-md bg-zinc-100 p-2.5 text-[12px] leading-5 dark:bg-zinc-950">{props.text}</pre>
    </div>
  );
}
