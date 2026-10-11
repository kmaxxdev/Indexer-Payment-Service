import { A, useNavigate, useParams, useSearchParams } from '@solidjs/router';
import { type Accessor, createMemo, createSignal, For, Show } from 'solid-js';
import { api, ApiError, type ProjectDetail } from '../api';
import { getDelivery, type DeliveryChain } from '../api/projects-extra';
import { applyPending, refreshApply, runApply } from '../apply';
import { CHAIN_META, formatUnits } from '../chains';
import { fmtAgo, fmtDuration, fmtInt, fmtTime } from '../format';
import { t, type Key } from '../i18n';
import { createPoll } from '../poll';
import {
  ActionButton,
  Button,
  Cell,
  confirmAction,
  Empty,
  ErrorNote,
  ErrorState,
  Hash,
  Modal,
  Num,
  OnceNote,
  PageTitle,
  Panel,
  SecretValue,
  SectionTitle,
  Spinner,
  StatusPill,
  Switch,
  TableBox,
  Th,
  toast,
  toastErr,
} from '../ui';
import { EnvExport } from './NewProject';
import { ChainBadge, ReaderPill } from './Projects';
import { ChainsTab } from './ProjectChains';
import { DepositsTab, WalletsTab } from './ProjectData';

const TABS = ['delivery', 'deposits', 'wallets', 'chains', 'connect'] as const;
type Tab = (typeof TABS)[number];
const TAB_KEYS: Record<Tab, Key> = {
  delivery: 'pr_tab_delivery',
  deposits: 'pj_tab_deposits',
  wallets: 'pj_tab_wallets',
  chains: 'pr_tab_chains',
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
  const tab = (): Tab => (TABS.includes(sp.tab as Tab) ? (sp.tab as Tab) : 'delivery');
  const poll = createPoll(() => api.project(props.slug), () => 30_000);

  return (
    <div class="flex flex-col gap-5">
      <div class="text-[14px]">
        <A href="/projects" class="link">
          ← {t('pj_back')}
        </A>
      </div>
      <Show when={poll.error() && !poll.data()}>
        <ErrorState onRetry={() => void poll.refresh()}>{poll.errorStatus() === 404 ? t('pj_not_found') : t('load_failed', { msg: poll.error() ?? '' })}</ErrorState>
      </Show>
      <Show when={!poll.data() && !poll.error()}>
        <div class="t3 flex items-center gap-2 py-8 text-[15px]">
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
              <Header ctx={ctx} />
              <Show when={poll.error()}>
                <ErrorNote>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorNote>
              </Show>
              <div class="no-scrollbar flex gap-1 overflow-x-auto border-b border-line" role="tablist">
                <For each={TABS}>
                  {(x) => (
                    <button
                      role="tab"
                      aria-selected={tab() === x}
                      class="-mb-px border-b-2 px-3.5 py-2.5 text-[15px] font-medium whitespace-nowrap"
                      classList={{
                        'border-accent text-t1': tab() === x,
                        'border-transparent t3 hover:text-t2': tab() !== x,
                      }}
                      onClick={() => setSp({ tab: x === 'delivery' ? undefined : x }, { replace: true })}
                    >
                      {t(TAB_KEYS[x])}
                      <Show when={x === 'chains' && p().chainsDetail.some((c) => c.pending)}>
                        <span class="ml-1.5 text-warn" aria-hidden="true">
                          ▲
                        </span>
                      </Show>
                    </button>
                  )}
                </For>
              </div>
              <Show when={tab() === 'delivery'}>
                <DeliveryTab ctx={ctx} />
              </Show>
              <Show when={tab() === 'deposits'}>
                <DepositsTab ctx={ctx} />
              </Show>
              <Show when={tab() === 'wallets'}>
                <WalletsTab ctx={ctx} />
              </Show>
              <Show when={tab() === 'chains'}>
                <ChainsTab ctx={ctx} />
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

function Header(props: { ctx: ProjectCtx }) {
  const p = () => props.ctx.p();
  const [renaming, setRenaming] = createSignal(false);
  const [deleting, setDeleting] = createSignal(false);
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
    <div class="flex flex-col gap-3">
      <div class="flex flex-wrap items-center gap-3">
        <Show
          when={renaming()}
          fallback={
            <>
              <PageTitle>{p().name}</PageTitle>
              <Button
                size="sm"
                onClick={() => {
                  setName(p().name);
                  setRenaming(true);
                }}
              >
                {t('pj_rename')}
              </Button>
            </>
          }
        >
          <form
            class="flex flex-wrap items-center gap-2"
            onSubmit={(e) => {
              e.preventDefault();
              void saveName();
            }}
          >
            <input class="input w-56" value={name()} onInput={(e) => setName(e.currentTarget.value)} ref={(el) => queueMicrotask(() => el.focus())} onKeyDown={(e) => e.key === 'Escape' && setRenaming(false)} />
            <Button type="submit" size="sm">
              {t('save')}
            </Button>
            <Button size="sm" onClick={() => setRenaming(false)}>
              {t('cancel')}
            </Button>
          </form>
        </Show>
        <Show when={!p().enabled}>
          <StatusPill level="off">{t('disabled')}</StatusPill>
        </Show>
        <div class="ml-auto flex items-center gap-3">
          <span class="t3 text-[14px]">{t('pj_project_enabled')}</span>
          <Switch checked={p().enabled} label={t('pj_project_enabled')} onChange={(v) => void setEnabled(v)} />
          <Button size="sm" onClick={() => setDeleting(true)}>
            {t('delete')}
          </Button>
        </div>
      </div>
      <div class="t3 flex flex-wrap items-center gap-x-5 gap-y-1.5 text-[14px]">
        <span>
          {t('pj_token')} <span class="mono t2">{p().tokenLast4 ? `••••${p().tokenLast4}` : t('na')}</span>
        </span>
        <span>
          {t('pj_df_user')} <span class="mono t2">{p().dragonflyUser}</span>
        </span>
        <span title={fmtTime(p().createdAt)}>
          {t('pj_created')} <span class="t2">{fmtAgo(p().createdAt)}</span>
        </span>
        <span class="flex flex-wrap gap-1">
          <For each={p().chains} fallback={<span>{t('pj_no_chains')}</span>}>
            {(c) => <ChainBadge chain={c.chain} off={!c.enabled} />}
          </For>
        </span>
      </div>
      <Show when={pendingHere().length > 0}>
        <div class="flex flex-wrap items-center gap-3 rounded-lg border border-warn-line bg-warn-band px-4 py-2.5 text-[14.5px] text-warn">
          <span>
            ▲ {t('pj_pending')}: <span class="mono">{pendingHere().join(', ')}</span>
          </span>
          <ActionButton class="btn-sm btn-primary ml-auto" run={async () => (await runApply(pendingHere())) && props.ctx.reload()}>
            {t('ap_apply')}
          </ActionButton>
        </div>
      </Show>
      <Show when={deleting()}>
        <DeleteModal ctx={props.ctx} onClose={() => setDeleting(false)} />
      </Show>
    </div>
  );
}

// ---------------- Delivery ----------------

function DeliveryTab(props: { ctx: ProjectCtx }) {
  const slug = () => props.ctx.p().slug;
  const poll = createPoll(() => getDelivery(slug()), () => 15_000);
  const unavailable = () => poll.error() !== null && (poll.errorStatus() === 404 || poll.errorStatus() === 501);

  return (
    <div class="flex flex-col gap-5">
      <Show when={poll.error() && !poll.data()}>
        <Show when={!unavailable()} fallback={<Empty>{t('pr_d_unavailable')}</Empty>}>
          <ErrorState onRetry={() => void poll.refresh()}>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorState>
        </Show>
      </Show>
      <Show when={!poll.data() && !poll.error()}>
        <div class="t3 flex items-center gap-2 py-6 text-[15px]">
          <Spinner /> {t('loading')}
        </div>
      </Show>
      <Show when={poll.data()}>
        {(d) => (
          <>
            <section>
              <SectionTitle title={t('pr_d_title')} hint={t('pr_d_hint')} />
              <Show when={d().chains.length > 0} fallback={<Empty>{t('pr_d_empty')}</Empty>}>
                <TableBox footer={<CreditNote check={d().creditCheck} error={d().creditError} />}>
                  <table class="tbl">
                    <thead>
                      <tr>
                        <Th>{t('pr_d_chain')}</Th>
                        <Th right>{t('pr_d_detected')}</Th>
                        <Th right>{t('pr_d_pending')}</Th>
                        <Th right>{t('pr_d_credited')}</Th>
                        <Th>{t('pr_d_readers')}</Th>
                        <Th right>{t('pr_d_watched')}</Th>
                      </tr>
                    </thead>
                    <tbody>
                      <For each={d().chains}>{(c) => <DeliveryRow c={c} />}</For>
                    </tbody>
                  </table>
                </TableBox>
              </Show>
            </section>
            <section>
              <SectionTitle title={t('pr_d_nc_title')} hint={d().notCredited.length ? fmtInt(d().notCredited.length) : undefined} />
              <Show when={d().notCredited.length > 0} fallback={<Panel><span class="t2 text-[15px]">{d().creditCheck === 'ok' ? t('pr_d_nc_none') : t('na')}</span></Panel>}>
                <TableBox>
                  <table class="tbl">
                    <thead>
                      <tr>
                        <Th>{t('pr_d_chain')}</Th>
                        <Th>Tx</Th>
                        <Th right>{t('pj_amount')}</Th>
                        <Th>{t('pr_col_last')}</Th>
                        <Th />
                      </tr>
                    </thead>
                    <tbody>
                      <For each={d().notCredited}>
                        {(n) => (
                          <tr>
                            <Cell sub={n.reason}>
                              <span class="t1">{CHAIN_META[n.chain].label}</span>
                            </Cell>
                            <Cell sub={<Hash value={n.to} copy={false} />}>
                              <Hash value={n.txid} href={CHAIN_META[n.chain].tx(n.txid)} />
                            </Cell>
                            <Cell right>
                              <Num value={formatUnits(n.amountRaw, n.decimals)} unit={n.asset} />
                            </Cell>
                            <Cell sub={fmtTime(n.detectedAt)}>
                              <span class="t2">{fmtAgo(n.detectedAt)}</span>
                            </Cell>
                            <td>
                              <A class="link" href={`/search?q=${encodeURIComponent(n.txid)}`}>
                                {t('pr_trace')}
                              </A>
                            </td>
                          </tr>
                        )}
                      </For>
                    </tbody>
                  </table>
                </TableBox>
              </Show>
            </section>
          </>
        )}
      </Show>
    </div>
  );
}

function DeliveryRow(props: { c: DeliveryChain }) {
  const c = () => props.c;
  const notWatched = () => (c().watched != null && c().inDb != null ? c().inDb! - c().watched! : 0);
  return (
    <tr>
      <Cell sub={<span class="mono">{c().stream}</span>}>
        <span class="text-[15.5px] font-semibold text-t1">{CHAIN_META[c().chain].label}</span>
      </Cell>
      <Cell right>
        <Num value={c().detected24h} />
      </Cell>
      <Cell right sub={c().oldestPendingMs != null && c().pending > 0 ? t('pr_d_oldest', { x: fmtDuration(c().oldestPendingMs!) }) : undefined}>
        <Show when={c().pending > 0 && c().state !== 'ok'} fallback={<Num value={c().pending} dim={c().pending === 0} />}>
          <StatusPill level="warn">{fmtInt(c().pending)}</StatusPill>
        </Show>
      </Cell>
      <Cell right sub={c().ignored24h ? t('pr_d_ignored', { n: c().ignored24h! }) : undefined}>
        <Num value={c().credited24h} />
      </Cell>
      <Cell sub={c().readers.map((r) => t('pr_d_reader_line', { name: r.name, n: r.pending, x: fmtDuration(r.idleMs) })).join(' · ') || undefined}>
        <ReaderPill state={c().state} />
      </Cell>
      <Cell right sub={c().inDb != null ? t('pr_d_in_db', { n: fmtInt(c().inDb) }) : undefined}>
        <Num value={c().watched} />
        <Show when={notWatched() !== 0}>
          <div class="mt-1">
            <StatusPill level="warn">{t('pr_d_not_watched', { n: fmtInt(Math.abs(notWatched())) })}</StatusPill>
          </div>
        </Show>
      </Cell>
    </tr>
  );
}

function CreditNote(props: { check: 'ok' | 'no_table' | 'error' | 'off'; error: string | null }) {
  return (
    <Show when={props.check !== 'ok'}>
      <span>
        {props.check === 'off' ? t('pr_d_credit_off') : props.check === 'no_table' ? t('pr_d_credit_no_table') : t('pr_d_credit_error', { msg: props.error ?? '?' })}
      </span>
    </Show>
  );
}

// ---------------- Delete ----------------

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
      setErr(e instanceof ApiError || e instanceof Error ? e.message : String(e));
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
      <p class="t2 leading-relaxed">{t('pj_delete_body')}</p>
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
    <div class="flex flex-col gap-4">
      <div class="flex flex-wrap items-center gap-2">
        <span class="t3 text-[14px]">{t('pj_c_placeholders')}</span>
        <div class="ml-auto flex flex-wrap gap-2">
          <ActionButton class="btn-sm" run={() => rotate('token')}>
            {t('pj_rotate_token')}
          </ActionButton>
          <ActionButton class="btn-sm" run={() => rotate('dragonfly')}>
            {t('pj_rotate_df')}
          </ActionButton>
        </div>
      </div>
      <Show when={poll.error()}>
        <ErrorState onRetry={() => void poll.refresh()}>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorState>
      </Show>
      <Show
        when={poll.data()}
        fallback={
          <Show when={!poll.error()}>
            <div class="t3 flex items-center gap-2 py-6 text-[15px]">
              <Spinner /> {t('loading')}
            </div>
          </Show>
        }
      >
        {(c) => <EnvExport info={c()} creds={null} />}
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
