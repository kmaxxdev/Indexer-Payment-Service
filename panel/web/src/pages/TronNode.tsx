import { A } from '@solidjs/router';
import { createEffect, createMemo, createSignal, For, type JSX, on, onCleanup, Show } from 'solid-js';
import { api, type ComponentDetail, type EnvRow, type PruneState, type TronNode } from '../api';
import { confirmSaveRestart } from '../actions';
import { fmtAgo, fmtBytes, fmtDate, fmtGb, fmtInt, fmtTime } from '../format';
import { t, type Key } from '../i18n';
import { createPoll } from '../poll';
import { ActionButton, Bar, confirmAction, Empty, ErrorNote, Spinner, StateBadge, type Tone, ToneBadge, toast, toastErr } from '../ui';

const PRUNE_KEYS = ['PRUNE_AT_GB', 'PRUNE_HOUR', 'PRUNE_MIN_FREE_GB', 'PRUNE_HEAP', 'PRUNE_SYNC_TIMEOUT_S'] as const;
type PruneKey = (typeof PRUNE_KEYS)[number];

const STATE_TONE: Record<PruneState, Tone> = { idle: 'grey', requested: 'amber', running: 'amber', pending: 'amber', rollback: 'red' };

export default function TronNodePage(props: { embedded?: boolean } = {}) {
  const poll = createPoll(() => api.tron(), () => 10_000);
  const comp = createPoll(() => api.component('tron-node'), () => 30_000);
  const [now, setNow] = createSignal(Date.now());
  const tick = setInterval(() => setNow(Date.now()), 10_000);
  onCleanup(() => clearInterval(tick));

  return (
    <div>
      <div class="mb-3 flex flex-wrap items-center gap-2">
        <Show when={!props.embedded}>
          <h1 class="metal text-[28px] leading-tight font-semibold">{t('tn_title')}</h1>
        </Show>
        <Show when={comp.data()}>{(c) => <StateBadge c={c()} />}</Show>
        <A href="/c/tron-node" class="muted text-[12.5px] hover:underline">
          tron-node →
        </A>
        <button
          class="btn btn-sm ml-auto"
          disabled={poll.loading()}
          onClick={() => {
            void poll.refresh();
            void comp.refresh();
          }}
        >
          <Show when={poll.loading()}>
            <Spinner />
          </Show>
          {t('refresh')}
        </button>
      </div>

      <Show when={comp.data() && !comp.data()!.enabled}>
        <div class="card mb-3 p-3 text-sm">{t('tn_off_note')}</div>
      </Show>

      <Show when={poll.error()}>
        <div class="mb-3">
          <ErrorNote>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorNote>
        </div>
      </Show>

      <Show
        when={poll.data()}
        fallback={
          <Show when={!poll.error()}>
            <div class="muted flex items-center gap-2 py-8 text-sm">
              <Spinner /> {t('loading')}
            </div>
          </Show>
        }
      >
        {(n) => (
          <div class="space-y-3">
            <div class="grid grid-cols-1 gap-3 md:grid-cols-2 xl:grid-cols-3">
              <DbCard n={n()} now={now()} reload={poll.refresh} />
              <SyncCard n={n()} />
              <PruneCard n={n()} reload={poll.refresh} />
            </div>
            <VersionCard n={n()} />
            <SettingsCard
              c={comp.data()}
              rows={n().settings.length ? n().settings : (comp.data()?.env ?? []).filter((r) => r.key.startsWith('PRUNE_'))}
              reload={async () => {
                await Promise.all([poll.refresh(), comp.refresh()]);
              }}
            />
            <HistoryCard n={n()} />
          </div>
        )}
      </Show>
    </div>
  );
}

function Card(props: { title: string; children: JSX.Element; right?: JSX.Element; class?: string }) {
  return (
    <section class={`card p-3 ${props.class ?? ''}`}>
      <div class="mb-2 flex items-center gap-2">
        <h2 class="section-title mr-auto mb-0">{props.title}</h2>
        {props.right}
      </div>
      {props.children}
    </section>
  );
}

function DbCard(props: { n: TronNode; now: number; reload: () => Promise<void> }) {
  const fs = () => props.n.fs;
  const used = () => (fs().totalBytes && fs().freeBytes != null ? (fs().totalBytes! - fs().freeBytes!) / fs().totalBytes! : null);
  const measure = async () => {
    try {
      await api.measure();
      toast(t('tn_measure_started'));
      setTimeout(() => void props.reload(), 3000);
    } catch (e) {
      toastErr(e);
    }
  };
  return (
    <Card
      title={t('tn_db')}
      right={
        <ActionButton class="btn-sm" disabled={props.n.db.measuring} run={measure}>
          {t('tn_measure')}
        </ActionButton>
      }
    >
      <div class="text-2xl font-semibold tabular-nums">{fmtBytes(props.n.db.bytes)}</div>
      <div class="muted mb-3 text-[12.5px]">
        <Show when={props.n.db.measuring} fallback={<span title={fmtTime(props.n.db.measuredAt)}>{t('tn_measured', { x: fmtAgo(props.n.db.measuredAt, props.now) })}</span>}>
          <Spinner /> {t('tn_measuring')}
        </Show>
      </div>
      <div class="label">{t('tn_fs')}</div>
      <Bar frac={used()} />
      <div class="muted mt-1 text-[12.5px] tabular-nums">{t('tn_free_of', { free: fmtBytes(fs().freeBytes), total: fmtBytes(fs().totalBytes) })}</div>
    </Card>
  );
}

function SyncCard(props: { n: TronNode }) {
  const lag = () => props.n.head.lag;
  const tone = (): Tone => {
    const l = lag();
    if (l === null) return 'grey';
    if (l <= 20) return 'green';
    if (l <= 600) return 'amber';
    return 'red';
  };
  return (
    <Card title={t('tn_sync')}>
      <dl class="space-y-1.5 text-sm">
        <Row label={t('tn_head')}>
          <span class="mono tabular-nums">{fmtInt(props.n.head.block)}</span>
        </Row>
        <Row label={t('tn_trongrid')}>
          <span class="mono tabular-nums">{fmtInt(props.n.head.tronGrid)}</span>
        </Row>
        <Row label={t('tn_lag')}>
          <ToneBadge tone={tone()}>
            {lag() === null ? t('na') : lag()! <= 20 ? `${t('tn_in_sync')} · ${fmtInt(lag())}` : `${fmtInt(lag())} ${t('tn_blocks')}`}
          </ToneBadge>
        </Row>
      </dl>
    </Card>
  );
}

function Row(props: { label: string; children: JSX.Element }) {
  return (
    <div class="flex items-center justify-between gap-3">
      <dt class="muted">{props.label}</dt>
      <dd class="text-right">{props.children}</dd>
    </div>
  );
}

function PruneCard(props: { n: TronNode; reload: () => Promise<void> }) {
  const st = () => props.n.prune.state;
  const prune = async () => {
    const ok = await confirmAction({
      title: t('tn_prune_title'),
      body: <p class="whitespace-pre-line">{t('tn_prune_body')}</p>,
      confirmLabel: t('tn_prune_now'),
    });
    if (!ok) return;
    try {
      await api.prune();
      toast(t('tn_prune_requested'));
      await props.reload();
    } catch (e) {
      toastErr(e);
    }
  };
  return (
    <Card title={t('tn_prune')}>
      <dl class="space-y-1.5 text-sm">
        <Row label={t('tn_prune_state')}>
          <ToneBadge tone={STATE_TONE[st()]}>
            <Show when={st() === 'running' || st() === 'requested'}>
              <Spinner class="size-2.5 border" />
            </Show>
            {t(`ps_${st()}` as Key)}
          </ToneBadge>
        </Row>
        <Show when={props.n.prune.pending}>
          {(p) => (
            <Row label={t('tn_pending_info')}>
              <span class="mono text-[12.5px]">
                {Object.entries(p())
                  .map(([k, v]) => `${k}=${v}`)
                  .join(' · ')}
              </span>
            </Row>
          )}
        </Show>
      </dl>
      <Show when={props.n.prune.error}>
        <div class="mt-2">
          <ErrorNote>{props.n.prune.error}</ErrorNote>
        </div>
      </Show>
      <div class="mt-3">
        <ActionButton class="btn-danger" disabled={st() !== 'idle'} run={prune}>
          {t('tn_prune_now')}
        </ActionButton>
        <Show when={st() !== 'idle'}>
          <p class="muted mt-1 text-[12.5px]">{t('tn_prune_busy')}</p>
        </Show>
      </div>
    </Card>
  );
}

function VersionCard(props: { n: TronNode }) {
  const v = () => props.n.version;
  return (
    <Card
      title={t('tn_version')}
      right={
        <Show when={v().updateAvailable}>
          <ToneBadge tone={v().mandatory ? 'red' : 'amber'}>
            ⬆ {t('ov_updates')}
            <Show when={v().mandatory}> · {t('tn_mandatory')}</Show>
          </ToneBadge>
        </Show>
      }
    >
      <Show when={v().error}>
        <div class="mb-2">
          <ErrorNote>{v().error}</ErrorNote>
        </div>
      </Show>
      <div class="mb-3 flex flex-wrap gap-x-6 gap-y-1 text-sm">
        <Show when={v().checkedAt}>
          <div class="muted w-full text-[12.5px]" title={fmtTime(v().checkedAt)}>
            {t('tn_checked', { x: fmtAgo(v().checkedAt) })}
          </div>
        </Show>
        <div>
          <span class="muted">{t('tn_running')}: </span>
          <span class="mono">{v().running ?? t('na')}</span>
        </div>
        <div>
          <span class="muted">{t('tn_latest')}: </span>
          <span class="mono">{v().latest ?? t('na')}</span>
        </div>
      </div>
      <Show when={v().releases.length > 0} fallback={<p class="muted text-sm">{v().running && v().latest && !v().updateAvailable ? t('tn_no_newer') : ''}</p>}>
        <div class="label">{t('tn_newer')}</div>
        <ul class="divide-y divide-zinc-100 dark:divide-zinc-800">
          <For each={v().releases}>
            {(r) => (
              <li class="py-2">
                <div class="flex flex-wrap items-center gap-2">
                  <Show when={r.url} fallback={<span class="mono font-medium">{r.tag}</span>}>
                    <a href={r.url!} target="_blank" rel="noopener noreferrer" class="mono font-medium hover:underline">
                      {r.tag}
                    </a>
                  </Show>
                  <Show when={r.name && r.name !== r.tag}>
                    <span class="muted text-[12.5px]">{r.name}</span>
                  </Show>
                  <span class="muted text-[12.5px]">{fmtDate(r.publishedAt)}</span>
                  <Show when={r.mandatory}>
                    <ToneBadge tone="red">{t('tn_mandatory')}</ToneBadge>
                  </Show>
                </div>
                <Show when={r.body}>
                  <details class="mt-1">
                    <summary class="muted cursor-pointer text-[12.5px] select-none">{t('tn_notes')}</summary>
                    <pre class="mt-1 max-h-80 overflow-auto rounded bg-zinc-50 p-2 text-[12.5px] whitespace-pre-wrap dark:bg-zinc-950">{r.body}</pre>
                  </details>
                </Show>
              </li>
            )}
          </For>
        </ul>
      </Show>
    </Card>
  );
}

function SettingsCard(props: { c: ComponentDetail | undefined; rows: EnvRow[]; reload: () => Promise<void> }) {
  const row = (k: PruneKey) => props.rows.find((r) => r.key === k);
  const initial = () => Object.fromEntries(PRUNE_KEYS.map((k) => [k, row(k)?.override ?? ''])) as Record<PruneKey, string>;
  const [vals, setVals] = createSignal<Record<PruneKey, string>>(initial());
  const [busy, setBusy] = createSignal(false);
  let touched = false;
  // Rows can arrive later (or change after a save): refill the inputs unless the user is typing.
  createEffect(
    on(
      () => props.rows,
      () => {
        if (!touched) setVals(initial());
      },
      { defer: true },
    ),
  );

  const changes = createMemo(() => {
    const out: Record<string, string | null> = {};
    for (const k of PRUNE_KEYS) {
      const cur = row(k)?.override ?? null;
      const v = vals()[k].trim();
      if (v === '' && cur !== null) out[k] = null;
      else if (v !== '' && v !== cur) out[k] = v;
    }
    return out;
  });
  const dirty = () => Object.keys(changes()).length > 0;

  const save = async (restart: boolean) => {
    if (restart && !(await confirmSaveRestart({ id: 'tron-node', label: props.c?.label ?? 'tron-node' }))) return;
    setBusy(true);
    try {
      await api.setEnv('tron-node', changes(), restart);
      toast(t('saved'));
      touched = false;
      await props.reload();
      setVals(initial());
    } catch (e) {
      toastErr(e);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Card title={t('tn_settings')}>
      <p class="muted mb-3 text-[12.5px]">{t('tn_settings_note')}</p>
      <div class="grid grid-cols-1 gap-3 sm:grid-cols-2 lg:grid-cols-5">
        <For each={PRUNE_KEYS}>
          {(k) => {
            const eff = () => row(k)?.effective ?? row(k)?.default ?? null;
            return (
              <label class="block">
                <span class="label">{t(`tn_s_${k}` as Key)}</span>
                <input
                  class="input mono"
                  inputmode={k === 'PRUNE_HEAP' ? 'text' : 'numeric'}
                  spellcheck={false}
                  placeholder={eff() ?? ''}
                  value={vals()[k]}
                  onInput={(e) => {
                    touched = true;
                    setVals({ ...vals(), [k]: e.currentTarget.value });
                  }}
                />
                <span class="muted mt-0.5 block text-[12.5px]">
                  <span class="mono">{k}</span> · {t('tn_current', { v: eff() ?? t('na') })}
                </span>
              </label>
            );
          }}
        </For>
      </div>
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
      </div>
    </Card>
  );
}

function HistoryCard(props: { n: TronNode }) {
  const rows = createMemo(() => [...props.n.history].sort((a, b) => (a.at < b.at ? 1 : a.at > b.at ? -1 : 0)));
  const tone = (ev: string): Tone =>
    ev === 'proved' || ev === 'swapped' ? 'green' : ev === 'split_failed' || ev === 'restored' ? 'red' : ev === 'skipped' ? 'amber' : 'grey';
  return (
    <Card title={t('tn_history')}>
      <Show when={rows().length > 0} fallback={<Empty>{t('tn_no_history')}</Empty>}>
        <div class="overflow-x-auto">
          <table class="tbl">
            <thead>
              <tr>
                <th>{t('tn_h_time')}</th>
                <th>{t('tn_h_event')}</th>
                <th class="text-right">{t('tn_h_size')}</th>
                <th class="text-right">{t('tn_h_free')}</th>
                <th>{t('tn_h_detail')}</th>
              </tr>
            </thead>
            <tbody>
              <For each={rows()}>
                {(h) => (
                  <tr>
                    <td class="whitespace-nowrap tabular-nums">{fmtTime(h.at)}</td>
                    <td>
                      <ToneBadge tone={tone(h.event)}>{h.event}</ToneBadge>
                    </td>
                    <td class="text-right whitespace-nowrap tabular-nums">{fmtGb(h.db_gb)}</td>
                    <td class="text-right whitespace-nowrap tabular-nums">{fmtGb(h.free_gb)}</td>
                    <td class="min-w-48 text-[12.5px] break-words">{h.detail}</td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
        </div>
      </Show>
    </Card>
  );
}
