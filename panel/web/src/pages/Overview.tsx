import { A, useNavigate } from '@solidjs/router';
import { createMemo, createSignal, For, onCleanup, Show } from 'solid-js';
import { api, type ComponentSummary, type Kind, type Overview as OverviewT } from '../api';
import { runAction, runSetEnabled } from '../actions';
import { fmtBytes, fmtPct, since } from '../format';
import { t, type Key } from '../i18n';
import { createPoll } from '../poll';
import { ActionButton, Bar, componentState, Dot, Empty, ErrorNote, Spinner, StateBadge, Switch, ToneBadge } from '../ui';

const KIND_ORDER: { kind: Kind; key: Key }[] = [
  { kind: 'node', key: 'kind_node' },
  { kind: 'indexer', key: 'kind_indexer' },
  { kind: 'observer', key: 'kind_observer' },
  { kind: 'store', key: 'kind_store' },
  { kind: 'edge', key: 'kind_edge' },
];

export default function Overview() {
  const poll = createPoll(() => api.overview(), () => 10_000);
  const [now, setNow] = createSignal(Date.now());
  const tick = setInterval(() => setNow(Date.now()), 10_000);
  onCleanup(() => clearInterval(tick));

  const groups = createMemo(() => {
    const comps = poll.data()?.components ?? [];
    return KIND_ORDER.map((g) => ({ ...g, items: comps.filter((c) => c.kind === g.kind) })).filter((g) => g.items.length > 0);
  });

  const patch = (id: string, p: Partial<ComponentSummary>) => {
    const d = poll.data();
    if (d) poll.mutate({ ...d, components: d.components.map((c) => (c.id === id ? { ...c, ...p } : c)) });
  };

  return (
    <div>
      <div class="mb-3 flex flex-wrap items-center gap-2">
        <h1 class="metal mr-auto text-[28px] leading-tight font-semibold">{t('nav_components')}</h1>
        <span class="muted text-xs">
          {t('ov_auto')}
          <Show when={poll.paused()}> · {t('ov_paused')}</Show>
        </span>
        <button class="btn btn-sm" onClick={() => void poll.refresh()} disabled={poll.loading()}>
          <Show when={poll.loading()}>
            <Spinner />
          </Show>
          {t('refresh')}
        </button>
      </div>

      <Show when={poll.error()}>
        <div class="mb-3">
          <ErrorNote>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorNote>
        </div>
      </Show>

      <Show when={poll.data()}>{(d) => <HeaderStrip data={d()} />}</Show>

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
        <Show when={groups().length > 0} fallback={<Empty>{t('ov_empty')}</Empty>}>
          <div class="space-y-5">
            <For each={groups()}>
              {(g) => (
                <section>
                  <h2 class="section-title">
                    {t(g.key)} <span class="font-normal normal-case">· {g.items.length}</span>
                  </h2>
                  <div class="grid grid-cols-1 gap-2.5 sm:grid-cols-2 lg:grid-cols-3 2xl:grid-cols-4">
                    <For each={g.items}>{(c) => <ComponentCard c={c} now={now()} onChanged={() => void poll.refresh()} patch={patch} />}</For>
                  </div>
                </section>
              )}
            </For>
          </div>
        </Show>
      </Show>
    </div>
  );
}

function HeaderStrip(props: { data: OverviewT }) {
  const d = () => props.data.disk;
  const usedFrac = () => {
    const { freeBytes, totalBytes } = d();
    return freeBytes != null && totalBytes ? (totalBytes - freeBytes) / totalBytes : null;
  };
  const tn = () => props.data.versions.tronNode;
  return (
    <div class="card mb-4 grid grid-cols-2 gap-3 p-3 sm:grid-cols-[1fr_1.5fr_auto] sm:items-center">
      <div>
        <div class="label">{t('ov_disk_used')}</div>
        <div class="text-base font-semibold tabular-nums">{fmtBytes(d().usedBytes)}</div>
      </div>
      <div>
        <div class="label">{t('ov_disk_free')}</div>
        <div class="flex items-baseline gap-1.5">
          <span class="text-base font-semibold tabular-nums">{fmtBytes(d().freeBytes)}</span>
          <Show when={d().totalBytes}>
            <span class="muted text-xs">/ {fmtBytes(d().totalBytes)}</span>
          </Show>
        </div>
        <Show when={usedFrac() !== null}>
          <div class="mt-1">
            <Bar frac={usedFrac()} />
          </div>
        </Show>
      </div>
      <div class="col-span-2 sm:col-span-1 sm:text-right">
        <Show when={tn()}>
          {(v) => (
            <A href="/node/tron" class="inline-block">
              <Show
                when={v().updateAvailable}
                fallback={
                  <ToneBadge tone="grey" class="!whitespace-normal">
                    {t('ov_up_to_date')}
                    <Show when={v().running}> · {v().running}</Show>
                  </ToneBadge>
                }
              >
                <ToneBadge tone={v().mandatory ? 'red' : 'amber'} class="!whitespace-normal">
                  ⬆ {t('ov_updates')}: {v().running ?? '?'} → {v().latest ?? '?'}
                  <Show when={v().mandatory}> · {t('tn_mandatory')}</Show>
                </ToneBadge>
              </Show>
            </A>
          )}
        </Show>
      </div>
    </div>
  );
}

function ComponentCard(props: { c: ComponentSummary; now: number; onChanged: () => void; patch: (id: string, p: Partial<ComponentSummary>) => void }) {
  const navigate = useNavigate();
  const c = () => props.c;
  const st = () => componentState(c());
  const running = () => c().container?.state === 'running';
  const memText = () => {
    const s = c().stats;
    if (!s) return null;
    return s.memLimit > 0 ? `${fmtBytes(s.memBytes)} / ${fmtBytes(s.memLimit)}` : fmtBytes(s.memBytes);
  };
  const open = () => navigate(`/c/${encodeURIComponent(c().id)}`);
  const act = async (a: 'start' | 'stop' | 'restart') => {
    if (await runAction(c(), a)) props.onChanged();
  };

  return (
    <div
      class="card flex cursor-pointer flex-col gap-2 p-3 transition-colors hover:border-zinc-400 dark:hover:border-zinc-600"
      classList={{ 'opacity-70': !c().enabled }}
      role="link"
      tabindex="0"
      onClick={open}
      onKeyDown={(e) => {
        if (e.key === 'Enter' && e.target === e.currentTarget) open();
      }}
    >
      <div class="flex items-center gap-2">
        <Dot tone={st().tone} title={t(st().label)} />
        <span class="min-w-0 flex-1 truncate font-medium" title={c().id}>
          {c().label}
        </span>
        <Switch
          checked={c().enabled}
          label={c().enabled ? t('enabled') : t('disabled')}
          onChange={async (v) => {
            if (await runSetEnabled(c(), v)) {
              props.patch(c().id, { enabled: v });
              props.onChanged();
            }
          }}
        />
      </div>

      <div class="flex flex-wrap items-center gap-1">
        <StateBadge c={c()} />
        <span class="badge badge-blue" title={t('mode')}>
          {c().mode ?? t('mode_none')}
        </span>
        <Show when={c().container?.version}>
          <span class="badge badge-grey mono" title={t('version')}>
            {c().container!.version}
          </span>
        </Show>
        <Show when={(c().container?.restartCount ?? 0) > 0}>
          <span class="badge badge-amber" title={t('restarts')}>
            ↻ {c().container!.restartCount}
          </span>
        </Show>
      </div>

      <Show when={c().health}>
        {(h) => (
          <div class="line-clamp-2 text-xs" classList={{ 'text-red-600 dark:text-red-400': !h().ok, 'muted': h().ok }} title={h().summary}>
            {h().summary || (h().ok ? 'ok' : t('st_unhealthy'))}
          </div>
        )}
      </Show>

      <dl class="grid grid-cols-3 gap-1 text-xs">
        <div>
          <dt class="muted">{t('cpu')}</dt>
          <dd class="tabular-nums">{c().stats ? fmtPct(c().stats!.cpuPct) : t('na')}</dd>
        </div>
        <div>
          <dt class="muted">{t('mem')}</dt>
          <dd class="truncate tabular-nums" title={memText() ?? ''}>
            {memText() ?? t('na')}
          </dd>
        </div>
        <div>
          <dt class="muted">{t('disk')}</dt>
          <dd class="tabular-nums">{c().disk ? fmtBytes(c().disk!.bytes) : t('na')}</dd>
        </div>
      </dl>

      <div class="mt-auto flex flex-wrap items-center gap-1.5 pt-1">
        <ActionButton class="btn-sm" disabled={running() || !c().container} run={() => act('start')}>
          {t('start')}
        </ActionButton>
        <ActionButton class="btn-sm" disabled={!running()} run={() => act('stop')}>
          {t('stop')}
        </ActionButton>
        <ActionButton class="btn-sm" disabled={!c().container} run={() => act('restart')}>
          {t('restart')}
        </ActionButton>
        <Show when={c().id === 'tron-node'}>
          <A href="/node/tron" class="btn btn-sm btn-ghost text-emerald-700 dark:text-emerald-400" onClick={(e) => e.stopPropagation()}>
            {t('open_node_page')} →
          </A>
        </Show>
        <Show when={running() && since(c().container?.startedAt, props.now)}>
          <span class="muted ml-auto text-[11px]">{t('uptime', { x: since(c().container?.startedAt, props.now) ?? '' })}</span>
        </Show>
      </div>
    </div>
  );
}
