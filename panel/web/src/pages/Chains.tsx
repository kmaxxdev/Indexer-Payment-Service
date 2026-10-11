import { A } from '@solidjs/router';
import { createMemo, createSignal, For, onCleanup, Show } from 'solid-js';
import { api, type ComponentSummary } from '../api';
import { getHealth, type PipelineRow } from '../api/health';
import { runSetEnabled } from '../actions';
import { CHAIN_META, CHAINS, type ChainId } from '../chains';
import { fmtAgo, fmtDuration, fmtInt, fmtTime } from '../format';
import { t } from '../i18n';
import { createPoll } from '../poll';
import { Cell, componentState, ErrorState, Num, PageTitle, Spinner, StatusPill, Switch, TableBox, Th, toneLevel } from '../ui';

// Chains (/chains): one row per chain indexer. State from the component list, live numbers from /api/health.

const BEHIND_WARN_SEC = 120;

/** Status pill for a component (shape + word). */
export function ComponentPill(props: { c: ComponentSummary | undefined }) {
  return (
    <Show when={props.c} fallback={<StatusPill level="off">{t('in_not_installed')}</StatusPill>}>
      {(c) => {
        const s = () => componentState(c());
        return <StatusPill level={toneLevel(s().tone)}>{t(s().label)}</StatusPill>;
      }}
    </Show>
  );
}

export default function ChainsPage() {
  const comps = createPoll(() => api.overview(), () => 10_000);
  const health = createPoll(() => getHealth(), () => 10_000);
  const [now, setNow] = createSignal(Date.now());
  const tick = setInterval(() => setNow(Date.now()), 10_000);
  onCleanup(() => clearInterval(tick));

  const byId = createMemo(() => new Map((comps.data()?.components ?? []).map((c) => [c.id, c])));
  const pipe = createMemo(() => new Map((health.data()?.pipeline ?? []).map((p) => [p.chain, p])));
  const reload = () => Promise.all([comps.refresh(), health.refresh()]);

  return (
    <div class="flex flex-col gap-5">
      <div class="flex flex-wrap items-end gap-3">
        <div class="mr-auto">
          <PageTitle>{t('nav_chains')}</PageTitle>
          <p class="t2 mt-1 text-[15px]">{t('in_chains_sub')}</p>
        </div>
        <A href="/components" class="link text-[14px]">
          {t('in_all_components')} →
        </A>
      </div>

      <Show when={comps.error() && !comps.data()}>
        <ErrorState onRetry={() => void reload()}>{t('load_failed', { msg: comps.error() ?? '' })}</ErrorState>
      </Show>
      <Show when={health.error() && comps.data()}>
        <p class="t3 text-[14px]">{t('in_health_unavailable', { msg: health.error() ?? '' })}</p>
      </Show>
      <Show when={!comps.data() && !comps.error()}>
        <div class="t3 flex items-center gap-2 py-8 text-[15px]">
          <Spinner /> {t('loading')}
        </div>
      </Show>

      <Show when={comps.data()}>
        <TableBox>
          <table class="tbl">
            <thead>
              <tr>
                <Th>{t('in_chain')}</Th>
                <Th>{t('in_state')}</Th>
                <Th>{t('in_provider')}</Th>
                <Th>{t('in_last_event')}</Th>
                <Th right>{t('in_published')}</Th>
                <Th>{t('in_readers')}</Th>
                <Th>{t('in_on')}</Th>
                <Th />
              </tr>
            </thead>
            <tbody>
              <For each={CHAINS}>{(chain) => <ChainRow chain={chain} c={byId().get(CHAIN_META[chain].component)} p={pipe().get(chain)} now={now()} reload={reload} />}</For>
            </tbody>
          </table>
        </TableBox>
      </Show>
    </div>
  );
}

function ChainRow(props: { chain: ChainId; c: ComponentSummary | undefined; p: PipelineRow | undefined; now: number; reload: () => Promise<unknown> }) {
  const meta = () => CHAIN_META[props.chain];
  const provider = () => props.p?.provider ?? props.c?.mode ?? null;
  const behind = () => (props.p?.behindSec == null ? null : fmtDuration(props.p.behindSec * 1000));
  const href = () => `/chains/${props.c?.id ?? meta().component}`;
  const [busy, setBusy] = createSignal(false);
  return (
    <tr>
      <Cell strong sub={meta().component}>
        <A href={href()} class="text-t1 hover:text-link-hover">
          {meta().label}
        </A>
      </Cell>
      <Cell sub={props.c?.health && !props.c.health.ok ? props.c.health.summary : undefined}>
        <ComponentPill c={props.c} />
      </Cell>
      <Cell sub={props.p?.source || undefined}>
        <Show when={provider()} fallback={<span class="t3">{t('in_no_provider')}</span>}>
          <span class="t1">{provider()}</span>
        </Show>
      </Cell>
      <Cell sub={props.p?.lastEventAt ? fmtTime(props.p.lastEventAt) : undefined}>
        <span class="t2">{props.p?.lastEventAt ? fmtAgo(props.p.lastEventAt, props.now) : t('na')}</span>
        <Show when={behind()}>
          {' '}
          <Show when={(props.p?.behindSec ?? 0) > BEHIND_WARN_SEC} fallback={<span class="t3 num text-[13.5px]">· {t('in_behind', { x: behind()! })}</span>}>
            <StatusPill level="warn">{t('in_behind', { x: behind()! })}</StatusPill>
          </Show>
        </Show>
      </Cell>
      <Cell right>
        <Num value={props.p ? fmtInt(props.p.published24h) : null} />
      </Cell>
      <Cell>
        <Show when={props.p} fallback={<span class="t3">{t('na')}</span>}>
          {(p) => (
            <Show
              when={p().readers.total > 0}
              fallback={<span class="t3">{t('hm_no_readers')}</span>}
            >
              <Show when={p().readers.stalled > 0} fallback={<span class="t2">{t('hm_readers_ok', { ok: p().readers.ok, n: p().readers.total })}</span>}>
                <StatusPill level="risk">{t('hm_readers_stalled', { n: p().readers.stalled })}</StatusPill>
              </Show>
            </Show>
          )}
        </Show>
      </Cell>
      <td>
        <Show when={props.c}>
          {(c) => (
            <Switch
              checked={c().enabled}
              disabled={busy()}
              label={c().enabled ? t('enabled') : t('disabled')}
              onChange={async (v) => {
                setBusy(true);
                try {
                  if (await runSetEnabled(c(), v)) await props.reload();
                } finally {
                  setBusy(false);
                }
              }}
            />
          )}
        </Show>
      </td>
      <td class="r">
        <A href={href()} class="link text-[14px] whitespace-nowrap">
          {t('in_configure')} →
        </A>
      </td>
    </tr>
  );
}
