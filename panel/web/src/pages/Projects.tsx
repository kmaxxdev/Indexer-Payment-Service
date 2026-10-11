import { A, useNavigate } from '@solidjs/router';
import { createMemo, For, Show } from 'solid-js';
import { api, type ProjectSummary } from '../api';
import { getHealth, type ProjectHealth, type ReaderState } from '../api/health';
import { CHAIN_META, type ChainId } from '../chains';
import { fmtAgo, fmtDuration, fmtTime } from '../format';
import { t, type Key } from '../i18n';
import { createPoll } from '../poll';
import { Cell, Empty, ErrorState, Num, PageTitle, PrimaryButton, Spinner, StatusPill, TableBox, Th, type Level } from '../ui';

/** Quiet chain chip (colour is for status only); `off` = dashed and dim. */
export function ChainBadge(props: { chain: ChainId; off?: boolean }) {
  return (
    <span
      class={`inline-flex items-center rounded border px-2 py-px text-[13px] whitespace-nowrap ${props.off ? 't3 border-dashed border-line-strong' : 't2 border-line'}`}
      title={props.off ? `${props.chain}: ${t('pr_off')}` : props.chain}
    >
      {CHAIN_META[props.chain].label}
    </span>
  );
}

const RS: Record<ReaderState, { level: Level; key: Key }> = {
  ok: { level: 'ok', key: 'pr_rs_ok' },
  stalled: { level: 'risk', key: 'pr_rs_stalled' },
  no_reader: { level: 'warn', key: 'pr_rs_no_reader' },
  unknown: { level: 'off', key: 'pr_rs_unknown' },
};

export function ReaderPill(props: { state: ReaderState; title?: string }) {
  return (
    <StatusPill level={RS[props.state].level} title={props.title}>
      {t(RS[props.state].key)}
    </StatusPill>
  );
}

export default function ProjectsPage() {
  const navigate = useNavigate();
  const poll = createPoll(() => api.projects(), () => 30_000);
  // health is optional: an older server without /api/health just leaves those columns empty
  const health = createPoll(() => getHealth(), () => 30_000);
  const bySlug = createMemo(() => new Map((health.data()?.projects ?? []).map((p) => [p.slug, p])));
  const open = (p: ProjectSummary) => navigate(`/projects/${encodeURIComponent(p.slug)}`);

  return (
    <div class="flex flex-col gap-5">
      <div class="flex flex-wrap items-center gap-3">
        <PageTitle>{t('pj_title')}</PageTitle>
        <PrimaryButton class="ml-auto" onClick={() => navigate('/projects/new')}>
          + {t('pj_new')}
        </PrimaryButton>
      </div>
      <p class="t2 -mt-2 max-w-3xl text-[15px]">{t('pj_intro')}</p>
      <Show when={poll.error() && !poll.data()}>
        <ErrorState onRetry={() => void poll.refresh()}>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorState>
      </Show>
      <Show when={!poll.data() && !poll.error()}>
        <div class="t3 flex items-center gap-2 py-6 text-[15px]">
          <Spinner /> {t('loading')}
        </div>
      </Show>
      <Show when={poll.data()}>
        {(list) => (
          <Show
            when={list().length > 0}
            fallback={
              <Empty>
                {t('pj_empty')}{' '}
                <A class="link" href="/projects/new">
                  {t('pj_new')}
                </A>
              </Empty>
            }
          >
            <TableBox>
              <table class="tbl">
                <thead>
                  <tr>
                    <Th>{t('pr_col_project')}</Th>
                    <Th>{t('pr_col_chains')}</Th>
                    <Th>{t('pr_col_readers')}</Th>
                    <Th right>{t('pr_col_credited')}</Th>
                    <Th>{t('pr_col_last')}</Th>
                  </tr>
                </thead>
                <tbody>
                  <For each={list()}>{(p) => <Row p={p} h={bySlug().get(p.slug)} onOpen={() => open(p)} />}</For>
                </tbody>
              </table>
            </TableBox>
          </Show>
        )}
      </Show>
    </div>
  );
}

function Row(props: { p: ProjectSummary; h: ProjectHealth | undefined; onOpen: () => void }) {
  const p = () => props.p;
  const h = () => props.h;
  return (
    <tr class="cursor-pointer hover:bg-[#17181D]" onClick={props.onOpen}>
      <Cell sub={t('pr_meta', { slug: p().slug, ago: fmtAgo(p().createdAt) })}>
        <A class="text-[15.5px] font-semibold text-t1 hover:underline" href={`/projects/${encodeURIComponent(p().slug)}`} onClick={(e) => e.stopPropagation()}>
          {p().name}
        </A>
        <Show when={!p().enabled}>
          {' '}
          <StatusPill level="off">{t('pr_off')}</StatusPill>
        </Show>
      </Cell>
      <td>
        <div class="flex flex-wrap gap-1">
          <For each={p().chains} fallback={<span class="t3">{t('pj_no_chains')}</span>}>
            {(c) => <ChainBadge chain={c.chain} off={!c.enabled} />}
          </For>
        </div>
      </td>
      <Cell
        sub={
          h() && h()!.readers.pending > 0
            ? `${t('pr_pending_n', { n: h()!.readers.pending })}${h()!.readers.oldestPendingMs != null ? ` · ${t('pr_d_oldest', { x: fmtDuration(h()!.readers.oldestPendingMs!) })}` : ''}`
            : undefined
        }
      >
        <Show when={h()} fallback={<span class="t3">{t('na')}</span>}>
          {(x) => <ReaderPill state={x().readers.state} title={x().readers.detail} />}
        </Show>
      </Cell>
      <Cell right sub={h() ? t('pr_detected', { n: h()!.detected24h }) : p().deposits24h != null ? t('pr_detected', { n: p().deposits24h! }) : undefined}>
        <Num value={h()?.credited24h ?? null} />
        <Show when={(h()?.notCredited ?? 0) > 0}>
          <div class="mt-1">
            <StatusPill level="warn">{t('pr_not_credited', { n: h()!.notCredited! })}</StatusPill>
          </div>
        </Show>
      </Cell>
      <Cell sub={h()?.lastDepositAt ? fmtTime(h()!.lastDepositAt) : undefined}>
        <span class="t2">{h()?.lastDepositAt ? fmtAgo(h()!.lastDepositAt) : t('na')}</span>
      </Cell>
    </tr>
  );
}
