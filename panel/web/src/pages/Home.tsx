import { A } from '@solidjs/router';
import { createMemo, createSignal, For, Match, onCleanup, Show, Switch } from 'solid-js';
import { api } from '../api';
import { getHealth, type Health, type PipelineRow, type Problem, type ProjectHealth } from '../api/health';
import { CHAIN_META } from '../chains';
import { fmtAgo, fmtDuration, fmtInt, fmtTime } from '../format';
import { type Key, t } from '../i18n';
import { createPoll } from '../poll';
import { Bar, Cell, ErrorState, type Level, Num, Panel, SectionTitle, Spinner, StatusPill, TableBox, Th } from '../ui';

// Home (R-Home): verdict + problems, deposit pipeline, projects, capacity, recent changes. GET /api/health every 10 s.

const BEHIND_WARN_SEC = 120;

export default function Home() {
  const health = createPoll(getHealth, () => 10_000);
  const audit = createPoll(() => api.audit(50), () => 30_000);
  const [now, setNow] = createSignal(Date.now());
  const tick = setInterval(() => setNow(Date.now()), 5_000);
  onCleanup(() => clearInterval(tick));

  return (
    <div class="flex flex-col gap-7">
      <Switch>
        <Match when={health.data()}>{(h) => <HealthView h={h()} now={now()} />}</Match>
        <Match when={health.error()}>
          <ErrorState onRetry={() => void health.refresh()}>
            {health.errorStatus() === 404 ? t('hm_health_missing') : t('hm_health_failed', { msg: health.error() ?? '' })}
          </ErrorState>
        </Match>
        <Match when={true}>
          <div class="t3 flex items-center gap-2 py-10 text-[15px]">
            <Spinner /> {t('loading')}
          </div>
        </Match>
      </Switch>

      <Show when={audit.data()}>
        {(entries) => {
          const recent = () => entries().filter((e) => now() - new Date(e.at).getTime() < 3_600_000).slice(0, 6);
          return (
            <Panel label={t('hm_changes')} class="max-w-xl">
              <div class="mb-3 flex items-center">
                <h2 class="text-[18px] font-semibold text-t1">{t('hm_changes')}</h2>
                <A href="/users" class="link ml-auto text-[14px]">
                  {t('hm_audit')}
                </A>
              </div>
              <Show when={recent().length} fallback={<div class="t3 text-[14px]">{t('hm_changes_none')}</div>}>
                <div class="flex flex-col gap-2">
                  <For each={recent()}>
                    {(e) => (
                      <div class="flex gap-3.5 text-[14px] leading-snug">
                        <span class="num t3 w-16 flex-none" title={fmtTime(e.at)}>
                          {fmtTime(e.at).slice(11, 16)}
                        </span>
                        <span class="t2 min-w-0 break-words">
                          {e.user ? <span class="t1">{e.user} </span> : null}
                          {e.action}
                          {e.target ? ` · ${e.target}` : ''}
                        </span>
                      </div>
                    )}
                  </For>
                </div>
              </Show>
            </Panel>
          );
        }}
      </Show>
    </div>
  );
}

function HealthView(props: { h: Health; now: number }) {
  const enabled = createMemo(() => props.h.pipeline.filter((r) => r.enabled));
  const off = createMemo(() => props.h.pipeline.filter((r) => !r.enabled));
  return (
    <>
      <Verdict h={props.h} chains={enabled().length} now={props.now} />

      <section aria-labelledby="hm-pipeline">
        <SectionTitle id="hm-pipeline" title={t('hm_pipeline')} hint={t('hm_pipeline_sub')} />
        <TableBox footer={off().length ? t('hm_off_list', { list: off().map((r) => CHAIN_META[r.chain].label).join(', ') }) : undefined}>
          <table class="tbl">
            <thead>
              <tr>
                <Th>{t('hm_chain')}</Th>
                <Th>{t('hm_source')}</Th>
                <Th>{t('hm_last_event')}</Th>
                <Th>{t('hm_behind')}</Th>
                <Th right>{t('hm_published')}</Th>
                <Th>{t('hm_readers')}</Th>
              </tr>
            </thead>
            <tbody>
              <For each={enabled()} fallback={<EmptyRow cols={6} text={t('hm_title_none')} />}>
                {(r) => <PipeRow r={r} now={props.now} />}
              </For>
            </tbody>
          </table>
        </TableBox>
      </section>

      <section aria-labelledby="hm-projects">
        <SectionTitle id="hm-projects" title={t('hm_projects')} hint={t('hm_projects_sub')}>
          <A href="/projects/new" class="btn btn-primary">
            {t('hm_new_project')}
          </A>
        </SectionTitle>
        <TableBox>
          <table class="tbl">
            <thead>
              <tr>
                <Th>{t('hm_project')}</Th>
                <Th>{t('hm_readers')}</Th>
                <Th right>{t('hm_credited')}</Th>
                <Th>{t('hm_last_deposit')}</Th>
              </tr>
            </thead>
            <tbody>
              <For each={props.h.projects} fallback={<EmptyRow cols={4} text={t('hm_no_projects')} />}>
                {(p) => <ProjectRow p={p} now={props.now} />}
              </For>
            </tbody>
          </table>
        </TableBox>
      </section>

      <Capacity h={props.h} />
    </>
  );
}

const SEV: Record<Problem['severity'], { level: Level; key: Key }> = {
  risk: { level: 'risk', key: 'hm_sev_risk' },
  delay: { level: 'warn', key: 'hm_sev_delay' },
  info: { level: 'off', key: 'hm_sev_info' },
};

function Verdict(props: { h: Health; chains: number; now: number }) {
  const serious = () => props.h.problems.filter((p) => p.severity !== 'info').length;
  const title = () => {
    if (props.chains === 0) return t('hm_title_none');
    const k = serious();
    if (k === 0) return t('hm_title_ok', { n: props.chains });
    return k === 1 ? t('hm_title_issue1', { n: props.chains }) : t('hm_title_issues', { n: props.chains, k });
  };
  const v = () => props.h.verdict;
  return (
    <section
      class="panel overflow-hidden"
      classList={{ '!border-warn-line': v() === 'degraded', '!border-risk-line': v() === 'at_risk' }}
      aria-label={t('hm_ok')}
    >
      <div class="flex flex-wrap items-center gap-x-3.5 gap-y-2 px-[22px] py-[18px]" classList={{ 'bg-warn-band': v() === 'degraded', 'bg-risk-band': v() === 'at_risk' }}>
        <Switch>
          <Match when={v() === 'ok'}>
            <StatusPill level="ok" class="text-[14px]">
              {t('hm_ok')}
            </StatusPill>
          </Match>
          <Match when={v() === 'degraded'}>
            <StatusPill level="warn" class="text-[14px]">
              {t('hm_degraded')}
            </StatusPill>
          </Match>
          <Match when={v() === 'at_risk'}>
            <StatusPill level="risk" class="text-[14px]">
              {t('hm_at_risk')}
            </StatusPill>
          </Match>
        </Switch>
        <h1 class="text-[20px] leading-snug font-semibold text-t1 sm:text-[24px]">{title()}</h1>
        <span class="t3 ml-auto text-[13px]" title={fmtTime(props.h.checkedAt)}>
          {t('hm_checked', { x: fmtAgo(props.h.checkedAt, props.now) })}
        </span>
      </div>
      <For each={props.h.problems}>
        {(p) => (
          <div class="flex flex-wrap items-center gap-x-4 gap-y-2 border-t border-line px-[22px] py-3.5">
            <StatusPill level={SEV[p.severity].level} class="min-w-[108px] justify-center">
              {t(SEV[p.severity].key)}
            </StatusPill>
            <div class="min-w-0 flex-[1_1_420px]">
              <div class="text-[15.5px] font-medium text-t1">{p.title}</div>
              <div class="t2 mt-0.5 text-[14px]">
                {p.detail}
                <Show when={p.since}>
                  <span class="t3">
                    {p.detail ? ' · ' : ''}
                    {t('hm_since', { x: fmtAgo(p.since, props.now) })}
                  </span>
                </Show>
              </div>
            </div>
            <Show when={p.href}>
              {(href) => (
                <A href={href()} class="btn btn-sm">
                  {t('hm_open')}
                </A>
              )}
            </Show>
          </div>
        )}
      </For>
    </section>
  );
}

function PipeRow(props: { r: PipelineRow; now: number }) {
  const r = () => props.r;
  const behind = () => (r().behindSec == null ? null : fmtDuration(r().behindSec! * 1000));
  return (
    <tr>
      <Cell strong sub={r().provider ?? undefined}>
        <A href={`/chains/${r().chain}`} class="text-t1 hover:text-link-hover">
          {CHAIN_META[r().chain].label}
        </A>
      </Cell>
      <Cell sub={r().component}>{r().source || t('na')}</Cell>
      <Cell sub={r().lastEventAt ? fmtTime(r().lastEventAt) : undefined}>
        <Show when={r().running} fallback={<StatusPill level="risk">{t('hm_stopped')}</StatusPill>}>
          {r().lastEventAt ? fmtAgo(r().lastEventAt, props.now) : t('na')}
        </Show>
      </Cell>
      <Cell>
        <Show when={behind()} fallback={<span class="t3">{t('na')}</span>}>
          <Show when={(r().behindSec ?? 0) > BEHIND_WARN_SEC} fallback={<span class="num">{behind()}</span>}>
            <StatusPill level="warn">{behind()}</StatusPill>
          </Show>
        </Show>
      </Cell>
      <Cell right>
        <Num value={fmtInt(r().published24h)} />
      </Cell>
      <Cell sub={r().readers.total > 0 && r().readers.stalled > 0 ? t('hm_readers_ok', { ok: r().readers.ok, n: r().readers.total }) : undefined}>
        <Switch fallback={<span>{t('hm_readers_ok', { ok: r().readers.ok, n: r().readers.total })}</span>}>
          <Match when={r().readers.total === 0}>
            <span class="t3">{t('hm_no_readers')}</span>
          </Match>
          <Match when={r().readers.stalled > 0}>
            <StatusPill level="risk">{t('hm_readers_stalled', { n: r().readers.stalled })}</StatusPill>
          </Match>
        </Switch>
      </Cell>
    </tr>
  );
}

const READER: Record<ProjectHealth['readers']['state'], { level: Level; key: Key }> = {
  ok: { level: 'ok', key: 'hm_r_ok' },
  stalled: { level: 'risk', key: 'hm_r_stalled' },
  no_reader: { level: 'warn', key: 'hm_r_no_reader' },
  unknown: { level: 'off', key: 'hm_r_unknown' },
};

function ProjectRow(props: { p: ProjectHealth; now: number }) {
  const p = () => props.p;
  const rs = () => READER[p().readers.state];
  const readerSub = () => {
    const parts: string[] = [];
    if (p().readers.pending > 0) parts.push(t('hm_waiting', { n: fmtInt(p().readers.pending) }));
    if (p().readers.oldestPendingMs != null && p().readers.pending > 0) parts.push(t('hm_oldest', { x: fmtDuration(p().readers.oldestPendingMs!) }));
    if (p().readers.detail) parts.push(p().readers.detail);
    return parts.join(' · ') || undefined;
  };
  const chainsSub = () => [t('hm_chains_n', { n: p().chains.length }), p().chains.map((c) => CHAIN_META[c].label).join(', ')].filter(Boolean).join(' · ');
  return (
    <tr>
      <Cell sub={chainsSub()}>
        <A href={`/projects/${encodeURIComponent(p().slug)}`} class="text-[15.5px] font-semibold text-t1 hover:text-link-hover">
          {p().name}
        </A>
      </Cell>
      <Cell sub={p().enabled ? readerSub() : undefined}>
        <Show when={p().enabled} fallback={<StatusPill level="off">{t('hm_project_off')}</StatusPill>}>
          <Show when={rs().level !== 'ok'} fallback={<span>{t(rs().key)}</span>}>
            <StatusPill level={rs().level}>{t(rs().key)}</StatusPill>
          </Show>
        </Show>
      </Cell>
      <Cell
        right
        sub={(p().notCredited ?? 0) > 0 ? t('hm_not_credited', { n: fmtInt(p().notCredited) }) : p().credited24h == null ? t('hm_detected', { n: fmtInt(p().detected24h) }) : undefined}
        subClass={(p().notCredited ?? 0) > 0 ? '!text-warn' : ''}
      >
        <Show when={p().credited24h != null} fallback={<span class="t3">{t('na')}</span>}>
          <Num value={fmtInt(p().credited24h)} unit={t('hm_of', { n: fmtInt(p().detected24h) })} />
        </Show>
      </Cell>
      <Cell sub={p().lastDepositAt ? fmtTime(p().lastDepositAt) : undefined}>{p().lastDepositAt ? fmtAgo(p().lastDepositAt, props.now) : t('never')}</Cell>
    </tr>
  );
}

function Capacity(props: { h: Health }) {
  const flagged = () => props.h.capacity.some((c) => c.level !== 'ok');
  const val = (used: number | null, total: number | null, unit: string) =>
    used == null ? t('na') : total == null ? `${fmtInt(used)} ${unit}` : `${fmtInt(used)} / ${fmtInt(total)} ${unit}`;
  return (
    <Show when={props.h.capacity.length}>
      <Show
        when={flagged()}
        fallback={
          <div class="panel flex flex-wrap items-center gap-3 px-[22px] py-3.5 text-[15px]" title={props.h.capacity.map((c) => `${c.name}: ${val(c.used, c.total, c.unit)}`).join('\n')}>
            <span class="font-semibold text-t1">{t('hm_capacity')}</span>
            <StatusPill level="ok">{t('hm_capacity_ok')}</StatusPill>
          </div>
        }
      >
        <Panel label={t('hm_capacity')}>
          <h2 class="mb-4 text-[18px] font-semibold text-t1">{t('hm_capacity')}</h2>
          <div class="grid gap-5 sm:grid-cols-2 lg:grid-cols-3">
            <For each={props.h.capacity}>
              {(c) => (
                <div>
                  <div class="flex items-baseline gap-2">
                    <span class="t2 text-[14.5px]">{c.name}</span>
                    <span class="ml-auto">
                      <Show when={c.level !== 'ok'} fallback={<Num value={val(c.used, c.total, c.unit)} />}>
                        <StatusPill level={c.level}>{val(c.used, c.total, c.unit)}</StatusPill>
                      </Show>
                    </span>
                  </div>
                  <div class="mt-2">
                    <Bar frac={c.used != null && c.total ? c.used / c.total : null} tone={c.level === 'risk' ? 'red' : c.level === 'warn' ? 'amber' : 'green'} />
                  </div>
                  <Show when={c.note}>
                    <div class="t3 mt-1.5 text-[13px]">{c.note}</div>
                  </Show>
                </div>
              )}
            </For>
          </div>
        </Panel>
      </Show>
    </Show>
  );
}

function EmptyRow(props: { cols: number; text: string }) {
  return (
    <tr>
      <td colSpan={props.cols} class="t3 py-6 text-center">
        {props.text}
      </td>
    </tr>
  );
}
