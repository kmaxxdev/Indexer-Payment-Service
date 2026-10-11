// Deposit trace (U-Trace, restyled per R-Spec): verdict, path through the hub, transaction, address card.
// GET /api/deposits/:chain/:txid. Rendered by Search.tsx when the URL has ?chain=&txid=.
import { A } from '@solidjs/router';
import { createResource, For, type JSX, Match, Show, Switch } from 'solid-js';
import { ApiError, type ChainId } from '../api';
import { type DepositTrace, depositTrace, type StageState, type TraceStage } from '../api/search';
import { CHAIN_META, formatUnits } from '../chains';
import { fmtAgo, fmtTime } from '../format';
import { type Key, t } from '../i18n';
import { Button, ErrorState, errMsg, Hash, type Level, PageTitle, Panel, SectionTitle, Spinner, StatusPill } from '../ui';

const STAGE_LABEL: Record<TraceStage['key'], Key> = {
  block: 'se_st_block',
  detected: 'se_st_detected',
  published: 'se_st_published',
  read: 'se_st_read',
  credited: 'se_st_credited',
};
const STATE: Record<StageState, { level: Level; key: Key }> = {
  done: { level: 'ok', key: 'se_s_done' },
  pending: { level: 'warn', key: 'se_s_pending' },
  failed: { level: 'risk', key: 'se_s_failed' },
  unknown: { level: 'off', key: 'se_s_unknown' },
};
const VERDICT: Record<DepositTrace['verdictLevel'], { level: Level; key: Key }> = {
  ok: { level: 'ok', key: 'se_v_ok' },
  delay: { level: 'warn', key: 'se_v_delay' },
  risk: { level: 'risk', key: 'se_v_risk' },
};

export default function TracePage(props: { chain: ChainId; txid: string }) {
  const [tr, { refetch }] = createResource(
    () => ({ chain: props.chain, txid: props.txid }),
    (k) => depositTrace(k.chain, k.txid),
  );
  return (
    <Switch>
      <Match when={tr.loading && !tr.latest}>
        <div class="t3 flex items-center gap-2 text-[15px]">
          <Spinner /> {t('loading')}
        </div>
      </Match>
      <Match when={tr.error}>
        <ErrorState onRetry={refetch}>{tr.error instanceof ApiError && tr.error.status === 404 ? t('se_trace_missing') : errMsg(tr.error)}</ErrorState>
      </Match>
      <Match when={tr.latest}>{(x) => <Trace tr={x()} chain={props.chain} />}</Match>
    </Switch>
  );
}

function Trace(props: { tr: DepositTrace; chain: ChainId }) {
  const d = () => props.tr.deposit;
  const meta = () => CHAIN_META[d().chain ?? props.chain];
  const amount = () => formatUnits(d().amountRaw, d().decimals);
  const v = () => VERDICT[props.tr.verdictLevel];
  const blockAt = () => (d().blockTsMs ? new Date(d().blockTsMs!).toISOString() : null);

  return (
    <div class="flex flex-col gap-5">
      {/* header */}
      <div class="flex flex-wrap items-end gap-x-4 gap-y-3">
        <div class="min-w-0">
          <div class="t3 text-[14px]">{t('se_trace_kicker', { chain: meta().label, project: props.tr.project || t('na') })}</div>
          <PageTitle class="num mt-1">
            {amount()} <span class="text-[20px]">{d().asset}</span>
          </PageTitle>
        </div>
        <div class="ml-auto flex flex-wrap gap-2">
          <a class="btn" href={meta().tx(d().txid)} target="_blank" rel="noopener noreferrer">
            {t('se_explorer')}
          </a>
        </div>
      </div>

      {/* verdict */}
      <section
        class="panel flex flex-wrap items-center gap-x-3.5 gap-y-2 px-[22px] py-[18px]"
        classList={{ '!border-warn-line bg-warn-band': v().level === 'warn', '!border-risk-line bg-risk-band': v().level === 'risk' }}
        aria-live="polite"
      >
        <StatusPill level={v().level} class="text-[14px]">
          {t(v().key)}
        </StatusPill>
        <span class="min-w-0 flex-[1_1_320px] text-[17px] leading-snug font-semibold text-t1">{props.tr.verdict || t('se_no_verdict')}</span>
      </section>

      {/* path */}
      <Panel>
        <SectionTitle title={t('se_path')} hint={t('se_path_hint')} />
        <ol class="grid grid-cols-1 gap-0 md:grid-cols-5 md:gap-3">
          <For each={props.tr.stages}>{(s, i) => <Stage s={s} last={i() === props.tr.stages.length - 1} />}</For>
        </ol>
      </Panel>

      {/* details */}
      <div class="grid grid-cols-1 gap-5 lg:grid-cols-[minmax(0,1.6fr)_minmax(0,1fr)]">
        <Panel>
          <SectionTitle title={t('se_tx')} />
          <dl>
            <Row k={t('se_k_txid')}>
              <Hash value={d().txid} href={meta().tx(d().txid)} head={12} tail={10} label={t('se_k_txid')} />
            </Row>
            <Show when={d().logIndex !== ''}>
              <Row k={t('se_k_log')}>
                <span class="num t1">{d().logIndex}</span>
              </Row>
            </Show>
            <Row k={t('se_k_amount')}>
              <span class="num t1">{amount()}</span> <span class="t3">{d().asset}</span>
              <span class="sub">{t('se_k_raw', { raw: d().amountRaw, d: d().decimals ?? t('na') })}</span>
            </Row>
            <Row k={t('se_k_asset')}>
              <Show when={d().contract} fallback={<span class="t2">{t('se_native')}</span>}>
                <Hash value={d().contract} href={meta().addr(d().contract)} label={t('se_k_contract')} />
              </Show>
            </Row>
            <Row k={t('se_k_to')}>
              <Hash value={d().to} href={meta().addr(d().to)} label={t('se_k_to')} />
            </Row>
            <Show when={d().from}>
              <Row k={t('se_k_from')}>
                <Hash value={d().from} href={meta().addr(d().from)} label={t('se_k_from')} />
              </Row>
            </Show>
            <Row k={t('se_k_block')}>
              <span class="num t1">{d().block || t('na')}</span>
              <Show when={blockAt()}>
                <span class="sub">{fmtTime(blockAt())}</span>
              </Show>
            </Row>
            <Row k={t('se_k_recorded')}>
              <span class="t1">{fmtTime(d().recordedAt)}</span>
              <Show when={d().recordedAt}>
                <span class="sub">{fmtAgo(d().recordedAt)}</span>
              </Show>
            </Row>
          </dl>
        </Panel>

        <Panel>
          <SectionTitle title={t('se_addr')} />
          <div class="mb-4">
            <Hash value={d().to} href={meta().addr(d().to)} head={10} tail={8} label={t('se_addr')} />
          </div>
          <dl>
            <Row k={t('se_k_owner')}>
              <Show when={props.tr.project} fallback={<span class="t3">{t('na')}</span>}>
                <A class="link" href={`/projects/${encodeURIComponent(props.tr.project)}`}>
                  {props.tr.project}
                </A>
              </Show>
            </Row>
            <Row k={t('se_k_chain')}>
              <span class="t1">{meta().label}</span>
            </Row>
          </dl>
          <div class="mt-4">
            <A href={`/search?q=${encodeURIComponent(d().to)}`}>
              <Button size="sm">{t('se_addr_more')}</Button>
            </A>
          </div>
        </Panel>
      </div>
    </div>
  );
}

function Row(props: { k: string; children: JSX.Element }) {
  return (
    <div class="grid grid-cols-1 gap-x-4 gap-y-0.5 border-t border-line-soft py-2.5 first:border-t-0 first:pt-0 sm:grid-cols-[140px_minmax(0,1fr)]">
      <dt class="t3 text-[14px]">{props.k}</dt>
      <dd class="min-w-0 text-[14.5px] break-words">{props.children}</dd>
    </div>
  );
}

const DOT: Record<StageState, string> = {
  done: 'bg-t2 border-t2',
  pending: 'bg-warn border-warn',
  failed: 'bg-risk border-risk',
  unknown: 'border-dashed border-t3 bg-transparent',
};

function Stage(props: { s: TraceStage; last: boolean }) {
  const st = () => STATE[props.s.state];
  return (
    <li class="relative flex gap-3 pb-5 md:flex-col md:gap-2 md:pb-0">
      {/* rail: vertical on phones, horizontal from md */}
      <div class="flex flex-col items-center md:flex-row">
        <span class={`mt-1 inline-block h-3 w-3 flex-none rounded-full border-2 md:mt-0 ${DOT[props.s.state]}`} aria-hidden="true" />
        <Show when={!props.last}>
          <span class="mt-1 w-px flex-1 bg-line md:mt-0 md:ml-1.5 md:h-px md:w-auto" aria-hidden="true" />
        </Show>
      </div>
      <div class="min-w-0">
        <div class="text-[15px] font-medium" classList={{ 'text-t1': props.s.state !== 'unknown', 't3': props.s.state === 'unknown' }}>
          {t(STAGE_LABEL[props.s.key])}
        </div>
        <div class="mt-0.5 flex flex-wrap items-center gap-2">
          <Show when={props.s.at} fallback={<span class="t3 num text-[13.5px]">{t('na')}</span>}>
            <span class="t2 num text-[13.5px]" title={fmtTime(props.s.at)}>
              {fmtTime(props.s.at).slice(11)}
            </span>
          </Show>
          <Show when={props.s.state !== 'done'}>
            <StatusPill level={st().level}>{t(st().key)}</StatusPill>
          </Show>
        </div>
        <Show when={props.s.detail}>
          <div class="t2 mt-1 text-[13.5px] break-words">{props.s.detail}</div>
        </Show>
      </div>
    </li>
  );
}
