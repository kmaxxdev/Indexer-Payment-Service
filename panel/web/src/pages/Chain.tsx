import { A, useParams } from '@solidjs/router';
import { type Accessor, createMemo, createSignal, type JSX, Show } from 'solid-js';
import { api, type ComponentDetail } from '../api';
import { getHealth } from '../api/health';
import { runAction, runSetEnabled } from '../actions';
import { CHAIN_META, CHAINS, type ChainId, isChain } from '../chains';
import { fmtAgo, fmtBytes, fmtDuration, fmtInt } from '../format';
import { t } from '../i18n';
import { createPoll } from '../poll';
import { Button, ErrorState, Panel, SectionTitle, Spinner, StatusPill, Switch, componentState, toneLevel } from '../ui';
import { EnvTab, LogsTab, ModeTab, StatusTab } from './Component';

// Chain (/chains/:id): id is a component id (tron-indexer) or a chain id (tron, as Home links it).
// Stages strip, provider (modes as cards), env overrides, logs.

const resolve = (id: string): { comp: string; chain: ChainId | null } => {
  if (isChain(id)) return { comp: CHAIN_META[id].component, chain: id };
  const chain = CHAINS.find((c) => CHAIN_META[c].component === id) ?? null;
  return { comp: id, chain };
};

export default function ChainPage() {
  const params = useParams<{ id: string }>();
  return (
    <Show when={params.id} keyed>
      {(id) => <ChainDetail {...resolve(id)} />}
    </Show>
  );
}

function ChainDetail(props: { comp: string; chain: ChainId | null }) {
  const poll = createPoll(() => api.component(props.comp), () => 10_000);
  const health = createPoll(() => getHealth(), () => 15_000);
  const pipe = createMemo(() => (props.chain ? health.data()?.pipeline.find((p) => p.chain === props.chain) : undefined));

  return (
    <div class="flex flex-col gap-6">
      <div class="text-[14px]">
        <A href="/chains" class="link">
          ← {t('in_back_chains')}
        </A>
      </div>

      <Show when={poll.error() && !poll.data()}>
        <ErrorState onRetry={() => void poll.refresh()}>{poll.errorStatus() === 404 ? t('dt_not_found') : t('load_failed', { msg: poll.error() ?? '' })}</ErrorState>
      </Show>
      <Show when={!poll.data() && !poll.error()}>
        <div class="t3 flex items-center gap-2 py-8 text-[15px]">
          <Spinner /> {t('loading')}
        </div>
      </Show>

      <Show when={poll.data()}>
        {(d) => (
          <>
            <Header d={d} reload={poll.refresh} />

            <div class="grid grid-cols-2 gap-3 md:grid-cols-4">
              <Stage title={t('in_stage_source')} value={pipe()?.provider ?? d().mode ?? t('in_no_provider')} sub={pipe()?.source} />
              <Stage
                title={t('in_stage_indexer')}
                value={<StatusPill level={toneLevel(componentState(d()).tone)}>{t(componentState(d()).label)}</StatusPill>}
                sub={pipe()?.lastEventAt ? `${t('in_last_event')} ${fmtAgo(pipe()!.lastEventAt)}${pipe()!.behindSec != null ? ` · ${t('in_behind', { x: fmtDuration(pipe()!.behindSec! * 1000) })}` : ''}` : undefined}
              />
              <Stage title={t('in_stage_stream')} value={pipe() ? fmtInt(pipe()!.published24h) : t('na')} sub={t('in_published')} />
              <Stage
                title={t('in_stage_readers')}
                value={
                  !pipe() ? (
                    t('na')
                  ) : pipe()!.readers.stalled > 0 ? (
                    <StatusPill level="risk">{t('hm_readers_stalled', { n: pipe()!.readers.stalled })}</StatusPill>
                  ) : pipe()!.readers.total === 0 ? (
                    t('hm_no_readers')
                  ) : (
                    t('hm_readers_ok', { ok: pipe()!.readers.ok, n: pipe()!.readers.total })
                  )
                }
              />
            </div>

            <section>
              <SectionTitle title={t('in_provider_title')} hint={t('in_provider_hint')} />
              <Panel>
                <ModeTab d={d} reload={poll.refresh} />
              </Panel>
            </section>

            <section>
              <SectionTitle title={t('in_env_title')} hint={t('in_env_hint')} />
              <EnvTab d={d} reload={poll.refresh} />
            </section>

            <Fold title={t('in_logs_title')}>
              <LogsTab id={props.comp} />
            </Fold>
            <Fold title={t('in_status_title')}>
              <StatusTab d={d} reload={poll.refresh} />
            </Fold>
          </>
        )}
      </Show>
    </div>
  );
}

function Header(props: { d: Accessor<ComponentDetail>; reload: () => Promise<void> }) {
  const c = () => props.d();
  const running = () => c().container?.state === 'running';
  const act = async (a: 'start' | 'stop' | 'restart') => {
    if (await runAction(c(), a)) await props.reload();
  };
  const facts = () =>
    [c().id, c().container?.version ? t('in_version', { v: c().container!.version! }) : null, c().disk ? fmtBytes(c().disk!.bytes) : null].filter(Boolean).join(' · ');
  return (
    <div class="flex flex-wrap items-center gap-x-4 gap-y-3">
      <div class="mr-auto min-w-0">
        <h1 class="metal text-[28px] leading-tight font-semibold">{c().label}</h1>
        <div class="t3 mt-1 text-[14px]">{facts()}</div>
        <Show when={c().health && !c().health!.ok}>
          <div class="mt-1 text-[14.5px] text-risk">{c().health!.summary}</div>
        </Show>
      </div>
      <label class="t2 flex items-center gap-2 text-[14.5px]">
        <Switch
          checked={c().enabled}
          label={c().enabled ? t('enabled') : t('disabled')}
          onChange={async (v) => {
            if (await runSetEnabled(c(), v)) await props.reload();
          }}
        />
        {c().enabled ? t('enabled') : t('disabled')}
      </label>
      <div class="flex flex-wrap gap-2">
        <Show when={!running()} fallback={<Button onClick={() => void act('stop')}>{t('in_stop')}</Button>}>
          <Button disabled={!c().container} onClick={() => void act('start')}>
            {t('in_start')}
          </Button>
        </Show>
        <Button disabled={!c().container} onClick={() => void act('restart')}>
          {t('in_restart')}
        </Button>
      </div>
    </div>
  );
}

function Stage(props: { title: string; value: JSX.Element; sub?: string | null }) {
  return (
    <div class="panel min-w-0 px-4 py-3">
      <div class="t3 text-[13.5px]">{props.title}</div>
      <div class="mt-1 truncate text-[16px] font-semibold text-t1">{props.value}</div>
      <Show when={props.sub}>
        <div class="t3 mt-0.5 truncate text-[13px]" title={props.sub ?? ''}>
          {props.sub}
        </div>
      </Show>
    </div>
  );
}

function Fold(props: { title: string; children: JSX.Element }) {
  const [open, setOpen] = createSignal(false);
  return (
    <section>
      <SectionTitle title={props.title}>
        <Button size="sm" onClick={() => setOpen(!open())} aria-expanded={open()}>
          {open() ? t('in_hide') : t('in_show')}
        </Button>
      </SectionTitle>
      <Show when={open()}>{props.children}</Show>
    </section>
  );
}
