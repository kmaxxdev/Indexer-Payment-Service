import { A } from '@solidjs/router';
import { createMemo, createSignal, For, Show } from 'solid-js';
import { api, type ComponentSummary } from '../api';
import { runSetEnabled } from '../actions';
import { fmtBytes } from '../format';
import { type Key, t } from '../i18n';
import { createPoll } from '../poll';
import { confirmAction, ErrorState, Panel, PageTitle, SectionTitle, Spinner, Switch, toast, toastErr } from '../ui';
import { ComponentPill } from './Chains';
import TronNodePage from './TronNode';

// Nodes (/nodes): our own nodes (TRON Lite FullNode, Erigon, BSC fast node). tron-node, eth-node and bsc-node are listed even when the server
// does not know them yet (shown as "not installed"); any other node component shows up too.

type Known = { id: string; name: Key; note: Key; page: string | null };
const KNOWN: Known[] = [
  { id: 'tron-node', name: 'in_node_tron', note: 'in_node_tron_note', page: '/node/tron' },
  { id: 'eth-node', name: 'in_node_eth', note: 'in_node_eth_note', page: null },
  { id: 'bsc-node', name: 'in_node_bsc', note: 'in_node_bsc_note', page: null },
];

export default function NodesPage() {
  const poll = createPoll(() => api.overview(), () => 10_000);
  const byId = createMemo(() => new Map((poll.data()?.components ?? []).map((c) => [c.id, c])));
  const extra = createMemo(() => (poll.data()?.components ?? []).filter((c) => c.kind === 'node' && !KNOWN.some((k) => k.id === c.id)));
  const [showTron, setShowTron] = createSignal(false);

  return (
    <div class="flex flex-col gap-6">
      <div>
        <PageTitle>{t('nav_nodes')}</PageTitle>
        <p class="t2 mt-1 text-[15px]">{t('in_nodes_sub')}</p>
      </div>

      <Show when={poll.error() && !poll.data()}>
        <ErrorState onRetry={() => void poll.refresh()}>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorState>
      </Show>
      <Show when={!poll.data() && !poll.error()}>
        <div class="t3 flex items-center gap-2 py-8 text-[15px]">
          <Spinner /> {t('loading')}
        </div>
      </Show>

      <Show when={poll.data()}>
        <div class="grid grid-cols-1 gap-3 lg:grid-cols-3">
          <For each={KNOWN}>{(k) => <NodeCard id={k.id} name={t(k.name)} note={t(k.note)} page={k.page} c={byId().get(k.id)} reload={poll.refresh} />}</For>
          <For each={extra()}>{(c) => <NodeCard id={c.id} name={c.label} note="" page={null} c={c} reload={poll.refresh} />}</For>
        </div>

        <Show when={byId().get('tron-node')}>
          <section>
            <SectionTitle title={t('in_node_tron')}>
              <button class="btn btn-sm" aria-expanded={showTron()} onClick={() => setShowTron(!showTron())}>
                {showTron() ? t('in_hide') : t('in_show')}
              </button>
            </SectionTitle>
            <Show when={showTron()}>
              <TronNodePage embedded />
            </Show>
          </section>
        </Show>
      </Show>
    </div>
  );
}

function NodeCard(props: { id: string; name: string; note: string; page: string | null; c: ComponentSummary | undefined; reload: () => Promise<void> }) {
  const [busy, setBusy] = createSignal(false);
  const toggle = async (c: ComponentSummary, v: boolean) => {
    setBusy(true);
    try {
      if (!v) {
        if (await runSetEnabled(c, false)) await props.reload();
        return;
      }
      const ok = await confirmAction({
        title: t('in_cf_node_on_title', { name: props.name }),
        body: t('in_cf_node_on_body', { note: props.note || props.id }),
        confirmLabel: t('in_cf_node_on'),
      });
      if (!ok) return;
      await api.setEnabled(c.id, true);
      toast(`${props.name}: ${t('enabled')}`);
      await props.reload();
    } catch (e) {
      toastErr(e);
    } finally {
      setBusy(false);
    }
  };

  return (
    <Panel class="flex flex-col gap-3">
      <div class="flex items-start gap-3">
        <div class="mr-auto min-w-0">
          <div class="text-[18px] font-semibold text-t1">{props.name}</div>
          <div class="t3 mono text-[13px]">{props.id}</div>
        </div>
        <Show when={props.c}>{(c) => <Switch checked={c().enabled} disabled={busy()} label={c().enabled ? t('enabled') : t('disabled')} onChange={(v) => void toggle(c(), v)} />}</Show>
      </div>
      <div>
        <ComponentPill c={props.c} />
      </div>
      <Show when={props.note}>
        <p class="t2 text-[14.5px]">{props.note}</p>
      </Show>
      <Show
        when={props.c}
        fallback={<p class="t3 text-[14px]">{t('in_node_missing', { id: props.id })}</p>}
      >
        {(c) => (
          <>
            <div class="text-[14.5px]">
              <span class="t3">{t('in_data')}: </span>
              <span class="num t1">{c().disk ? fmtBytes(c().disk!.bytes) : t('na')}</span>
              <Show when={c().mode}>
                <span class="t3"> · {c().mode}</span>
              </Show>
            </div>
            <div class="mt-auto flex flex-wrap gap-4 text-[14.5px]">
              <A class="link" href={`/c/${encodeURIComponent(c().id)}`}>
                {t('in_settings_logs')} →
              </A>
              <Show when={props.page}>
                <A class="link" href={props.page!}>
                  {t('in_node_page')} →
                </A>
              </Show>
            </div>
          </>
        )}
      </Show>
    </Panel>
  );
}
