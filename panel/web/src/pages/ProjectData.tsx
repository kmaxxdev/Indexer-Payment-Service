import { createEffect, createMemo, createSignal, For, on, onCleanup, Show } from 'solid-js';
import { api, type Deposit, type WalletPage } from '../api';
import { CHAIN_META, CHAINS, type ChainId, formatUnits, shortHash } from '../chains';
import { fmtAgo, fmtInt, fmtTime } from '../format';
import { lang, t, type Key } from '../i18n';
import { CopyButton, Empty, ErrorNote, Spinner } from '../ui';
import type { ProjectCtx } from './Project';
import { ChainBadge } from './Projects';

const DAY = 86_400_000;

export function Segmented<T extends string>(props: { value: T; options: { value: T; label: string }[]; onChange: (v: T) => void; label?: string }) {
  return (
    <div class="inline-flex overflow-hidden rounded-md border border-zinc-300 text-xs dark:border-zinc-700" role="group" aria-label={props.label}>
      <For each={props.options}>
        {(o) => (
          <button
            type="button"
            class="px-2.5 py-1 font-medium whitespace-nowrap"
            classList={{
              'bg-zinc-800 text-white dark:bg-zinc-200 dark:text-zinc-900': props.value === o.value,
              'text-zinc-600 hover:bg-zinc-200 dark:text-zinc-400 dark:hover:bg-zinc-800': props.value !== o.value,
            }}
            aria-pressed={props.value === o.value}
            onClick={() => props.onChange(o.value)}
          >
            {o.label}
          </button>
        )}
      </For>
    </div>
  );
}

function ExplorerLink(props: { href: string; children: string; title?: string }) {
  return (
    <a href={props.href} target="_blank" rel="noopener noreferrer" class="mono text-sky-700 hover:underline dark:text-sky-400" title={props.title ?? t('pj_explorer')}>
      {props.children}
    </a>
  );
}

// ---------------- Wallets ----------------

const LIMIT = 50;

export function WalletsTab(props: { ctx: ProjectCtx }) {
  const p = () => props.ctx.p();
  const enabled = createMemo(() => p().chainsDetail.filter((c) => c.enabled).map((c) => c.chain));
  const [chainSel, setChainSel] = createSignal<ChainId | null>(null);
  const chain = () => {
    const s = chainSel();
    return s && enabled().includes(s) ? s : (enabled()[0] ?? null);
  };
  const [q, setQ] = createSignal('');
  const [qDeb, setQDeb] = createSignal('');
  const [onlyNew, setOnlyNew] = createSignal(false);
  const [offset, setOffset] = createSignal(0);
  const [page, setPage] = createSignal<WalletPage | null>(null);
  const [err, setErr] = createSignal<string | null>(null);
  const [loading, setLoading] = createSignal(false);

  let timer: ReturnType<typeof setTimeout> | undefined;
  onCleanup(() => clearTimeout(timer));
  const onSearch = (v: string) => {
    setQ(v);
    clearTimeout(timer);
    timer = setTimeout(() => {
      setOffset(0);
      setQDeb(v.trim());
    }, 300);
  };

  let seq = 0;
  const load = async () => {
    const c = chain();
    if (!c) return;
    const my = ++seq;
    setLoading(true);
    try {
      const r = await api.wallets(p().slug, { chain: c, q: qDeb(), since: onlyNew() ? new Date(Date.now() - DAY).toISOString() : null, limit: LIMIT, offset: offset() });
      if (my === seq) {
        setPage(r);
        setErr(null);
      }
    } catch (e) {
      if (my === seq) setErr(e instanceof Error ? e.message : String(e));
    } finally {
      if (my === seq) setLoading(false);
    }
  };
  createEffect(on([chain, qDeb, onlyNew, offset], () => void load()));

  const items = () => page()?.items ?? [];
  const total = () => page()?.total ?? null;
  const hasNext = () => (total() !== null ? offset() + items().length < total()! : items().length >= LIMIT);
  const range = () => {
    if (!items().length) return '';
    const from = fmtInt(offset() + 1);
    const to = fmtInt(offset() + items().length);
    return total() !== null ? t('pj_w_range', { from, to, total: fmtInt(total()) }) : t('pj_w_range_open', { from, to });
  };

  return (
    <Show when={enabled().length > 0} fallback={<div class="card"><Empty>{t('pj_no_enabled')}</Empty></div>}>
      <div class="space-y-3">
        <div class="flex flex-wrap items-center gap-2">
          <select
            class="input w-auto"
            aria-label={t('pj_chain')}
            value={chain() ?? ''}
            onChange={(e) => {
              setOffset(0);
              setChainSel(e.currentTarget.value as ChainId);
            }}
          >
            <For each={enabled()}>{(c) => <option value={c}>{CHAIN_META[c].label}</option>}</For>
          </select>
          <input class="input mono min-w-48 flex-1 sm:max-w-sm" type="search" placeholder={t('pj_search')} spellcheck={false} value={q()} onInput={(e) => onSearch(e.currentTarget.value)} />
          <label class="flex items-center gap-1.5 text-[13px] whitespace-nowrap">
            <input
              type="checkbox"
              class="accent-emerald-600"
              checked={onlyNew()}
              onChange={(e) => {
                setOffset(0);
                setOnlyNew(e.currentTarget.checked);
              }}
            />
            {t('pj_only_new')}
          </label>
          <button class="btn btn-sm ml-auto" onClick={() => void load()} disabled={loading()}>
            <Show when={loading()}>
              <Spinner />
            </Show>
            {t('refresh')}
          </button>
        </div>

        <Show when={err()}>
          <ErrorNote>{t('load_failed', { msg: err() ?? '' })}</ErrorNote>
        </Show>
        <Show when={page()?.error}>
          <ErrorNote>
            <div class="font-medium">{t('pj_w_error')}</div>
            <div class="mono mt-1 text-xs break-all whitespace-pre-wrap">{page()!.error}</div>
          </ErrorNote>
        </Show>

        <div class="card overflow-x-auto" classList={{ 'opacity-60': loading() && !!page() }}>
          <Show
            when={page()}
            fallback={
              <Show when={!err()}>
                <div class="muted flex items-center gap-2 p-4 text-sm">
                  <Spinner /> {t('loading')}
                </div>
              </Show>
            }
          >
            <Show when={items().length > 0} fallback={<Empty>{t('pj_w_empty')}</Empty>}>
              <table class="tbl">
                <thead>
                  <tr>
                    <th>{t('pj_address')}</th>
                    <th>{t('pj_created')}</th>
                    <th>{t('pj_label')}</th>
                    <th>{t('pj_status')}</th>
                  </tr>
                </thead>
                <tbody>
                  <For each={items()}>
                    {(w) => (
                      <tr>
                        <td class="min-w-64">
                          <div class="flex items-center gap-1.5">
                            <ExplorerLink href={CHAIN_META[chain()!].addr(w.address)}>{w.address}</ExplorerLink>
                            <CopyButton text={w.address} class="btn-ghost !px-1.5 opacity-70 hover:opacity-100" />
                          </div>
                        </td>
                        <td class="whitespace-nowrap" title={fmtTime(w.createdAt)}>
                          {w.createdAt ? fmtAgo(w.createdAt) : t('na')}
                        </td>
                        <td class="max-w-56 truncate" title={w.label ?? ''}>
                          {w.label ?? <span class="muted">{t('na')}</span>}
                        </td>
                        <td>
                          <Show when={w.status} fallback={<span class="muted">{t('na')}</span>}>
                            <span class={`badge ${w.status!.toUpperCase() === 'ACTIVE' ? 'badge-green' : 'badge-grey'}`}>{w.status}</span>
                          </Show>
                        </td>
                      </tr>
                    )}
                  </For>
                </tbody>
              </table>
            </Show>
          </Show>
        </div>

        <Show when={page() && (offset() > 0 || hasNext())}>
          <div class="flex items-center gap-2 text-xs">
            <span class="muted tabular-nums">{range()}</span>
            <div class="ml-auto flex gap-1.5">
              <button class="btn btn-sm" disabled={offset() === 0 || loading()} onClick={() => setOffset(Math.max(0, offset() - LIMIT))}>
                {t('pj_prev')}
              </button>
              <button class="btn btn-sm" disabled={!hasNext() || loading()} onClick={() => setOffset(offset() + LIMIT)}>
                {t('pj_next')}
              </button>
            </div>
          </div>
        </Show>
        <Show when={page() && offset() === 0 && !hasNext() && total() !== null}>
          <div class="muted text-xs tabular-nums">{t('pj_w_total', { n: fmtInt(total()) })}</div>
        </Show>
      </div>
    </Show>
  );
}

// ---------------- Deposits ----------------

type Period = '24h' | '7d' | '30d' | 'all';
const PERIOD_MS: Record<Period, number | null> = { '24h': DAY, '7d': 7 * DAY, '30d': 30 * DAY, all: null };
const PERIOD_KEY: Record<Period, Key> = { '24h': 'pj_p_24h', '7d': 'pj_p_7d', '30d': 'pj_p_30d', all: 'pj_p_all' };

export function DepositsTab(props: { ctx: ProjectCtx }) {
  const p = () => props.ctx.p();
  const chains = createMemo(() => {
    const cfg = p().chainsDetail.filter((c) => c.enabled || c.tenantId !== null).map((c) => c.chain);
    return cfg.length ? cfg : [...CHAINS];
  });
  const [chain, setChain] = createSignal<ChainId | 'all'>('all');
  const [period, setPeriod] = createSignal<Period>('7d');
  const [items, setItems] = createSignal<Deposit[]>([]);
  const [next, setNext] = createSignal<number | null>(null);
  const [loaded, setLoaded] = createSignal(false);
  const [loading, setLoading] = createSignal(false);
  const [err, setErr] = createSignal<string | null>(null);
  // `since` is fixed when the filter changes, so "load more" pages the same window.
  let since: string | null = null;
  let seq = 0;

  const load = async (more: boolean) => {
    const my = ++seq;
    if (!more) {
      const ms = PERIOD_MS[period()];
      since = ms ? new Date(Date.now() - ms).toISOString() : null;
    }
    setLoading(true);
    try {
      const c = chain();
      const r = await api.deposits(p().slug, { chain: c === 'all' ? null : c, since, before: more ? next() : null, limit: 100 });
      if (my !== seq) return;
      setItems(more ? [...items(), ...r.items] : r.items);
      setNext(r.nextBefore);
      setErr(null);
      setLoaded(true);
    } catch (e) {
      if (my === seq) setErr(e instanceof Error ? e.message : String(e));
    } finally {
      if (my === seq) setLoading(false);
    }
  };
  createEffect(on([chain, period], () => void load(false)));

  const sep = () => (lang() === 'ru' ? ',' : '.');

  return (
    <div class="space-y-3">
      <div class="flex flex-wrap items-center gap-2">
        <select class="input w-auto" aria-label={t('pj_chain')} value={chain()} onChange={(e) => setChain(e.currentTarget.value as ChainId | 'all')}>
          <option value="all">{t('pj_all_chains')}</option>
          <For each={chains()}>{(c) => <option value={c}>{CHAIN_META[c].label}</option>}</For>
        </select>
        <Segmented
          label={t('pj_period')}
          value={period()}
          onChange={setPeriod}
          options={(['24h', '7d', '30d', 'all'] as Period[]).map((v) => ({ value: v, label: t(PERIOD_KEY[v]) }))}
        />
        <span class="muted ml-auto text-xs tabular-nums">{loaded() ? t('pj_d_shown', { n: fmtInt(items().length) }) : ''}</span>
        <button class="btn btn-sm" onClick={() => void load(false)} disabled={loading()}>
          <Show when={loading()}>
            <Spinner />
          </Show>
          {t('refresh')}
        </button>
      </div>

      <Show when={err()}>
        <ErrorNote>{t('load_failed', { msg: err() ?? '' })}</ErrorNote>
      </Show>

      <div class="card overflow-x-auto">
        <Show
          when={loaded()}
          fallback={
            <Show when={!err()}>
              <div class="muted flex items-center gap-2 p-4 text-sm">
                <Spinner /> {t('loading')}
              </div>
            </Show>
          }
        >
          <Show when={items().length > 0} fallback={<Empty>{t('pj_d_empty')}</Empty>}>
            <table class="tbl">
              <thead>
                <tr>
                  <th>{t('pj_time')}</th>
                  <th>{t('pj_chain')}</th>
                  <th>{t('pj_asset')}</th>
                  <th class="text-right">{t('pj_amount')}</th>
                  <th>{t('pj_from_to')}</th>
                  <th>{t('pj_tx')}</th>
                  <th class="text-right">{t('pj_block')}</th>
                </tr>
              </thead>
              <tbody>
                <For each={items()}>
                  {(d) => {
                    const at = d.blockTsMs ? new Date(d.blockTsMs).toISOString() : d.recordedAt;
                    const m = d.chain ? CHAIN_META[d.chain] : null;
                    return (
                      <tr>
                        <td class="whitespace-nowrap tabular-nums" title={`${fmtTime(at)}${d.recordedAt ? ` · recorded ${fmtTime(d.recordedAt)}` : ''}`}>
                          {fmtTime(at)}
                          <div class="muted text-[11px]">{fmtAgo(at)}</div>
                        </td>
                        <td>
                          <Show when={d.chain} fallback={<span class="muted">{t('na')}</span>}>
                            <ChainBadge chain={d.chain!} />
                          </Show>
                        </td>
                        <td class="whitespace-nowrap" title={d.contract || undefined}>
                          <span class="font-medium">{d.asset || t('na')}</span>
                          <Show when={d.contract}>
                            <div class="muted mono text-[11px]">{shortHash(d.contract)}</div>
                          </Show>
                        </td>
                        <td class="mono text-right whitespace-nowrap tabular-nums" title={`${d.amountRaw}${d.decimals !== null ? ` / 10^${d.decimals}` : ''}`}>
                          {formatUnits(d.amountRaw, d.decimals, sep())}
                        </td>
                        <td class="text-xs whitespace-nowrap">
                          <Show when={m && d.from} fallback={<span class="mono muted">{d.from ? shortHash(d.from) : t('na')}</span>}>
                            <ExplorerLink href={m!.addr(d.from)} title={d.from}>
                              {shortHash(d.from)}
                            </ExplorerLink>
                          </Show>
                          <span class="muted"> → </span>
                          <Show when={m && d.to} fallback={<span class="mono">{shortHash(d.to)}</span>}>
                            <ExplorerLink href={m!.addr(d.to)} title={d.to}>
                              {shortHash(d.to)}
                            </ExplorerLink>
                          </Show>
                        </td>
                        <td class="text-xs whitespace-nowrap">
                          <Show when={m && d.txid} fallback={<span class="mono">{shortHash(d.txid, 8, 6)}</span>}>
                            <ExplorerLink href={m!.tx(d.txid)} title={d.txid}>
                              {shortHash(d.txid, 8, 6)}
                            </ExplorerLink>
                          </Show>
                          <Show when={d.logIndex && d.logIndex !== '0'}>
                            <span class="muted mono"> #{d.logIndex}</span>
                          </Show>
                        </td>
                        <td class="mono text-right text-xs tabular-nums">{d.block || t('na')}</td>
                      </tr>
                    );
                  }}
                </For>
              </tbody>
            </table>
          </Show>
        </Show>
      </div>
      <Show when={next() !== null && items().length > 0}>
        <div class="flex justify-center">
          <button class="btn" disabled={loading()} onClick={() => void load(true)}>
            <Show when={loading()}>
              <Spinner />
            </Show>
            {t('pj_load_more')}
          </button>
        </div>
      </Show>
    </div>
  );
}
