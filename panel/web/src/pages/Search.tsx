// Search (support cases: "my deposit did not arrive"). GET /api/search?q= → deposits / addresses / projects.
// With ?chain=&txid= in the URL the deposit trace (Trace.tsx) is shown instead of the result list.
import { A, useNavigate, useSearchParams } from '@solidjs/router';
import { createEffect, createResource, createSignal, For, Match, Show, Switch } from 'solid-js';
import { search, type SearchHit, type SearchResult } from '../api/search';
import { CHAIN_META, formatUnits, isChain } from '../chains';
import { fmtAgo } from '../format';
import { t } from '../i18n';
import { Cell, ErrorState, Hash, PageTitle, Panel, PrimaryButton, SectionTitle, Spinner, TableBox, Th } from '../ui';
import { errMsg } from '../ui';
import TracePage from './Trace';

type Params = { q?: string; chain?: string; txid?: string };

export default function SearchPage() {
  const [params, setParams] = useSearchParams<Params>();
  const chain = () => (isChain(params.chain) ? params.chain : null);
  const txid = () => (typeof params.txid === 'string' && params.txid ? params.txid : null);
  const q = () => (typeof params.q === 'string' ? params.q.trim() : '');

  return (
    <Show
      when={chain() && txid()}
      fallback={<Results q={q()} onSearch={(v) => setParams({ q: v || undefined, chain: undefined, txid: undefined })} />}
    >
      <div class="flex flex-col gap-4">
        <div>
          <A class="link text-[14.5px]" href={q() ? `/search?q=${encodeURIComponent(q())}` : '/search'}>
            {t('se_back')}
          </A>
        </div>
        <TracePage chain={chain()!} txid={txid()!} />
      </div>
    </Show>
  );
}

function Results(props: { q: string; onSearch: (q: string) => void }) {
  const [text, setText] = createSignal(props.q);
  createEffect(() => setText(props.q));
  const [res, { refetch }] = createResource(
    () => (props.q.length >= 2 ? props.q : null),
    (q) => search(q),
  );
  const submit = (e: Event) => {
    e.preventDefault();
    props.onSearch(text().trim());
  };

  return (
    <div class="flex flex-col gap-5">
      <div>
        <PageTitle>{t('se_title')}</PageTitle>
        <p class="t2 mt-1 text-[15px]">{t('se_lead')}</p>
      </div>
      <form class="flex flex-wrap gap-2" onSubmit={submit} role="search">
        <input
          class="input min-w-0 flex-[1_1_320px] font-mono text-[14.5px]"
          value={text()}
          onInput={(e) => setText(e.currentTarget.value)}
          placeholder={t('search_ph')}
          aria-label={t('search_ph')}
          autofocus
          spellcheck={false}
          autocomplete="off"
        />
        <PrimaryButton type="submit">{t('se_go')}</PrimaryButton>
      </form>

      <Switch>
        <Match when={props.q.length < 2}>
          <WhatToSearch />
        </Match>
        <Match when={res.loading && !res.latest}>
          <div class="t3 flex items-center gap-2 text-[15px]">
            <Spinner /> {t('se_searching')}
          </div>
        </Match>
        <Match when={res.error}>
          <ErrorState onRetry={refetch}>{errMsg(res.error)}</ErrorState>
        </Match>
        <Match when={res.latest}>{(r) => <ResultList r={r()} />}</Match>
      </Switch>
    </div>
  );
}

function WhatToSearch(props: { title?: string; sub?: string }) {
  return (
    <Panel>
      <div class="text-[18px] font-semibold text-t1">{props.title ?? t('se_what_title')}</div>
      <Show when={props.sub}>
        <p class="t2 mt-1 text-[15px]">{props.sub}</p>
      </Show>
      <Show when={props.title}>
        <div class="mt-4 text-[15px] font-medium text-t1">{t('se_what_title')}</div>
      </Show>
      <ul class="t2 mt-2 flex list-disc flex-col gap-1.5 pl-5 text-[15px]">
        <li>{t('se_what_tx')}</li>
        <li>{t('se_what_addr')}</li>
        <li>{t('se_what_proj')}</li>
      </ul>
      <p class="t3 mt-3 text-[13.5px]">{t('se_what_min')}</p>
    </Panel>
  );
}

function ResultList(props: { r: SearchResult }) {
  const of = (k: SearchHit['kind']) => props.r.hits.filter((h) => h.kind === k);
  const n = () => props.r.hits.length;
  return (
    <Show when={n() > 0} fallback={<WhatToSearch title={t('se_none_title', { q: `“${props.r.q}”` })} sub={t('se_none_sub')} />}>
      <p class="t3 text-[14px]">{n() === 1 ? t('se_one_result', { q: `“${props.r.q}”` }) : t('se_n_results', { n: n(), q: `“${props.r.q}”` })}</p>
      <DepositGroup hits={of('deposit')} q={props.r.q} />
      <SimpleGroup title={t('se_g_wallets')} hits={of('wallet')} mono />
      <SimpleGroup title={t('se_g_projects')} hits={of('project')} />
    </Show>
  );
}

function chainLabel(c: string | null) {
  return c && isChain(c) ? CHAIN_META[c].label : (c ?? '');
}

function DepositGroup(props: { hits: SearchHit[]; q: string }) {
  const navigate = useNavigate();
  return (
    <Show when={props.hits.length > 0}>
      <section>
        <SectionTitle title={t('se_g_deposits')} hint={String(props.hits.length)} />
        <TableBox>
          <table class="tbl">
            <thead>
              <tr>
                <Th>{t('se_col_deposit')}</Th>
                <Th>{t('se_col_to')}</Th>
                <Th>{t('se_col_project')}</Th>
                <Th right>{t('se_col_when')}</Th>
                <Th />
              </tr>
            </thead>
            <tbody>
              <For each={props.hits}>
                {(h) => {
                  const d = h.deposit;
                  const href = () => `${h.href}&q=${encodeURIComponent(props.q)}`;
                  return (
                    <tr class="cursor-pointer hover:bg-white/[.02]" onClick={() => navigate(href())}>
                      <Cell sub={<Hash value={d?.txid ?? h.title} copy={false} />}>
                        <Show when={d} fallback={<span class="t1">{h.title}</span>}>
                          <span class="num text-[15px] font-medium text-t1">{formatUnits(d!.amountRaw, d!.decimals)}</span>
                          <span class="t3"> {d!.asset}</span>
                          <span class="t3"> · {chainLabel(h.chain)}</span>
                        </Show>
                      </Cell>
                      <Cell>
                        <Show when={d?.to} fallback={<span class="t2">{h.detail}</span>}>
                          <Hash value={d!.to} copy={false} />
                        </Show>
                      </Cell>
                      <Cell>{h.project ?? ''}</Cell>
                      <Cell right sub={d?.block ? `#${d.block}` : undefined}>
                        <span class="t2">{d?.recordedAt ? fmtAgo(d.recordedAt) : t('na')}</span>
                      </Cell>
                      <td class="r">
                        <A class="link text-[14.5px]" href={href()} onClick={(e) => e.stopPropagation()}>
                          {t('se_open_trace')}
                        </A>
                      </td>
                    </tr>
                  );
                }}
              </For>
            </tbody>
          </table>
        </TableBox>
      </section>
    </Show>
  );
}

function SimpleGroup(props: { title: string; hits: SearchHit[]; mono?: boolean }) {
  return (
    <Show when={props.hits.length > 0}>
      <section>
        <SectionTitle title={props.title} hint={String(props.hits.length)} />
        <TableBox>
          <table class="tbl">
            <tbody>
              <For each={props.hits}>
                {(h) => (
                  <tr>
                    <Cell sub={h.detail}>
                      <Show when={props.mono} fallback={<span class="text-[15px] font-medium text-t1">{h.title}</span>}>
                        <Hash value={h.title} />
                      </Show>
                    </Cell>
                    <td class="r">
                      <Show when={h.href}>
                        <A class="link text-[14.5px]" href={h.href}>
                          {t('se_open')}
                        </A>
                      </Show>
                    </td>
                  </tr>
                )}
              </For>
            </tbody>
          </table>
        </TableBox>
      </section>
    </Show>
  );
}
