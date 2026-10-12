import { A, useNavigate } from '@solidjs/router';
import { createMemo, createSignal, For, type JSX, onMount, Show } from 'solid-js';
import { api, type ChainTest, type ComponentSummary, type ConnectInfo, type ProjectCreated } from '../api';
import { refreshApply } from '../apply';
import { CHAIN_META, CHAINS, type ChainId, SLUG_RE } from '../chains';
import { t } from '../i18n';
import { Button, CopyLink, errMsg, OnceNote, PageTitle, Panel, PrimaryButton, Spinner, StatusPill, toast } from '../ui';
import { copyText } from '../ui';

// New project wizard (R-NewProject): Name → Database → Chains → Review and apply → Connect payments.
// The project is created on leaving step 1 (the chain test needs a stored project); its token and Dragonfly
// password stay in memory and are shown once on step 5. Chains stay off until Apply.

type Step = 1 | 2 | 3 | 4 | 5;
type TestRes = { ok: true; r: ChainTest } | { ok: false; error: string };

const STEPS: { title: () => string; note: () => string }[] = [
  { title: () => t('pr_s1'), note: () => t('pr_s1_note') },
  { title: () => t('pr_s2'), note: () => t('pr_s2_note') },
  { title: () => t('pr_s3'), note: () => t('pr_s3_note') },
  { title: () => t('pr_s4'), note: () => t('pr_s4_note') },
  { title: () => t('pr_s5'), note: () => t('pr_s5_note') },
];

export default function NewProjectPage() {
  const navigate = useNavigate();
  const [step, setStep] = createSignal<Step>(1);
  const [slug, setSlug] = createSignal('');
  const [name, setName] = createSignal('');
  const [created, setCreated] = createSignal<ProjectCreated | null>(null);
  const [dbUrl, setDbUrl] = createSignal('');
  const [tests, setTests] = createSignal<Partial<Record<ChainId, TestRes>>>({});
  const [dbErr, setDbErr] = createSignal<string | null>(null);
  const [selected, setSelected] = createSignal<ChainId[]>([]);
  const [comps, setComps] = createSignal<ComponentSummary[] | null>(null);
  const [connect, setConnect] = createSignal<ConnectInfo | null>(null);
  const [busy, setBusy] = createSignal(false);
  const [err, setErr] = createSignal<string | null>(null);

  onMount(async () => {
    try {
      setComps((await api.overview()).components);
    } catch {
      setComps([]);
    }
  });

  /** chains whose indexer exists on this hub (all nine when the overview is unavailable) */
  const chains = createMemo<ChainId[]>(() => {
    const cs = comps();
    if (!cs || !cs.length) return [...CHAINS];
    const ids = new Set(cs.map((c) => c.id));
    const have = CHAINS.filter((c) => ids.has(CHAIN_META[c].component));
    return have.length ? have : [...CHAINS];
  });
  const compOff = (c: ChainId) => {
    const x = comps()?.find((k) => k.id === CHAIN_META[c].component);
    return !!x && !x.enabled;
  };
  const slugOk = () => SLUG_RE.test(slug());
  const okTests = () => chains().filter((c) => tests()[c]?.ok);

  const run = async (fn: () => Promise<void>) => {
    setBusy(true);
    setErr(null);
    try {
      await fn();
    } catch (e) {
      setErr(errMsg(e));
    } finally {
      setBusy(false);
    }
  };

  // step 1 → 2: create the draft project once
  const next1 = () =>
    run(async () => {
      if (!created()) setCreated(await api.createProject(slug(), name().trim() || slug()));
      void refreshApply();
      setStep(2);
    });

  // step 2: store the URL on every chain (off) and test each
  const testDb = () =>
    run(async () => {
      setDbErr(null);
      setTests({});
      const url = dbUrl().trim();
      for (const c of chains()) await api.updateChain(slug(), c, { databaseUrl: url, enabled: false });
      const res = await Promise.all(
        chains().map(async (c): Promise<[ChainId, TestRes]> => {
          try {
            const r = await api.testChain(slug(), c);
            return [c, r.ok ? { ok: true, r } : { ok: false, error: r.error ?? '?' }];
          } catch (e) {
            return [c, { ok: false, error: errMsg(e) }];
          }
        }),
      );
      const map = Object.fromEntries(res) as Partial<Record<ChainId, TestRes>>;
      setTests(map);
      const good = res.filter(([, r]) => r.ok);
      const bad = res.map(([, r]) => r).find((r): r is { ok: false; error: string } => !r.ok);
      if (!good.length && bad) setDbErr(bad.error);
      // preselect chains that already have addresses
      setSelected(good.filter(([, r]) => r.ok && ((r.r.watched ?? 0) > 0 || (r.r.wallets ?? 0) > 0)).map(([c]) => c));
    });

  const toggle = (c: ChainId, on: boolean) => setSelected((s) => (on ? [...new Set([...s, c])] : s.filter((x) => x !== c)));
  const sel = () => chains().filter((c) => selected().includes(c));
  const toStart = () => sel().filter(compOff).map((c) => CHAIN_META[c].component);
  const toRestart = () => sel().filter((c) => !compOff(c)).map((c) => CHAIN_META[c].component);
  const label = (cs: ChainId[]) => cs.map((c) => CHAIN_META[c].label).join(', ');

  // step 4: apply
  const apply = () =>
    run(async () => {
      try {
        for (const c of sel()) await api.updateChain(slug(), c, { enabled: true });
      } catch (e) {
        throw new Error(t('pr_apply_failed', { msg: errMsg(e) }));
      }
      // The chains are on from here: whatever happens with the restarts, step 5 must still show the
      // credentials, which exist only in this page.
      let failure: string | null = null;
      try {
        for (const id of toStart()) {
          await api.setEnabled(id, true);
          await api.action(id, 'start').catch(() => undefined);
        }
        const pend = await api.applyPending().catch(() => [] as string[]);
        const mine = sel().map((c) => CHAIN_META[c].component);
        const list = pend.filter((id) => mine.includes(id));
        if (list.length) await api.apply(list);
      } catch (e) {
        failure = t('pr_apply_failed', { msg: errMsg(e) });
      }
      setConnect(await api.connect(slug()).catch(() => null));
      void refreshApply();
      setStep(5);
      if (failure) throw new Error(failure);
    });

  return (
    <div class="flex flex-col gap-5">
      <div class="flex flex-wrap items-center gap-3">
        <PageTitle>{t('pr_new_title')}</PageTitle>
        <A class="link ml-auto text-[15px]" href={created() && step() === 5 ? `/projects/${encodeURIComponent(slug())}` : '/projects'}>
          {step() === 5 ? t('pr_open_project') : t('pr_cancel')}
        </A>
      </div>
      <div class="grid grid-cols-1 gap-5 lg:grid-cols-[240px_minmax(0,1fr)]">
        <nav aria-label={t('pr_new_title')}>
          <ol class="flex flex-wrap gap-x-5 lg:flex-col lg:gap-0">
            <For each={STEPS}>
              {(s, i) => {
                const n = () => i() + 1;
                const state = () => (n() < step() ? 'done' : n() === step() ? 'cur' : 'todo');
                return (
                  <li class="flex items-start gap-3.5 py-2.5" aria-current={state() === 'cur' ? 'step' : undefined}>
                    <span
                      class="inline-flex size-7 flex-none items-center justify-center rounded-full text-[14px]"
                      classList={{
                        'bg-[#1D1F24] t2': state() === 'done',
                        'bg-accent font-semibold text-white': state() === 'cur',
                        'border border-line-strong t3': state() === 'todo',
                      }}
                    >
                      {state() === 'done' ? '✓' : n()}
                    </span>
                    <span class="hidden min-w-0 sm:block">
                      <span class="block text-[15.5px]" classList={{ 't1 font-semibold': state() === 'cur', t2: state() === 'done', t3: state() === 'todo' }}>
                        {s.title()}
                      </span>
                      <span class="t3 block text-[13px]">{n() === 1 && created() ? slug() : s.note()}</span>
                    </span>
                  </li>
                );
              }}
            </For>
          </ol>
        </nav>

        <div class="flex min-w-0 flex-col gap-4">
          <div class="t3 text-[14px]">
            {t('pr_step_of', { n: step() })}
            <Show when={created()}> · {slug()}</Show>
          </div>

          {/* 1. Name */}
          <Show when={step() === 1}>
            <Q title={t('pr_name_q')} help={t('pr_name_help')} />
            <Panel>
              <form
                class="flex flex-col gap-4"
                onSubmit={(e) => {
                  e.preventDefault();
                  if (slugOk() && !busy()) void next1();
                }}
              >
                <label class="block">
                  <span class="t2 mb-1.5 block text-[14.5px]">{t('pr_slug')}</span>
                  <input
                    class="input mono max-w-sm"
                    autocapitalize="none"
                    autocomplete="off"
                    spellcheck={false}
                    disabled={!!created()}
                    value={slug()}
                    placeholder="polaris"
                    onInput={(e) => setSlug(e.currentTarget.value.trim().toLowerCase())}
                  />
                  <span class={`mt-1 block text-[13px] ${slug() && !slugOk() ? 'text-warn' : 't3'}`}>{slug() && !slugOk() ? t('pr_slug_bad') : t('pr_slug_hint')}</span>
                </label>
                <label class="block">
                  <span class="t2 mb-1.5 block text-[14.5px]">{t('pr_name')}</span>
                  <input class="input max-w-sm" value={name()} placeholder={slug() || 'Polaris'} onInput={(e) => setName(e.currentTarget.value)} />
                </label>
                <Footer note={t('pr_name_note')}>
                  <PrimaryButton type="submit" disabled={!slugOk() || busy()}>
                    <Show when={busy()}>
                      <Spinner />
                    </Show>
                    {t('pr_continue')}
                  </PrimaryButton>
                </Footer>
              </form>
            </Panel>
          </Show>

          {/* 2. Database */}
          <Show when={step() === 2}>
            <Q title={t('pr_db_q', { slug: slug() })} help={t('pr_db_help')} />
            <Panel>
              <form
                class="flex flex-col gap-4"
                onSubmit={(e) => {
                  e.preventDefault();
                  if (dbUrl().trim() && !busy()) void testDb();
                }}
              >
                <label class="block">
                  <span class="t2 mb-1.5 block text-[14.5px]">{t('pr_db_url')}</span>
                  <div class="flex flex-wrap gap-2">
                    <input
                      class="input mono min-w-0 flex-1"
                      type="password"
                      autocomplete="off"
                      spellcheck={false}
                      value={dbUrl()}
                      placeholder="postgres://reader:…@db:5432/polaris"
                      onInput={(e) => {
                        setDbUrl(e.currentTarget.value);
                        setTests({});
                      }}
                    />
                    <Button type="submit" disabled={!dbUrl().trim() || busy()}>
                      <Show when={busy()}>
                        <Spinner />
                      </Show>
                      {t('pr_db_test')}
                    </Button>
                  </div>
                </label>
                <Show when={okTests().length > 0}>
                  <div>
                    <StatusPill level="ok">{t('pr_db_ok', { n: okTests().length, m: chains().length })}</StatusPill>
                  </div>
                </Show>
                <Show when={dbErr()}>
                  <div>
                    <StatusPill level="risk">{t('pr_db_fail', { msg: dbErr() ?? '' })}</StatusPill>
                  </div>
                </Show>
                <Footer note={okTests().length ? undefined : t('pr_db_need_test')} onBack={() => setStep(1)}>
                  <PrimaryButton disabled={!okTests().length || busy()} onClick={() => setStep(3)}>
                    {t('pr_continue')}
                  </PrimaryButton>
                </Footer>
              </form>
            </Panel>
          </Show>

          {/* 3. Chains */}
          <Show when={step() === 3}>
            <Q title={t('pr_chains_q', { slug: slug() })} help={t('pr_chains_help')} />
            <Panel flush>
              <div class="t3 flex flex-wrap items-center gap-3 px-5 py-3.5 text-[14px]">
                <span>{t('pr_selected', { n: sel().length })}</span>
                <span class="ml-auto">{t('pr_edit_queries')}</span>
              </div>
              <For each={chains()}>
                {(c) => {
                  const r = () => tests()[c];
                  return (
                    <label class="flex cursor-pointer flex-wrap items-center gap-4 border-t border-line-soft px-5 py-4">
                      <input type="checkbox" class="size-[22px] flex-none accent-[#8B7BFF]" checked={selected().includes(c)} disabled={!r()?.ok} onChange={(e) => toggle(c, e.currentTarget.checked)} />
                      <span class="w-40 min-w-0">
                        <span class="t1 block text-[15.5px] font-semibold">{CHAIN_META[c].label}</span>
                        <span class="t3 block text-[13px]">{CHAIN_META[c].component}</span>
                      </span>
                      <span class="min-w-0 flex-1 text-[14.5px]">
                        <TestLine r={r()} />
                        <Show when={compOff(c) && selected().includes(c)}>
                          <span class="mt-1 block text-warn">▲ {t('pr_chain_off', { c: CHAIN_META[c].component })}</span>
                        </Show>
                      </span>
                    </label>
                  );
                }}
              </For>
              <div class="border-t border-line-soft px-5 py-4">
                <Footer note={sel().length ? t('pr_nothing_runs') : t('pr_no_chain')} onBack={() => setStep(2)}>
                  <PrimaryButton disabled={!sel().length} onClick={() => setStep(4)}>
                    {t('pr_continue_review')}
                  </PrimaryButton>
                </Footer>
              </div>
            </Panel>
          </Show>

          {/* 4. Review and apply */}
          <Show when={step() === 4}>
            <Q title={t('pr_review_q', { slug: slug() })} help={t('pr_review_help')} />
            <Panel>
              <h3 class="t1 mb-3 text-[18px] font-semibold">{t('pr_effects')}</h3>
              <ol class="flex flex-col gap-3 text-[15px]">
                <Effect n={1}>{t('pr_eff_created', { slug: slug() })}</Effect>
                <Effect n={2}>{t('pr_eff_chains', { list: label(sel()), slug: slug() })}</Effect>
                <Show when={toStart().length}>
                  <Effect n={3}>{t('pr_eff_start', { list: toStart().join(', ') })}</Effect>
                </Show>
                <Show when={toRestart().length}>
                  <Effect n={toStart().length ? 4 : 3}>{t('pr_eff_restart', { list: toRestart().join(', ') })}</Effect>
                </Show>
              </ol>
              <p class="t3 mt-4 text-[14px]">{t('pr_eff_others')}</p>
              <div class="mt-5">
                <Footer onBack={() => setStep(3)}>
                  <PrimaryButton disabled={busy()} onClick={() => void apply()}>
                    <Show when={busy()}>
                      <Spinner />
                    </Show>
                    {t('pr_apply')}
                  </PrimaryButton>
                </Footer>
              </div>
            </Panel>
          </Show>

          {/* 5. Connect payments */}
          <Show when={step() === 5}>
            <Q title={t('pr_connect_q', { slug: slug() })} />
            <Show when={created()} fallback={<OnceNote>{t('pr_once_lost')}</OnceNote>}>
              {(cr) => (
                <>
                  <OnceNote>{t('pr_once')}</OnceNote>
                  <Panel>
                    <div class="flex flex-col gap-4">
                      <Secret label={t('pr_token')} value={cr().credentials.token} />
                      <Secret label={t('pr_df_password', { user: cr().project.dragonflyUser || slug() })} value={cr().credentials.dragonflyPassword} />
                    </div>
                  </Panel>
                </>
              )}
            </Show>
            <Show when={connect()}>{(c) => <EnvExport info={c()} creds={created()?.credentials ?? null} />}</Show>
          </Show>

          <Show when={err()}>
            <div>
              <StatusPill level="risk">{err()}</StatusPill>
            </div>
          </Show>
          <Show when={step() === 5}>
            <div>
              <Button onClick={() => navigate(`/projects/${encodeURIComponent(slug())}`)}>{t('pr_open_project')}</Button>
            </div>
          </Show>
        </div>
      </div>
    </div>
  );
}

function Q(props: { title: string; help?: string }) {
  return (
    <div>
      <h2 class="t1 text-[22px] font-semibold">{props.title}</h2>
      <Show when={props.help}>
        <p class="t2 mt-1.5 max-w-3xl text-[15px] leading-relaxed">{props.help}</p>
      </Show>
    </div>
  );
}

function Footer(props: { note?: string; onBack?: () => void; children: JSX.Element }) {
  return (
    <div class="flex flex-wrap items-center gap-3">
      <Show when={props.onBack}>
        <Button onClick={() => props.onBack?.()}>{t('pr_back')}</Button>
      </Show>
      <Show when={props.note}>
        <span class="t3 text-[14px]">{props.note}</span>
      </Show>
      <div class="ml-auto">{props.children}</div>
    </div>
  );
}

function Effect(props: { n: number; children: JSX.Element }) {
  return (
    <li class="flex gap-3">
      <span class="num t3 w-5 flex-none text-right">{props.n}</span>
      <span class="t2">{props.children}</span>
    </li>
  );
}

function TestLine(props: { r: TestRes | undefined }) {
  return (
    <Show when={props.r} fallback={<span class="t3">○ {t('pr_res_untested')}</span>}>
      {(r) => {
        const x = r();
        if (!x.ok) return <span class="text-risk">✕ {t('pr_res_fail', { msg: x.error })}</span>;
        const a = x.r.watched ?? x.r.wallets ?? 0;
        const w = x.r.service ?? 0;
        return a > 0 || w > 0 ? <span class="t2">✓ {t('pr_res_counts', { a, w })}</span> : <span class="t3">○ {t('pr_res_empty')}</span>;
      }}
    </Show>
  );
}

function Secret(props: { label: string; value: string }) {
  return (
    <div>
      <div class="t2 mb-1.5 text-[14.5px]">{props.label}</div>
      <div class="flex items-start gap-3">
        <code class="mono t1 min-w-0 flex-1 rounded border border-line bg-[#0B0C0E] px-3 py-2 text-[13.5px] break-all select-all">{props.value}</code>
        <CopyLink text={props.value} />
      </div>
    </div>
  );
}

/** One .env with the private / public choice and a single "Copy .env". Fills in the shown-once secrets. */
export function EnvExport(props: { info: ConnectInfo; creds: { token: string; dragonflyPassword: string } | null }) {
  const [which, setWhich] = createSignal<'private' | 'public'>('private');
  const text = () => {
    const raw = which() === 'public' && props.info.public ? props.info.public : props.info.private;
    const c = props.creds;
    return c ? raw.replaceAll('<PROJECT_TOKEN>', c.token).replaceAll('<DRAGONFLY_PASSWORD>', c.dragonflyPassword) : raw;
  };
  return (
    <Panel>
      <div class="mb-3 flex flex-wrap items-center gap-3">
        <h3 class="t1 text-[18px] font-semibold">{t('pr_env_title')}</h3>
        <div class="flex gap-1 rounded-md border border-line p-0.5" role="tablist">
          <For each={props.info.public ? (['private', 'public'] as const) : (['private'] as const)}>
            {(w) => (
              <button
                type="button"
                role="tab"
                aria-selected={which() === w}
                class="rounded px-3 py-1 text-[14px]"
                classList={{ 'bg-[#1D1F24] t1': which() === w, t3: which() !== w }}
                onClick={() => setWhich(w)}
              >
                {w === 'private' ? t('pr_env_private') : t('pr_env_public')}
              </button>
            )}
          </For>
        </div>
        <PrimaryButton
          class="ml-auto"
          onClick={async () => {
            if (await copyText(text())) toast(t('copied'));
          }}
        >
          {t('pr_copy_env')}
        </PrimaryButton>
      </div>
      <Show when={props.creds}>
        <p class="t3 mb-2 text-[14px]">{t('pr_env_filled')}</p>
      </Show>
      <pre class="mono t2 overflow-x-auto rounded border border-line bg-[#0B0C0E] p-3 text-[13px] leading-5">{text()}</pre>
      <Show when={props.info.notes.length}>
        <ul class="t3 mt-3 list-disc space-y-1 pl-5 text-[13.5px] leading-relaxed">
          <For each={props.info.notes}>{(n) => <li>{n}</li>}</For>
        </ul>
      </Show>
    </Panel>
  );
}
