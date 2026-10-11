import { A, useNavigate } from '@solidjs/router';
import { createSignal, For, Show } from 'solid-js';
import { api, ApiError, type ProjectCreated, type ProjectSummary } from '../api';
import { refreshApply } from '../apply';
import { CHAIN_META, type ChainId, SLUG_RE } from '../chains';
import { fmtAgo, fmtInt, fmtTime } from '../format';
import { t } from '../i18n';
import { createPoll } from '../poll';
import { Empty, ErrorNote, Field, Modal, OnceNote, PageHeader, SecretValue, SidePanel, Spinner, ToneBadge } from '../ui';

export function ChainBadge(props: { chain: ChainId; off?: boolean }) {
  return (
    <span class={`badge ${props.off ? 'badge-grey line-through opacity-60' : CHAIN_META[props.chain].badge}`} title={props.chain}>
      {CHAIN_META[props.chain].label}
    </span>
  );
}

export default function ProjectsPage() {
  const navigate = useNavigate();
  const poll = createPoll(() => api.projects(), () => 30_000);
  const [creating, setCreating] = createSignal(false);
  const [created, setCreated] = createSignal<ProjectCreated | null>(null);
  const open = (p: ProjectSummary) => navigate(`/projects/${encodeURIComponent(p.slug)}`);

  return (
    <div>
      <PageHeader title={t('pj_title')} sub={t('pj_intro')}>
        <button class="btn btn-primary" onClick={() => setCreating(true)}>
          + {t('pj_new')}
        </button>
      </PageHeader>
      <Show when={poll.error()}>
        <div class="mb-3">
          <ErrorNote>{t('load_failed', { msg: poll.error() ?? '' })}</ErrorNote>
        </div>
      </Show>
      <div class="card overflow-x-auto">
        <Show
          when={poll.data()}
          fallback={
            <div class="muted flex items-center gap-2 p-4 text-sm">
              <Spinner /> {t('loading')}
            </div>
          }
        >
          {(list) => (
            <Show when={list().length > 0} fallback={<Empty>{t('pj_empty')}</Empty>}>
              <table class="tbl">
                <thead>
                  <tr>
                    <th>{t('pj_name')}</th>
                    <th>{t('pj_chains')}</th>
                    <th class="text-right">{t('pj_deposits24h')}</th>
                    <th>{t('pj_token')}</th>
                    <th>{t('pj_state')}</th>
                    <th>{t('pj_created')}</th>
                  </tr>
                </thead>
                <tbody>
                  <For each={list()}>
                    {(p) => (
                      <tr
                        class="cursor-pointer hover:bg-zinc-50 dark:hover:bg-zinc-800/40"
                        classList={{ 'opacity-60': !p.enabled }}
                        tabindex="0"
                        onClick={() => open(p)}
                        onKeyDown={(e) => e.key === 'Enter' && open(p)}
                      >
                        <td class="min-w-36">
                          <A href={`/projects/${encodeURIComponent(p.slug)}`} class="font-medium hover:underline" onClick={(e) => e.stopPropagation()}>
                            {p.name}
                          </A>
                          <div class="muted mono text-xs">{p.slug}</div>
                        </td>
                        <td>
                          <Show when={p.chains.length > 0} fallback={<span class="muted text-xs">{t('pj_no_chains')}</span>}>
                            <div class="flex max-w-80 flex-wrap gap-1">
                              <For each={p.chains}>{(c) => <ChainBadge chain={c.chain} off={!c.enabled} />}</For>
                            </div>
                          </Show>
                        </td>
                        <td class="text-right tabular-nums">{fmtInt(p.deposits24h)}</td>
                        <td class="mono whitespace-nowrap">{p.tokenLast4 ? `••••${p.tokenLast4}` : t('na')}</td>
                        <td>
                          <ToneBadge tone={p.enabled ? 'green' : 'grey'}>{p.enabled ? t('enabled') : t('disabled')}</ToneBadge>
                        </td>
                        <td class="whitespace-nowrap" title={fmtTime(p.createdAt)}>
                          {fmtAgo(p.createdAt)}
                        </td>
                      </tr>
                    )}
                  </For>
                </tbody>
              </table>
            </Show>
          )}
        </Show>
      </div>
      <Show when={creating()}>
        <CreateProject
          taken={(s) => !!poll.data()?.some((p) => p.slug === s)}
          onClose={() => setCreating(false)}
          onCreated={(r) => {
            setCreating(false);
            setCreated(r);
            void poll.refresh();
            void refreshApply();
          }}
        />
      </Show>
      <Show when={created()}>{(c) => <CredentialsModal created={c()} onClose={() => setCreated(null)} />}</Show>
    </div>
  );
}

function CreateProject(props: { taken: (slug: string) => boolean; onClose: () => void; onCreated: (r: ProjectCreated) => void }) {
  const [slug, setSlug] = createSignal('');
  const [name, setName] = createSignal('');
  const [err, setErr] = createSignal<string | null>(null);
  const [busy, setBusy] = createSignal(false);
  const slugErr = () => {
    const s = slug();
    if (!s) return null;
    if (!SLUG_RE.test(s)) return t('pj_slug_bad');
    if (props.taken(s)) return t('pj_slug_taken');
    return null;
  };
  const valid = () => slug() !== '' && slugErr() === null;

  const create = async () => {
    setErr(null);
    if (!valid()) return setErr(slugErr() ?? t('pj_slug_bad'));
    setBusy(true);
    try {
      const r = await api.createProject(slug(), name().trim() || slug());
      props.onCreated(r);
    } catch (e) {
      setErr(e instanceof ApiError && e.status === 409 ? t('pj_slug_taken') : e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <SidePanel
      open
      title={t('pj_new')}
      onClose={props.onClose}
      footer={
        <>
          <button class="btn" onClick={props.onClose}>
            {t('cancel')}
          </button>
          <button class="btn btn-primary" disabled={busy() || !valid()} onClick={() => void create()}>
            <Show when={busy()}>
              <Spinner />
            </Show>
            {t('create')}
          </button>
        </>
      }
    >
      <form
        class="space-y-3"
        onSubmit={(e) => {
          e.preventDefault();
          void create();
        }}
      >
        <Field label={t('pj_slug')} hint={slugErr() ? undefined : t('pj_slug_hint')}>
          <input
            class="input mono"
            classList={{ '!border-red-500 !ring-red-500': slugErr() !== null }}
            autocapitalize="none"
            autocomplete="off"
            spellcheck={false}
            maxLength={32}
            placeholder="myshop"
            value={slug()}
            aria-invalid={slugErr() !== null}
            onInput={(e) => setSlug(e.currentTarget.value.trim())}
          />
        </Field>
        <Show when={slugErr()}>
          <p class="text-xs text-red-600 dark:text-red-400">{slugErr()}</p>
        </Show>
        <Field label={t('pj_name')}>
          <input class="input" placeholder={t('pj_name_ph')} value={name()} onInput={(e) => setName(e.currentTarget.value)} />
        </Field>
        <button type="submit" class="hidden" />
      </form>
      <Show when={err()}>
        <ErrorNote>{err()}</ErrorNote>
      </Show>
    </SidePanel>
  );
}

function CredentialsModal(props: { created: ProjectCreated; onClose: () => void }) {
  const navigate = useNavigate();
  const p = () => props.created.project;
  return (
    <Modal
      open
      persistent
      wide
      title={t('pj_created_title', { name: p().name })}
      onClose={props.onClose}
      footer={
        <>
          <button class="btn" onClick={props.onClose}>
            {t('close')}
          </button>
          <button
            class="btn btn-primary"
            onClick={() => {
              const href = `/projects/${encodeURIComponent(p().slug)}?tab=chains`;
              navigate(href);
              props.onClose();
            }}
          >
            {t('pj_open')} →
          </button>
        </>
      }
    >
      <OnceNote>{t('pj_once_warn')}</OnceNote>
      <SecretValue label={t('pj_cred_token')} value={props.created.credentials.token} />
      <SecretValue label={t('pj_cred_df', { user: p().dragonflyUser })} value={props.created.credentials.dragonflyPassword} />
    </Modal>
  );
}
