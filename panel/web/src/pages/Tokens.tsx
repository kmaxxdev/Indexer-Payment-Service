import { createSignal, For, Show } from 'solid-js';
import { api, type Token } from '../api';
import { fmtTime } from '../format';
import { t } from '../i18n';
import { createPoll } from '../poll';
import { confirmAction, CopyButton, Empty, ErrorNote, Field, PageHeader, SidePanel, Spinner, toast, toastErr } from '../ui';

export default function TokensPage() {
  const poll = createPoll(() => api.tokens());
  const [creating, setCreating] = createSignal(false);

  const del = async (x: Token) => {
    const ok = await confirmAction({ title: t('tk_delete_title', { name: x.name }), body: t('tk_delete_body'), confirmLabel: t('delete') });
    if (!ok) return;
    try {
      await api.deleteToken(x.id);
      toast(t('done'));
      await poll.refresh();
    } catch (e) {
      toastErr(e);
    }
  };

  return (
    <div>
      <PageHeader title={t('tk_title')} sub={t('tk_intro')}>
        <button class="btn btn-primary" onClick={() => setCreating(true)}>
          + {t('tk_new')}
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
            <Show when={list().length > 0} fallback={<Empty>{t('tk_empty')}</Empty>}>
              <table class="tbl">
                <thead>
                  <tr>
                    <th>{t('tk_name')}</th>
                    <th>{t('tk_source')}</th>
                    <th>{t('tk_created')}</th>
                    <th>{t('tk_last4')}</th>
                    <th>{t('tk_used_by')}</th>
                    <th />
                  </tr>
                </thead>
                <tbody>
                  <For each={list()}>
                    {(x) => (
                      <tr>
                        <td class="mono">{x.name}</td>
                        <td>
                          <span class={`badge ${x.source === 'env' ? 'badge-grey' : 'badge-blue'}`}>{x.source}</span>
                        </td>
                        <td class="whitespace-nowrap tabular-nums">{fmtTime(x.createdAt)}</td>
                        <td class="mono">{x.last4 ? `…${x.last4}` : t('na')}</td>
                        <td class="mono text-[12.5px]">{x.usedBy.length ? x.usedBy.join(', ') : <span class="muted">{t('na')}</span>}</td>
                        <td class="text-right">
                          <Show when={x.source === 'panel'}>
                            <button class="btn btn-ghost btn-sm" onClick={() => void del(x)}>
                              {t('delete')}
                            </button>
                          </Show>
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
        <CreateToken
          onClose={() => setCreating(false)}
          onCreated={() => void poll.refresh()}
        />
      </Show>
    </div>
  );
}

function CreateToken(props: { onClose: () => void; onCreated: () => void }) {
  const [name, setName] = createSignal('');
  const [how, setHow] = createSignal<'generate' | 'paste'>('generate');
  const [value, setValue] = createSignal('');
  const [shown, setShown] = createSignal<string | null>(null);
  const [err, setErr] = createSignal<string | null>(null);
  const [busy, setBusy] = createSignal(false);

  const create = async () => {
    setErr(null);
    const n = name().trim();
    if (!n) return setErr(t('tk_need_name'));
    if (how() === 'paste' && value().trim().length < 16) return setErr(t('tk_need_value'));
    setBusy(true);
    try {
      const r = await api.createToken(n, how() === 'paste' ? value().trim() : undefined);
      setValue('');
      setShown(r.value);
      props.onCreated();
    } catch (e) {
      setErr(e instanceof Error ? e.message : String(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <SidePanel
      open
      title={t('tk_new')}
      onClose={props.onClose}
      footer={
        <Show
          when={shown() === null}
          fallback={
            <button class="btn btn-primary" onClick={props.onClose}>
              {t('done')}
            </button>
          }
        >
          <button class="btn" onClick={props.onClose}>
            {t('cancel')}
          </button>
          <button class="btn btn-primary" disabled={busy()} onClick={() => void create()}>
            <Show when={busy()}>
              <Spinner />
            </Show>
            {t('create')}
          </button>
        </Show>
      }
    >
      <Show
        when={shown() === null}
        fallback={
          <div class="space-y-2">
            <div class="rounded-md border border-amber-300 bg-amber-50 px-3 py-2 text-sm text-amber-900 dark:border-amber-800 dark:bg-amber-950/40 dark:text-amber-200">{t('tk_once')}</div>
            <div class="flex items-start gap-2">
              <code class="mono flex-1 rounded bg-zinc-100 px-2 py-1.5 text-[13px] break-all select-all dark:bg-zinc-950">{shown()}</code>
              <CopyButton text={shown() ?? ''} />
            </div>
          </div>
        }
      >
        <Field label={t('tk_name')}>
          <input class="input mono" autocapitalize="none" spellcheck={false} value={name()} onInput={(e) => setName(e.currentTarget.value)} />
        </Field>
        <div class="flex gap-3 text-[13px]">
          <For each={['generate', 'paste'] as const}>
            {(h) => (
              <label class="flex items-center gap-1.5">
                <input type="radio" name="how" class="accent-accent" checked={how() === h} onChange={() => setHow(h)} />
                {h === 'generate' ? t('tk_generate') : t('tk_paste')}
              </label>
            )}
          </For>
        </div>
        <Show when={how() === 'paste'}>
          <Field label={t('tk_value')}>
            <input class="input mono" type="password" autocomplete="off" spellcheck={false} value={value()} onInput={(e) => setValue(e.currentTarget.value)} />
          </Field>
        </Show>
        <Show when={err()}>
          <ErrorNote>{err()}</ErrorNote>
        </Show>
      </Show>
    </SidePanel>
  );
}
