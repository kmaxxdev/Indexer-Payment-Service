import { createMemo, createSignal, For, Show } from 'solid-js';
import { api, type User } from '../api';
import { fmtTime } from '../format';
import { t } from '../i18n';
import { me } from '../Layout';
import { createPoll } from '../poll';
import { ActionButton, confirmAction, Empty, ErrorNote, Spinner, toast, toastErr } from '../ui';

export default function UsersPage() {
  const users = createPoll(() => api.users());
  const audit = createPoll(() => api.audit(200));
  const [filter, setFilter] = createSignal('');

  const revoke = async (u: User) => {
    const ok = await confirmAction({ title: t('us_revoke_title', { name: u.login }), body: t('us_revoke_body'), confirmLabel: t('us_revoke') });
    if (!ok) return;
    try {
      await api.revokeSessions(u.login);
      toast(t('us_revoked'));
      await users.refresh();
      void audit.refresh();
    } catch (e) {
      toastErr(e);
    }
  };

  const entries = createMemo(() => {
    const all = audit.data() ?? [];
    const f = filter().trim().toLowerCase();
    if (!f) return all;
    return all.filter((a) => [a.user, a.ip, a.action, a.target, a.detail].some((x) => x?.toLowerCase().includes(f)));
  });

  return (
    <div class="space-y-6">
      <section>
        <div class="mb-2 flex items-center gap-2">
          <h1 class="metal mr-auto text-[28px] leading-tight font-semibold">{t('us_title')}</h1>
        </div>
        <div class="muted mb-3 space-y-1 text-sm">
          <p>{t('us_note')}</p>
          <code class="mono block overflow-x-auto rounded bg-zinc-200 px-2 py-1 text-[12.5px] whitespace-nowrap text-zinc-800 dark:bg-zinc-900 dark:text-zinc-300">
            docker exec -it &lt;panel&gt; hub user add|reset|list|disable|enable|delete &lt;login&gt; · hub sessions revoke &lt;login&gt;
          </code>
        </div>
        <Show when={users.error()}>
          <div class="mb-3">
            <ErrorNote>{t('load_failed', { msg: users.error() ?? '' })}</ErrorNote>
          </div>
        </Show>
        <div class="card overflow-x-auto">
          <Show
            when={users.data()}
            fallback={
              <div class="muted flex items-center gap-2 p-4 text-sm">
                <Spinner /> {t('loading')}
              </div>
            }
          >
            {(list) => (
              <Show when={list().length > 0} fallback={<Empty>{t('us_empty')}</Empty>}>
                <table class="tbl">
                  <thead>
                    <tr>
                      <th>{t('us_login')}</th>
                      <th>{t('us_created')}</th>
                      <th>{t('us_last_login')}</th>
                      <th>{t('us_sessions')}</th>
                      <th>{t('us_disabled')}</th>
                      <th />
                    </tr>
                  </thead>
                  <tbody>
                    <For each={list()}>
                      {(u) => (
                        <tr classList={{ 'opacity-60': u.disabled }}>
                          <td class="mono">
                            {u.login}
                            <Show when={u.login === me()}>
                              <span class="badge badge-green ml-1.5">{t('us_you')}</span>
                            </Show>
                          </td>
                          <td class="whitespace-nowrap tabular-nums">{fmtTime(u.createdAt)}</td>
                          <td class="whitespace-nowrap tabular-nums">{u.lastLoginAt ? fmtTime(u.lastLoginAt) : <span class="muted">{t('never')}</span>}</td>
                          <td class="tabular-nums">{u.sessions ?? t('na')}</td>
                          <td>{u.disabled ? <span class="badge badge-red">{t('yes')}</span> : <span class="muted">{t('no')}</span>}</td>
                          <td class="text-right">
                            <ActionButton class="btn-sm" run={() => revoke(u)}>
                              {t('us_revoke')}
                            </ActionButton>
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
      </section>

      <section>
        <div class="mb-2 flex flex-wrap items-center gap-2">
          <h2 class="mr-auto text-[18px] font-semibold text-t1">{t('au_title')}</h2>
          <input class="input max-w-xs" placeholder={t('filter')} value={filter()} onInput={(e) => setFilter(e.currentTarget.value)} />
          <button class="btn btn-sm" disabled={audit.loading()} onClick={() => void audit.refresh()}>
            <Show when={audit.loading()}>
              <Spinner />
            </Show>
            {t('refresh')}
          </button>
        </div>
        <Show when={audit.error()}>
          <div class="mb-3">
            <ErrorNote>{t('load_failed', { msg: audit.error() ?? '' })}</ErrorNote>
          </div>
        </Show>
        <div class="card overflow-x-auto">
          <Show
            when={audit.data()}
            fallback={
              <div class="muted flex items-center gap-2 p-4 text-sm">
                <Spinner /> {t('loading')}
              </div>
            }
          >
            <Show when={entries().length > 0} fallback={<Empty>{t('au_empty')}</Empty>}>
              <table class="tbl">
                <thead>
                  <tr>
                    <th>{t('au_time')}</th>
                    <th>{t('au_user')}</th>
                    <th>{t('au_ip')}</th>
                    <th>{t('au_action')}</th>
                    <th>{t('au_target')}</th>
                    <th>{t('au_detail')}</th>
                  </tr>
                </thead>
                <tbody>
                  <For each={entries()}>
                    {(a) => (
                      <tr>
                        <td class="whitespace-nowrap tabular-nums">{fmtTime(a.at)}</td>
                        <td class="mono">{a.user ?? t('na')}</td>
                        <td class="mono text-[12.5px] whitespace-nowrap">{a.ip ?? ''}</td>
                        <td>
                          <span class="badge badge-grey mono">{a.action}</span>
                        </td>
                        <td class="mono text-[12.5px]">{a.target ?? ''}</td>
                        <td class="mono min-w-48 text-[12.5px] break-all">{a.detail ?? ''}</td>
                      </tr>
                    )}
                  </For>
                </tbody>
              </table>
            </Show>
          </Show>
        </div>
        <Show when={filter() && audit.data()}>
          <p class="muted mt-1 text-[12.5px]">{t('au_shown', { n: entries().length, total: audit.data()!.length })}</p>
        </Show>
      </section>
    </div>
  );
}
