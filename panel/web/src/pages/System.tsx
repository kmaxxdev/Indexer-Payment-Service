import { useSearchParams } from '@solidjs/router';
import { For, Match, Switch } from 'solid-js';
import { type Key, t } from '../i18n';
import { PageTitle } from '../ui';
import RoutesPage from './Routes';
import TokensPage from './Tokens';
import UsersPage from './Users';

// System (/system?tab=routes|tokens|users): the older admin pages as tabs.

const TABS = ['routes', 'tokens', 'users'] as const;
type Tab = (typeof TABS)[number];
const LABEL: Record<Tab, Key> = { routes: 'in_tab_routes', tokens: 'in_tab_tokens', users: 'in_tab_users' };

export default function SystemPage() {
  const [sp, setSp] = useSearchParams<{ tab?: string }>();
  const tab = (): Tab => (TABS.includes(sp.tab as Tab) ? (sp.tab as Tab) : 'routes');

  return (
    <div class="flex flex-col gap-5">
      <div>
        <PageTitle>{t('nav_system')}</PageTitle>
        <p class="t2 mt-1 text-[15px]">{t('in_system_sub')}</p>
      </div>
      <div class="no-scrollbar flex gap-1 overflow-x-auto border-b border-line" role="tablist">
        <For each={TABS}>
          {(x) => (
            <button
              role="tab"
              aria-selected={tab() === x}
              class="-mb-px border-b-2 px-3 py-2 text-[15px] font-medium whitespace-nowrap"
              classList={{ 'border-accent text-t1': tab() === x, 'border-transparent t3 hover:text-t2': tab() !== x }}
              onClick={() => setSp({ tab: x === 'routes' ? undefined : x }, { replace: true })}
            >
              {t(LABEL[x])}
            </button>
          )}
        </For>
      </div>
      <Switch>
        <Match when={tab() === 'routes'}>
          <RoutesPage />
        </Match>
        <Match when={tab() === 'tokens'}>
          <TokensPage />
        </Match>
        <Match when={tab() === 'users'}>
          <UsersPage />
        </Match>
      </Switch>
    </div>
  );
}
