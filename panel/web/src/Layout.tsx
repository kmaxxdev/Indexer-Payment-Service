import { A, type RouteSectionProps, useLocation, useNavigate } from '@solidjs/router';
import { createSignal, For, type JSX, Match, onMount, Show, Switch } from 'solid-js';
import { api, ApiError, onUnauthorized } from './api';
import { appPath } from './base';
import { lang, setLang, t, type Key } from './i18n';
import { setTheme, theme } from './theme';
import { ApplyBar } from './apply';
import { ConfirmHost, errMsg, ErrorNote, Spinner, ToastHost } from './ui';

const [me, setMe] = createSignal<string | null>(null);
export { me, setMe };

/** Router root: wires the 401 redirect and hosts the global dialog + toasts. */
export function App(props: RouteSectionProps) {
  const navigate = useNavigate();
  const location = useLocation();
  onUnauthorized(() => {
    setMe(null);
    const path = appPath(location.pathname); // the router's pathname includes the base (the admin mask)
    if (path === '/login') return;
    const next = path + location.search;
    navigate(`/login${next && next !== '/' ? `?next=${encodeURIComponent(next)}` : ''}`, { replace: true });
  });
  return (
    <>
      {props.children}
      <ConfirmHost />
      <ToastHost />
    </>
  );
}

const NAV: { href: string; key: Key; end?: boolean }[] = [
  { href: '/projects', key: 'nav_projects' },
  { href: '/', key: 'nav_overview', end: true },
  { href: '/node/tron', key: 'nav_tron' },
  { href: '/routes', key: 'nav_routes' },
  { href: '/tokens', key: 'nav_tokens' },
  { href: '/users', key: 'nav_users' },
];

export function LangSwitch() {
  return (
    <div class="inline-flex overflow-hidden rounded-md border border-zinc-300 text-xs dark:border-zinc-700" role="group" aria-label={t('language')}>
      <For each={['en', 'ru'] as const}>
        {(l) => (
          <button
            type="button"
            class="px-2 py-1 font-medium uppercase"
            classList={{
              'bg-zinc-800 text-white dark:bg-zinc-200 dark:text-zinc-900': lang() === l,
              'text-zinc-600 hover:bg-zinc-200 dark:text-zinc-400 dark:hover:bg-zinc-800': lang() !== l,
            }}
            aria-pressed={lang() === l}
            onClick={() => setLang(l)}
          >
            {l}
          </button>
        )}
      </For>
    </div>
  );
}

export function ThemeToggle() {
  return (
    <button
      type="button"
      class="btn btn-ghost btn-sm"
      title={theme() === 'dark' ? t('theme_light') : t('theme_dark')}
      aria-label={theme() === 'dark' ? t('theme_light') : t('theme_dark')}
      onClick={() => setTheme(theme() === 'dark' ? 'light' : 'dark')}
    >
      {theme() === 'dark' ? '☀' : '☾'}
    </button>
  );
}

/** Authenticated layout: header + nav, checks the session once. */
export function Shell(props: RouteSectionProps): JSX.Element {
  const navigate = useNavigate();
  const [checked, setChecked] = createSignal(me() !== null);
  const [err, setErr] = createSignal<string | null>(null);

  onMount(async () => {
    if (me()) return;
    try {
      const u = await api.me();
      setMe(u.login);
      setChecked(true);
    } catch (e) {
      // 401 is handled by the redirect; anything else (server down) still shows the shell.
      if (!(e instanceof ApiError && e.status === 401)) {
        setErr(errMsg(e));
        setChecked(true);
      }
    }
  });

  const logout = async () => {
    try {
      await api.logout();
    } catch {
      /* ignore */
    }
    setMe(null);
    navigate('/login', { replace: true });
  };

  return (
    <div class="min-h-screen">
      <header class="sticky top-0 z-30 border-b border-zinc-200 bg-white/90 backdrop-blur dark:border-zinc-800 dark:bg-zinc-950/90">
        <div class="mx-auto flex max-w-7xl items-center gap-2 px-3 py-2">
          <A href="/" class="flex items-center gap-1.5 font-semibold tracking-tight">
            <span class="inline-block size-2.5 rounded-sm bg-emerald-500" />
            {t('app_name')}
          </A>
          <nav class="no-scrollbar ml-2 hidden flex-1 items-center gap-0.5 overflow-x-auto md:flex">
            <NavLinks />
          </nav>
          <div class="ml-auto flex items-center gap-1.5">
            <LangSwitch />
            <ThemeToggle />
            <Show when={me()}>
              <span class="muted hidden text-xs sm:inline" title={me() ?? ''}>
                {me()}
              </span>
            </Show>
            <button class="btn btn-ghost btn-sm" onClick={logout}>
              {t('logout')}
            </button>
          </div>
        </div>
        <nav class="no-scrollbar flex gap-0.5 overflow-x-auto border-t border-zinc-200 px-2 py-1 md:hidden dark:border-zinc-800">
          <NavLinks />
        </nav>
        <Show when={me()}>
          <ApplyBar />
        </Show>
      </header>
      <main class="mx-auto max-w-7xl px-3 py-4">
        <Switch>
          <Match when={!checked()}>
            <div class="muted flex items-center gap-2 py-10 text-sm">
              <Spinner /> {t('loading')}
            </div>
          </Match>
          <Match when={checked()}>
            <Show when={err()}>
              <div class="mb-3">
                <ErrorNote>{t('load_failed', { msg: err() ?? '' })}</ErrorNote>
              </div>
            </Show>
            {props.children}
          </Match>
        </Switch>
      </main>
    </div>
  );
}

function NavLinks() {
  return (
    <For each={NAV}>
      {(n) => (
        <A
          href={n.href}
          end={n.end}
          class="rounded-md px-2.5 py-1 text-[13px] whitespace-nowrap text-zinc-600 hover:bg-zinc-200/70 dark:text-zinc-400 dark:hover:bg-zinc-800"
          activeClass="!bg-zinc-200 !text-zinc-900 dark:!bg-zinc-800 dark:!text-white"
        >
          {t(n.key)}
        </A>
      )}
    </For>
  );
}
