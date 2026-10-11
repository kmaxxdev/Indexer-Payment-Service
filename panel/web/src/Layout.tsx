import { A, type RouteSectionProps, useLocation, useNavigate, useSearchParams } from '@solidjs/router';
import { createSignal, For, type JSX, Match, onCleanup, onMount, Show, Switch } from 'solid-js';
import { api, ApiError, onUnauthorized } from './api';
import { appPath } from './base';
import { type Lang, lang, setLang, t, type Key } from './i18n';
import { applyPending, refreshApply, runApply } from './apply';
import { ActionButton, ConfirmHost, errMsg, ErrorNote, Spinner, ToastHost } from './ui';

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

const NAV: { href: string; key: Key; end?: boolean; also?: string[] }[] = [
  { href: '/', key: 'nav_home', end: true },
  { href: '/projects', key: 'nav_projects2' },
  { href: '/chains', key: 'nav_chains', also: ['/c/'] },
  { href: '/nodes', key: 'nav_nodes', also: ['/node/'] },
  { href: '/system', key: 'nav_system', also: ['/routes', '/tokens', '/users', '/components'] },
];

/** Polls the pending-apply list (the header shows "Apply N changes" while it is non-empty). */
function ApplyPoller() {
  onMount(() => {
    void refreshApply();
    const id = setInterval(() => {
      if (!document.hidden) void refreshApply();
    }, 15_000);
    onCleanup(() => clearInterval(id));
  });
  return null;
}

/** Globe button with an English / Русский menu (remembered in localStorage by setLang). */
export function LangMenu() {
  const [open, setOpen] = createSignal(false);
  let root: HTMLDivElement | undefined;
  const onDoc = (e: MouseEvent) => {
    if (open() && root && !root.contains(e.target as Node)) setOpen(false);
  };
  const onKey = (e: KeyboardEvent) => {
    if (open() && e.key === 'Escape') setOpen(false);
  };
  onMount(() => {
    document.addEventListener('click', onDoc);
    document.addEventListener('keydown', onKey);
  });
  onCleanup(() => {
    document.removeEventListener('click', onDoc);
    document.removeEventListener('keydown', onKey);
  });
  const opts: { l: Lang; key: Key }[] = [
    { l: 'en', key: 'lang_en' },
    { l: 'ru', key: 'lang_ru' },
  ];
  return (
    <div class="relative" ref={root}>
      <button
        type="button"
        class="btn btn-ghost px-2.5"
        aria-label={t('language')}
        title={t('language')}
        aria-haspopup="menu"
        aria-expanded={open()}
        onClick={() => setOpen(!open())}
      >
        <svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" aria-hidden="true">
          <circle cx="12" cy="12" r="9" />
          <path d="M3 12h18M12 3c2.5 2.6 3.8 5.6 3.8 9s-1.3 6.4-3.8 9c-2.5-2.6-3.8-5.6-3.8-9S9.5 5.6 12 3z" />
        </svg>
        <span class="text-[13px] uppercase">{lang()}</span>
      </button>
      <Show when={open()}>
        <div class="panel absolute right-0 z-40 mt-1 min-w-36 py-1 shadow-xl" role="menu">
          <For each={opts}>
            {(o) => (
              <button
                type="button"
                role="menuitemradio"
                aria-checked={lang() === o.l}
                class="flex w-full items-center gap-2 px-3 py-2 text-left text-[14px] hover:bg-raised"
                classList={{ 't1 font-medium': lang() === o.l, t2: lang() !== o.l }}
                onClick={() => {
                  setLang(o.l);
                  setOpen(false);
                }}
              >
                <span class="w-3 text-link" aria-hidden="true">
                  {lang() === o.l ? '✓' : ''}
                </span>
                {t(o.key)}
              </button>
            )}
          </For>
        </div>
      </Show>
    </div>
  );
}

/** Search box: Enter navigates to /search?q=. "/" focuses it from anywhere. */
function SearchBox() {
  const navigate = useNavigate();
  const [params] = useSearchParams<{ q?: string }>();
  const [q, setQ] = createSignal(typeof params.q === 'string' ? params.q : '');
  let input: HTMLInputElement | undefined;
  const onKey = (e: KeyboardEvent) => {
    const tag = (e.target as HTMLElement | null)?.tagName;
    if (e.key === '/' && tag !== 'INPUT' && tag !== 'TEXTAREA' && tag !== 'SELECT' && !(e.target as HTMLElement | null)?.isContentEditable) {
      e.preventDefault();
      input?.focus();
    }
  };
  onMount(() => document.addEventListener('keydown', onKey));
  onCleanup(() => document.removeEventListener('keydown', onKey));
  return (
    <form
      role="search"
      class="flex min-w-0 flex-[1_1_240px] items-center gap-2.5 rounded-md border border-line-strong bg-bar px-3.5 py-2 text-[14px] text-t3 focus-within:border-accent-line sm:max-w-[440px]"
      onSubmit={(e) => {
        e.preventDefault();
        const v = q().trim();
        if (v) navigate(`/search?q=${encodeURIComponent(v)}`);
      }}
    >
      <span aria-hidden="true">⌕</span>
      <input
        ref={input}
        class="min-w-0 flex-1 bg-transparent text-t1 placeholder:text-t3 focus:outline-none"
        type="search"
        placeholder={t('search_ph')}
        aria-label={t('search_ph')}
        value={q()}
        onInput={(e) => setQ(e.currentTarget.value)}
      />
      <span class="mono hidden rounded border border-line-strong px-1.5 text-[12.5px] sm:inline" aria-hidden="true">
        /
      </span>
    </form>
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
      <header class="sticky top-0 z-30 border-b border-line-soft bg-bar/95 backdrop-blur">
        <div class="mx-auto flex max-w-[1240px] flex-wrap items-center gap-x-6 gap-y-2 px-4 py-2 sm:px-7 md:py-0">
          <A href="/" class="metal py-2 text-[15px] font-bold tracking-[.18em] md:py-[18px]">
            INDEXER HUB
          </A>
          <nav aria-label="Main" class="no-scrollbar order-last flex w-full gap-5 overflow-x-auto md:order-none md:w-auto md:gap-6">
            <NavLinks />
          </nav>
          <SearchBox />
          <div class="ml-auto flex items-center gap-1.5">
            <Show when={applyPending().length > 0}>
              <ActionButton class="btn-accent" title={applyPending().join(', ')} run={() => runApply()}>
                {t('apply_n', { n: applyPending().length })}
              </ActionButton>
            </Show>
            <LangMenu />
            <Show when={me()}>
              <span class="t3 hidden max-w-32 truncate text-[13px] lg:inline" title={me() ?? ''}>
                {me()}
              </span>
            </Show>
            <button class="btn btn-ghost btn-sm" onClick={logout}>
              {t('logout')}
            </button>
          </div>
        </div>
        <Show when={me()}>
          <ApplyPoller />
        </Show>
      </header>
      <main class="mx-auto max-w-[1240px] px-4 pt-7 pb-14 sm:px-7">
        <Switch>
          <Match when={!checked()}>
            <div class="t3 flex items-center gap-2 py-10 text-[15px]">
              <Spinner /> {t('loading')}
            </div>
          </Match>
          <Match when={checked()}>
            <Show when={err()}>
              <div class="mb-5">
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
  const location = useLocation();
  const extra = (n: (typeof NAV)[number]) => (n.also ?? []).some((p) => appPath(location.pathname).startsWith(p));
  return (
    <For each={NAV}>
      {(n) => (
        <A
          href={n.href}
          end={n.end}
          class="-mb-px border-b-2 border-transparent px-0.5 pt-2.5 pb-2 text-[15px] whitespace-nowrap text-t3 hover:text-t1 md:pt-[18px] md:pb-4"
          classList={{ '!border-accent-line !text-t1': extra(n) }}
          activeClass="!border-accent-line !text-t1"
        >
          {t(n.key)}
        </A>
      )}
    </For>
  );
}
