import { useNavigate, useSearchParams } from '@solidjs/router';
import { createSignal, Show } from 'solid-js';
import { api, ApiError } from '../api';
import { t } from '../i18n';
import { LangSwitch, setMe, ThemeToggle } from '../Layout';
import { errMsg, ErrorNote, Spinner } from '../ui';

export default function Login() {
  const navigate = useNavigate();
  const [params] = useSearchParams<{ next?: string }>();
  const [login, setLogin] = createSignal('');
  const [password, setPassword] = createSignal('');
  const [busy, setBusy] = createSignal(false);
  const [err, setErr] = createSignal<string | null>(null);

  const next = () => {
    const n = typeof params.next === 'string' ? params.next : '';
    // Only same-app paths: no protocol-relative or absolute URLs.
    return n.startsWith('/') && !n.startsWith('//') && !n.startsWith('/login') ? n : '/';
  };

  const submit = async (e: SubmitEvent) => {
    e.preventDefault();
    if (!login() || !password()) return;
    setBusy(true);
    setErr(null);
    try {
      const r = await api.login(login().trim(), password());
      setMe(r?.user?.login ?? login().trim());
      setPassword('');
      navigate(next(), { replace: true });
    } catch (e) {
      if (e instanceof ApiError && e.status === 401) setErr(t('login_failed'));
      else if (e instanceof ApiError && e.status === 429) setErr(t('login_rate'));
      else setErr(errMsg(e));
    } finally {
      setBusy(false);
    }
  };

  return (
    <div class="flex min-h-screen flex-col items-center justify-center px-4 py-10">
      <div class="mb-4 flex w-full max-w-sm items-center justify-between">
        <div class="flex items-center gap-1.5 font-semibold tracking-tight">
          <span class="inline-block size-2.5 rounded-sm bg-emerald-500" />
          {t('app_name')}
        </div>
        <div class="flex items-center gap-1.5">
          <LangSwitch />
          <ThemeToggle />
        </div>
      </div>
      <form class="card w-full max-w-sm space-y-3 p-5" onSubmit={submit}>
        <h1 class="text-base font-semibold">{t('login_title')}</h1>
        <label class="block">
          <span class="label">{t('login_login')}</span>
          <input class="input" name="username" autocomplete="username" autocapitalize="none" spellcheck={false} required value={login()} onInput={(e) => setLogin(e.currentTarget.value)} />
        </label>
        <label class="block">
          <span class="label">{t('login_password')}</span>
          <input class="input" type="password" name="password" autocomplete="current-password" required value={password()} onInput={(e) => setPassword(e.currentTarget.value)} />
        </label>
        <Show when={err()}>
          <ErrorNote>{err()}</ErrorNote>
        </Show>
        <button class="btn btn-primary w-full py-1.5" type="submit" disabled={busy()}>
          <Show when={busy()}>
            <Spinner />
          </Show>
          {t('login_submit')}
        </button>
      </form>
      <div class="muted mt-4 w-full max-w-sm space-y-1.5 text-xs leading-relaxed">
        <p>{t('login_note')}</p>
        <code class="block overflow-x-auto rounded bg-zinc-200 px-2 py-1 whitespace-nowrap text-zinc-800 dark:bg-zinc-900 dark:text-zinc-300">docker exec -it &lt;panel&gt; hub user add &lt;login&gt;</code>
        <p>{t('login_note2')}</p>
      </div>
    </div>
  );
}
