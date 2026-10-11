import { createSignal, onCleanup, onMount, Show } from 'solid-js';
import { api, ApiError } from './api';
import { t } from './i18n';
import { ActionButton, confirmAction, toast, toastErr } from './ui';

// Global "pending apply" state: indexers whose project-generated env changed since they last started.
// The bar in the shell polls it; project pages call refreshApply() after every change.

const [pending, setPending] = createSignal<string[]>([]);
export { pending as applyPending };

let seq = 0;
let unsupported = false;

export async function refreshApply(): Promise<void> {
  if (unsupported) return;
  const my = ++seq;
  try {
    const p = await api.applyPending();
    if (my === seq) setPending(p);
  } catch (e) {
    // An older server without /api/apply: hide the bar for good. Other errors keep the last value.
    if (e instanceof ApiError && e.status === 404) {
      unsupported = true;
      setPending([]);
    }
  }
}

export async function runApply(components?: string[]): Promise<boolean> {
  const list = components ?? pending();
  if (!list.length) {
    toast(t('ap_nothing'));
    return false;
  }
  const ok = await confirmAction({
    title: t('ap_title', { n: list.length }),
    body: t('ap_body', { list: list.join(', ') }),
    confirmLabel: t('ap_apply'),
    danger: false,
  });
  if (!ok) return false;
  try {
    const restarted = await api.apply(components);
    toast(restarted.length ? t('ap_done', { list: restarted.join(', ') }) : t('ap_nothing'));
    await refreshApply();
    return true;
  } catch (e) {
    toastErr(e);
    await refreshApply();
    return false;
  }
}

/** Amber strip under the header while some indexers wait for a restart. */
export function ApplyBar() {
  onMount(() => {
    void refreshApply();
    const id = setInterval(() => {
      if (!document.hidden) void refreshApply();
    }, 15_000);
    onCleanup(() => clearInterval(id));
  });
  return (
    <Show when={pending().length > 0}>
      <div class="border-t border-amber-300 bg-amber-50 dark:border-amber-900 dark:bg-amber-950/60">
        <div class="mx-auto flex max-w-7xl flex-wrap items-center gap-x-3 gap-y-1 px-3 py-1.5 text-[13px] text-amber-900 dark:text-amber-200">
          <span class="inline-block size-2 shrink-0 rounded-full bg-amber-500" />
          <span class="min-w-0 flex-1" title={pending().join(', ')}>
            {t('ap_bar', { n: pending().length })}
            <span class="mono ml-1.5 hidden text-xs opacity-75 sm:inline">{pending().join(', ')}</span>
          </span>
          <ActionButton class="btn-sm btn-primary" run={() => runApply()}>
            {t('ap_apply')}
          </ActionButton>
        </div>
      </div>
    </Show>
  );
}
