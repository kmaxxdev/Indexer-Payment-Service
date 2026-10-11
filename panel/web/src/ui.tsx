import { createEffect, createSignal, For, type JSX, onCleanup, onMount, Show, splitProps, untrack } from 'solid-js';
import { Portal } from 'solid-js/web';
import { ApiError, type ComponentSummary } from './api';
import { t, type Key } from './i18n';

// ---------- errors ----------

export function errMsg(e: unknown): string {
  if (e instanceof ApiError) return e.message;
  if (e instanceof Error) return e.message;
  return String(e);
}

// ---------- toasts ----------

type Toast = { id: number; text: string; kind: 'ok' | 'err' };
const [toasts, setToasts] = createSignal<Toast[]>([]);
let toastSeq = 0;

export function toast(text: string, kind: 'ok' | 'err' = 'ok') {
  const id = ++toastSeq;
  setToasts((l) => [...l.slice(-3), { id, text, kind }]);
  setTimeout(() => setToasts((l) => l.filter((x) => x.id !== id)), kind === 'err' ? 8000 : 3000);
}

export function toastErr(e: unknown) {
  toast(t('action_failed', { msg: errMsg(e) }), 'err');
}

export function ToastHost() {
  return (
    <Portal>
      <div class="pointer-events-none fixed inset-x-0 bottom-3 z-[60] flex flex-col items-center gap-2 px-3" aria-live="polite">
        <For each={toasts()}>
          {(x) => (
            <div
              class="pointer-events-auto max-w-lg rounded-md px-3 py-2 text-sm shadow-lg"
              classList={{
                'bg-emerald-700 text-white': x.kind === 'ok',
                'bg-red-700 text-white': x.kind === 'err',
              }}
              onClick={() => setToasts((l) => l.filter((y) => y.id !== x.id))}
            >
              {x.text}
            </div>
          )}
        </For>
      </div>
    </Portal>
  );
}

// ---------- confirmation dialog ----------

type ConfirmOpts = { title: string; body?: JSX.Element; confirmLabel?: string; danger?: boolean };
type ConfirmReq = ConfirmOpts & { resolve: (ok: boolean) => void };
const [confirmReq, setConfirmReq] = createSignal<ConfirmReq | null>(null);

/** In-page confirmation (never window.confirm). Resolves true when confirmed. */
export function confirmAction(opts: ConfirmOpts): Promise<boolean> {
  confirmReq()?.resolve(false);
  return new Promise((resolve) => setConfirmReq({ ...opts, resolve }));
}

export function ConfirmHost() {
  let okBtn: HTMLButtonElement | undefined;
  const close = (ok: boolean) => {
    const r = confirmReq();
    setConfirmReq(null);
    r?.resolve(ok);
  };
  const onKey = (e: KeyboardEvent) => {
    if (confirmReq() && e.key === 'Escape') close(false);
  };
  onMount(() => document.addEventListener('keydown', onKey));
  onCleanup(() => document.removeEventListener('keydown', onKey));
  createEffect(() => {
    if (confirmReq()) queueMicrotask(() => okBtn?.focus());
  });
  return (
    <Show when={confirmReq()}>
      {(r) => (
        <Portal>
          <div class="fixed inset-0 z-50 flex items-end justify-center bg-black/60 p-3 sm:items-center" onClick={(e) => e.target === e.currentTarget && close(false)}>
            <div class="card w-full max-w-md p-4 shadow-xl" role="alertdialog" aria-modal="true" aria-labelledby="confirm-title">
              <h2 id="confirm-title" class="mb-2 text-base font-semibold">
                {r().title}
              </h2>
              <Show when={r().body}>
                <div class="mb-4 text-sm leading-relaxed text-zinc-600 dark:text-zinc-300">{r().body}</div>
              </Show>
              <div class="flex justify-end gap-2">
                <button class="btn" onClick={() => close(false)}>
                  {t('cancel')}
                </button>
                <button ref={okBtn} class="btn" classList={{ 'btn-danger': r().danger !== false, 'btn-primary': r().danger === false }} onClick={() => close(true)}>
                  {r().confirmLabel ?? t('confirm')}
                </button>
              </div>
            </div>
          </div>
        </Portal>
      )}
    </Show>
  );
}

// ---------- status ----------

export type Tone = 'green' | 'amber' | 'grey' | 'red';

export function componentState(c: ComponentSummary): { tone: Tone; label: Key } {
  const ct = c.container;
  if (!ct) return { tone: 'grey', label: c.enabled ? 'st_no_container' : 'st_disabled' };
  const st = ct.state.toLowerCase();
  // switched off: the wrapper keeps the container up but waits before the program starts, so its
  // healthcheck reads "starting" (or unhealthy) although nothing runs
  if (!c.enabled && st !== 'restarting' && st !== 'dead') return { tone: 'grey', label: 'st_disabled' };
  const h = (ct.health ?? '').toLowerCase();
  if (st === 'running') {
    if (h === 'unhealthy') return { tone: 'red', label: 'st_unhealthy' };
    if (h === 'starting') return { tone: 'amber', label: 'st_starting' };
    if (c.health && !c.health.ok) return { tone: 'red', label: 'st_unhealthy' };
    return { tone: 'green', label: 'st_running' };
  }
  if (st === 'restarting') return { tone: 'amber', label: 'st_restarting' };
  if (st === 'created') return { tone: 'amber', label: 'st_starting' };
  if (st === 'dead') return { tone: 'red', label: 'st_unhealthy' };
  return { tone: 'grey', label: c.enabled ? 'st_stopped' : 'st_disabled' };
}

const dotCls: Record<Tone, string> = {
  green: 'bg-emerald-500 shadow-[0_0_6px] shadow-emerald-500/60',
  amber: 'bg-amber-400 shadow-[0_0_6px] shadow-amber-400/60',
  grey: 'bg-zinc-400 dark:bg-zinc-600',
  red: 'bg-red-500 shadow-[0_0_6px] shadow-red-500/60',
};
const badgeCls: Record<Tone, string> = { green: 'badge-green', amber: 'badge-amber', grey: 'badge-grey', red: 'badge-red' };

export function Dot(props: { tone: Tone; title?: string }) {
  return <span class={`inline-block size-2.5 shrink-0 rounded-full ${dotCls[props.tone]}`} title={props.title} />;
}

export function StateBadge(props: { c: ComponentSummary }) {
  const s = () => componentState(props.c);
  return (
    <span class={`badge ${badgeCls[s().tone]}`}>
      <Dot tone={s().tone} />
      {t(s().label)}
    </span>
  );
}

export function ToneBadge(props: { tone: Tone; children: JSX.Element; title?: string; class?: string }) {
  return (
    <span class={`badge ${badgeCls[props.tone]} ${props.class ?? ''}`} title={props.title}>
      {props.children}
    </span>
  );
}

// ---------- controls ----------

export function Switch(props: { checked: boolean; onChange: (v: boolean) => void; disabled?: boolean; label?: string }) {
  return (
    <button
      type="button"
      role="switch"
      aria-checked={props.checked}
      aria-label={props.label}
      title={props.label}
      disabled={props.disabled}
      class="relative inline-flex h-5 w-9 shrink-0 items-center rounded-full transition-colors disabled:opacity-50"
      classList={{ 'bg-emerald-600': props.checked, 'bg-zinc-300 dark:bg-zinc-700': !props.checked }}
      onClick={(e) => {
        e.stopPropagation();
        props.onChange(!props.checked);
      }}
    >
      <span class="inline-block size-4 rounded-full bg-white shadow transition-transform" classList={{ 'translate-x-4.5': props.checked, 'translate-x-0.5': !props.checked }} />
    </button>
  );
}

export function Spinner(props: { class?: string }) {
  return <span class={`inline-block size-3.5 animate-spin rounded-full border-2 border-current border-r-transparent align-[-2px] ${props.class ?? ''}`} />;
}

/** A button that runs an async action and shows a spinner meanwhile. */
export function ActionButton(props: JSX.ButtonHTMLAttributes<HTMLButtonElement> & { run: () => Promise<unknown> | void }) {
  const [local, rest] = splitProps(props, ['run', 'children', 'disabled', 'class']);
  const [busy, setBusy] = createSignal(false);
  return (
    <button
      {...rest}
      class={`btn ${local.class ?? ''}`}
      disabled={local.disabled || busy()}
      onClick={async (e) => {
        e.stopPropagation();
        setBusy(true);
        try {
          await local.run();
        } finally {
          setBusy(false);
        }
      }}
    >
      <Show when={busy()}>
        <Spinner />
      </Show>
      {local.children}
    </button>
  );
}

export function ErrorNote(props: { children: JSX.Element }) {
  return <div class="rounded-md border border-red-300 bg-red-50 px-3 py-2 text-sm text-red-800 dark:border-red-900 dark:bg-red-950/50 dark:text-red-300">{props.children}</div>;
}

export function Empty(props: { children: JSX.Element }) {
  return <div class="muted px-2 py-6 text-center text-sm">{props.children}</div>;
}

export function PageHeader(props: { title: string; children?: JSX.Element; sub?: JSX.Element }) {
  return (
    <div class="mb-3 flex flex-wrap items-center gap-2">
      <h1 class="mr-auto text-lg font-semibold">{props.title}</h1>
      {props.children}
      <Show when={props.sub}>
        <div class="muted w-full text-sm">{props.sub}</div>
      </Show>
    </div>
  );
}

export function Field(props: { label: string; children: JSX.Element; hint?: JSX.Element }) {
  return (
    <label class="block">
      <span class="label">{props.label}</span>
      {props.children}
      <Show when={props.hint}>
        <span class="muted mt-0.5 block text-[11px]">{props.hint}</span>
      </Show>
    </label>
  );
}

// ---------- side panel ----------

export function SidePanel(props: { open: boolean; title: string; onClose: () => void; children: JSX.Element; footer?: JSX.Element }) {
  const onKey = (e: KeyboardEvent) => {
    if (props.open && e.key === 'Escape') props.onClose();
  };
  onMount(() => document.addEventListener('keydown', onKey));
  onCleanup(() => document.removeEventListener('keydown', onKey));
  return (
    <Show when={props.open}>
      <Portal>
        <div class="fixed inset-0 z-40 flex justify-end bg-black/50" onClick={(e) => e.target === e.currentTarget && props.onClose()}>
          <aside class="flex h-full w-full max-w-lg flex-col border-l border-zinc-200 bg-white shadow-2xl dark:border-zinc-800 dark:bg-zinc-900" role="dialog" aria-modal="true">
            <header class="flex items-center gap-2 border-b border-zinc-200 px-4 py-3 dark:border-zinc-800">
              <h2 class="mr-auto font-semibold">{props.title}</h2>
              <button class="btn btn-ghost btn-sm" onClick={props.onClose} aria-label={t('close')}>
                ✕
              </button>
            </header>
            <div class="flex-1 space-y-3 overflow-y-auto px-4 py-3">{props.children}</div>
            <Show when={props.footer}>
              <footer class="flex justify-end gap-2 border-t border-zinc-200 px-4 py-3 dark:border-zinc-800">{props.footer}</footer>
            </Show>
          </aside>
        </div>
      </Portal>
    </Show>
  );
}

// ---------- JSON tree ----------

export function JsonTree(props: { value: unknown; open?: boolean }) {
  return (
    <div class="mono text-[12px] leading-5">
      {(() => {
        // Rebuild the tree when the value or the expand state changes (JsonNode itself is static).
        const v = props.value;
        const o = props.open ?? true;
        return untrack(() => <JsonNode value={v} open={o} depth={0} />);
      })()}
    </div>
  );
}

function JsonNode(props: { value: unknown; name?: string; open: boolean; depth: number; last?: boolean }) {
  const comma = () => (props.last === false ? ',' : '');
  const keyEl = () =>
    props.name !== undefined ? <span class="text-sky-700 dark:text-sky-300">{JSON.stringify(props.name)}: </span> : null;
  const v = props.value;
  if (v !== null && typeof v === 'object') {
    const isArr = Array.isArray(v);
    const entries = isArr ? (v as unknown[]).map((x, i) => [String(i), x] as const) : Object.entries(v as Record<string, unknown>);
    const [o, c] = isArr ? ['[', ']'] : ['{', '}'];
    if (entries.length === 0)
      return (
        <div>
          {keyEl()}
          {o + c}
          {comma()}
        </div>
      );
    return (
      <details open={props.open || props.depth < 1} class="group">
        <summary class="cursor-pointer list-none select-none marker:hidden">
          <span class="muted inline-block w-3 group-open:rotate-90">▸</span>
          {keyEl()}
          {o}
          <span class="muted group-open:hidden">
            {' '}
            … {entries.length} {c}
            {comma()}
          </span>
        </summary>
        <div class="ml-4 border-l border-zinc-200 pl-2 dark:border-zinc-800">
          <For each={entries}>{([k, x], i) => <JsonNode value={x} name={isArr ? undefined : k} open={props.open} depth={props.depth + 1} last={i() === entries.length - 1} />}</For>
        </div>
        <div>
          <span class="inline-block w-3" />
          {c}
          {comma()}
        </div>
      </details>
    );
  }
  const cls =
    typeof v === 'string'
      ? 'text-emerald-700 dark:text-emerald-300'
      : typeof v === 'number'
        ? 'text-amber-700 dark:text-amber-300'
        : 'text-violet-700 dark:text-violet-300';
  return (
    <div class="break-all">
      <span class="inline-block w-3" />
      {keyEl()}
      <span class={cls}>{v === undefined ? 'undefined' : JSON.stringify(v)}</span>
      {comma()}
    </div>
  );
}

// ---------- misc ----------

export async function copyText(text: string): Promise<boolean> {
  try {
    await navigator.clipboard.writeText(text);
    return true;
  } catch {
    // Non-secure context fallback.
    const ta = document.createElement('textarea');
    ta.value = text;
    ta.style.position = 'fixed';
    ta.style.opacity = '0';
    document.body.appendChild(ta);
    ta.select();
    let ok = false;
    try {
      ok = document.execCommand('copy');
    } catch {
      ok = false;
    }
    ta.remove();
    return ok;
  }
}

export function CopyButton(props: { text: string; class?: string }) {
  const [done, setDone] = createSignal(false);
  return (
    <button
      type="button"
      class={`btn btn-sm ${props.class ?? ''}`}
      onClick={async (e) => {
        e.stopPropagation();
        if (await copyText(props.text)) {
          setDone(true);
          setTimeout(() => setDone(false), 1500);
        }
      }}
    >
      {done() ? t('copied') : t('copy')}
    </button>
  );
}

/** Thin progress bar (0..1). */
export function Bar(props: { frac: number | null; tone?: Tone }) {
  const pct = () => Math.max(0, Math.min(1, props.frac ?? 0)) * 100;
  const tone = () => props.tone ?? (pct() > 90 ? 'red' : pct() > 75 ? 'amber' : 'green');
  const cls: Record<Tone, string> = { green: 'bg-emerald-500', amber: 'bg-amber-400', red: 'bg-red-500', grey: 'bg-zinc-400' };
  return (
    <div class="h-2 w-full overflow-hidden rounded-full bg-zinc-200 dark:bg-zinc-800">
      <div class={`h-full rounded-full ${cls[tone()]}`} style={{ width: `${pct()}%` }} />
    </div>
  );
}

// ---------- modal ----------

/** Centered dialog. `persistent`: backdrop clicks and Escape do not close it (for show-once secrets). */
export function Modal(props: { open: boolean; title: string; onClose: () => void; children: JSX.Element; footer?: JSX.Element; persistent?: boolean; wide?: boolean }) {
  const onKey = (e: KeyboardEvent) => {
    if (props.open && !props.persistent && e.key === 'Escape') props.onClose();
  };
  onMount(() => document.addEventListener('keydown', onKey));
  onCleanup(() => document.removeEventListener('keydown', onKey));
  return (
    <Show when={props.open}>
      <Portal>
        <div class="fixed inset-0 z-50 flex items-end justify-center bg-black/60 p-3 sm:items-center" onClick={(e) => !props.persistent && e.target === e.currentTarget && props.onClose()}>
          <div class="card flex max-h-[92vh] w-full flex-col shadow-xl" classList={{ 'max-w-md': !props.wide, 'max-w-xl': props.wide }} role="dialog" aria-modal="true">
            <header class="flex items-center gap-2 border-b border-zinc-200 px-4 py-3 dark:border-zinc-800">
              <h2 class="mr-auto text-base font-semibold">{props.title}</h2>
              <Show when={!props.persistent}>
                <button class="btn btn-ghost btn-sm" onClick={props.onClose} aria-label={t('close')}>
                  ✕
                </button>
              </Show>
            </header>
            <div class="space-y-3 overflow-y-auto px-4 py-3 text-sm">{props.children}</div>
            <Show when={props.footer}>
              <footer class="flex flex-wrap justify-end gap-2 border-t border-zinc-200 px-4 py-3 dark:border-zinc-800">{props.footer}</footer>
            </Show>
          </div>
        </div>
      </Portal>
    </Show>
  );
}

/** Amber "copy it now" note. */
export function OnceNote(props: { children: JSX.Element }) {
  return <div class="rounded-md border border-amber-300 bg-amber-50 px-3 py-2 text-sm text-amber-900 dark:border-amber-800 dark:bg-amber-950/40 dark:text-amber-200">{props.children}</div>;
}

/** A secret value with a copy button (selectable, wraps). */
export function SecretValue(props: { label?: string; value: string }) {
  return (
    <div>
      <Show when={props.label}>
        <span class="label">{props.label}</span>
      </Show>
      <div class="flex items-start gap-2">
        <code class="mono flex-1 rounded bg-zinc-100 px-2 py-1.5 text-[13px] break-all select-all dark:bg-zinc-950">{props.value}</code>
        <CopyButton text={props.value} />
      </div>
    </div>
  );
}
