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
              class="pointer-events-auto max-w-lg rounded-md border px-4 py-2.5 text-[14px] shadow-lg"
              classList={{
                'border-line-strong bg-raised text-t1': x.kind === 'ok',
                'border-risk-line bg-risk-band text-risk': x.kind === 'err',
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
  green: 'bg-emerald-400/80',
  amber: 'bg-warn',
  grey: 'border border-dashed border-zinc-500',
  red: 'bg-risk',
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
      classList={{ 'bg-accent': props.checked, 'bg-zinc-700': !props.checked }}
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
  return (
    <div class="rounded-lg border border-risk-line bg-risk-band px-4 py-3 text-[15px] text-risk" role="alert">
      {props.children}
    </div>
  );
}

export function Empty(props: { children: JSX.Element }) {
  return <div class="t3 px-4 py-8 text-center text-[15px]">{props.children}</div>;
}

/** Page title (28 px, silver) with actions on the right and an optional sub-line. */
export function PageHeader(props: { title: string; children?: JSX.Element; sub?: JSX.Element }) {
  return (
    <div class="mb-5 flex flex-wrap items-center gap-3">
      <h1 class="metal mr-auto text-[28px] leading-tight font-semibold">{props.title}</h1>
      {props.children}
      <Show when={props.sub}>
        <div class="t2 w-full text-[15px]">{props.sub}</div>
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
  const cls: Record<Tone, string> = { green: 'bg-t3', amber: 'bg-warn', red: 'bg-risk', grey: 'bg-zinc-600' };
  return (
    <div class="h-1.5 w-full overflow-hidden rounded-full bg-line-soft">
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
  return <div class="rounded-lg border border-warn-line bg-warn-band px-4 py-3 text-[14.5px] text-warn">{props.children}</div>;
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

// ---------- v2 primitives (docs: R-Spec) ----------
// Panel / SectionTitle / StatusPill / Num / Hash / Cell / Th / TableBox / Button / PrimaryButton / ErrorState / ComingSoon

/** Graphite panel (#131418, 1 px #262930, radius 8). `flush` drops the padding (for tables). */
export function Panel(props: { children: JSX.Element; class?: string; flush?: boolean; label?: string }) {
  return (
    <section class={`panel ${props.flush ? 'overflow-hidden' : 'px-[22px] py-5'} ${props.class ?? ''}`} aria-label={props.label}>
      {props.children}
    </section>
  );
}

/** Section heading: 18 px title, dim hint after it, actions on the right. */
export function SectionTitle(props: { title: string; hint?: JSX.Element; children?: JSX.Element; id?: string }) {
  return (
    <div class="mb-3 flex flex-wrap items-baseline gap-x-3 gap-y-1">
      <h2 id={props.id} class="text-[18px] font-semibold text-t1">
        {props.title}
      </h2>
      <Show when={props.hint}>
        <span class="t3 text-[14px]">{props.hint}</span>
      </Show>
      <Show when={props.children}>
        <div class="ml-auto flex flex-wrap items-center gap-2 self-center">{props.children}</div>
      </Show>
    </div>
  );
}

/** Page title in the silver gradient (28 px). */
export function PageTitle(props: { children: JSX.Element; class?: string }) {
  return <h1 class={`metal text-[28px] leading-tight font-semibold ${props.class ?? ''}`}>{props.children}</h1>;
}

export type Level = 'ok' | 'warn' | 'risk' | 'off';
const PILL_MARK: Record<Level, string> = { ok: '✓', warn: '▲', risk: '✕', off: '○' };

/**
 * Status = shape + word. ok is quiet text (no pill), warn "▲ word" amber, risk "✕ word" red, off "○ word" dashed.
 * `bare`: hide the ok tick.
 */
export function StatusPill(props: { level: Level; children: JSX.Element; title?: string; class?: string; bare?: boolean }) {
  return (
    <span class={`pill pill-${props.level} ${props.class ?? ''}`} title={props.title}>
      <Show when={!(props.bare && props.level === 'ok')}>
        <span aria-hidden="true">{PILL_MARK[props.level]}</span>
      </Show>
      {props.children}
    </span>
  );
}

/** Map the older Tone onto a Level. */
export const toneLevel = (t: Tone): Level => (t === 'red' ? 'risk' : t === 'amber' ? 'warn' : t === 'grey' ? 'off' : 'ok');

/** A number: tabular, value bright, unit dim. `value` may be pre-formatted (fmtInt). */
export function Num(props: { value: string | number | null | undefined; unit?: string; class?: string; dim?: boolean }) {
  const v = () => (props.value == null || props.value === '' ? t('na') : typeof props.value === 'number' ? props.value.toLocaleString('en-US').replace(/,/g, ' ') : props.value);
  return (
    <span class={`num ${props.dim ? 't2' : 't1'} font-medium ${props.class ?? ''}`}>
      {v()}
      <Show when={props.unit}>
        <span class="t3 font-normal"> {props.unit}</span>
      </Show>
    </span>
  );
}

/** "a81c0f5e…e0a" → "a81c 0f5e ··· 5e44 e0a": groups of four, the middle folded. Keeps 0x / short prefixes whole. */
export function foldHash(s: string, head = 8, tail = 7): string {
  const group = (x: string) => x.replace(/(.{4})(?=.)/g, '$1 ');
  const pre = s.startsWith('0x') ? '0x' : '';
  const body = s.slice(pre.length);
  if (body.length <= head + tail + 2) return pre + group(body);
  return `${pre}${group(body.slice(0, head))} ··· ${group(body.slice(-tail))}`;
}

/** Hash or address in mono: grouped, folded in the middle, full value on hover and in Copy. */
export function Hash(props: { value: string; href?: string | null; copy?: boolean; head?: number; tail?: number; class?: string; label?: string }) {
  const text = () => foldHash(props.value, props.head, props.tail);
  return (
    <span class={`inline-flex items-center gap-2 ${props.class ?? ''}`}>
      <Show
        when={props.href}
        fallback={
          <span class="mono t2 text-[14px] tracking-[.02em] whitespace-nowrap" title={props.value}>
            {text()}
          </span>
        }
      >
        <a class="mono link text-[14px] tracking-[.02em] whitespace-nowrap" href={props.href!} target={props.href!.startsWith('http') ? '_blank' : undefined} rel="noopener noreferrer" title={props.value}>
          {text()}
        </a>
      </Show>
      <Show when={props.copy !== false}>
        <CopyLink text={props.value} label={props.label} />
      </Show>
    </span>
  );
}

/** Small outlined "Copy" (R-Spec hash copy). */
export function CopyLink(props: { text: string; label?: string }) {
  const [done, setDone] = createSignal(false);
  return (
    <button
      type="button"
      class="rounded border border-line-strong px-2 py-px text-[12.5px] text-link hover:text-link-hover"
      aria-label={props.label ? t('copy_full', { what: props.label }) : t('copy')}
      onClick={async (e) => {
        e.stopPropagation();
        e.preventDefault();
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

/** Table box: scrolls sideways inside the panel at phone width. Use with <table class="tbl">. */
export function TableBox(props: { children: JSX.Element; footer?: JSX.Element; class?: string }) {
  return (
    <div class={`panel overflow-hidden ${props.class ?? ''}`}>
      <div class="overflow-x-auto">{props.children}</div>
      <Show when={props.footer}>
        <div class="t3 border-t border-line-soft px-[18px] py-3 text-[13.5px]">{props.footer}</div>
      </Show>
    </div>
  );
}

/** Table header cell; `right` for numbers. */
export function Th(props: { children?: JSX.Element; right?: boolean; class?: string }) {
  return <th class={`${props.right ? 'r' : ''} ${props.class ?? ''}`}>{props.children}</th>;
}

/** Table cell: main value plus an optional second fact as a dim sub-line in the same cell. */
export function Cell(props: { children?: JSX.Element; sub?: JSX.Element; right?: boolean; strong?: boolean; class?: string; subClass?: string }) {
  return (
    <td class={`${props.right ? 'r' : ''} ${props.class ?? ''}`}>
      <Show when={props.strong} fallback={props.children}>
        <span class="text-[15.5px] font-semibold text-t1">{props.children}</span>
      </Show>
      <Show when={props.sub !== undefined && props.sub !== null && props.sub !== ''}>
        <span class={`sub ${props.subClass ?? ''}`}>{props.sub}</span>
      </Show>
    </td>
  );
}

type BtnProps = JSX.ButtonHTMLAttributes<HTMLButtonElement> & { size?: 'sm' };

/** Neutral button. */
export function Button(props: BtnProps) {
  const [local, rest] = splitProps(props, ['class', 'size', 'type']);
  return <button type={local.type ?? 'button'} class={`btn ${local.size === 'sm' ? 'btn-sm' : ''} ${local.class ?? ''}`} {...rest} />;
}

/** The one violet button per screen: the next step. */
export function PrimaryButton(props: BtnProps) {
  const [local, rest] = splitProps(props, ['class']);
  return <Button class={`btn-primary ${local.class ?? ''}`} {...rest} />;
}

/** Inline error box with an optional retry. */
export function ErrorState(props: { children: JSX.Element; onRetry?: () => void }) {
  return (
    <div class="panel flex flex-wrap items-center gap-3 px-[22px] py-4" role="alert">
      <StatusPill level="risk">{t('error')}</StatusPill>
      <span class="t2 min-w-0 flex-1 text-[15px]">{props.children}</span>
      <Show when={props.onRetry}>
        <Button size="sm" onClick={() => props.onRetry?.()}>
          {t('hm_retry')}
        </Button>
      </Show>
    </div>
  );
}

/** Placeholder page body for pages not built yet. */
export function ComingSoon(props: { title: string; children?: JSX.Element }) {
  return (
    <div class="flex flex-col gap-5">
      <PageTitle>{props.title}</PageTitle>
      <Panel>
        <div class="text-[18px] font-semibold text-t1">{t('coming_soon')}</div>
        <div class="t2 mt-1 text-[15px]">{t('coming_soon_sub')}</div>
        <Show when={props.children}>
          <div class="mt-4">{props.children}</div>
        </Show>
      </Panel>
    </div>
  );
}
