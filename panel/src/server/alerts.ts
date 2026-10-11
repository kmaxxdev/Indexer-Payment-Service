// Telegram alerts: every 60 s the health problems are computed; a risk/delay problem that appears is
// sent once, and again when it clears (dedup by problem id, kept in kv so a restart does not resend).
// Off unless HUB_TELEGRAM_BOT_TOKEN and HUB_TELEGRAM_CHAT_ID are both set. The token is never logged.

import { kvGet, kvSet, type DB } from './db.ts';
import type { Logger } from './log.ts';
import type { Health, Problem } from '../shared/types.ts';

export const ALERT_MS = 60_000;
const KV_KEY = 'alerts:open';

type Open = Record<string, { title: string; severity: Problem['severity']; at: string }>;

export type AlertDeps = {
  db: DB;
  log: Logger;
  token: string;
  chatId: string;
  /** https://<host>/<mask>/ or null */
  panelUrl: string | null;
  health: () => Promise<Health>;
  fetchFn?: typeof fetch;
};

/** New and cleared risk/delay problems against the open set; pure. */
export function diffProblems(open: Open, problems: Problem[]): { opened: Problem[]; cleared: { id: string; title: string }[] } {
  const alerting = problems.filter((p) => p.severity === 'risk' || p.severity === 'delay');
  const ids = new Set(alerting.map((p) => p.id));
  return {
    opened: alerting.filter((p) => !open[p.id]),
    cleared: Object.entries(open)
      .filter(([id]) => !ids.has(id))
      .map(([id, v]) => ({ id, title: v.title })),
  };
}

export function alertText(opened: Problem[], cleared: { title: string }[], panelUrl: string | null): string {
  const lines: string[] = [];
  for (const p of opened) {
    lines.push(`[${p.severity.toUpperCase()}] ${p.title}`);
    if (p.detail) lines.push(`  ${p.detail}`);
    if (panelUrl && p.href) lines.push(`  ${panelUrl.replace(/\/$/, '')}${p.href}`);
  }
  for (const c of cleared) lines.push(`[CLEARED] ${c.title}`);
  if (panelUrl) lines.push('', panelUrl);
  const text = lines.join('\n');
  return text.length > 3900 ? `${text.slice(0, 3900)}\n…` : text;
}

export class Alerter {
  private readonly d: AlertDeps;
  private timer: NodeJS.Timeout | null = null;
  private busy = false;

  constructor(d: AlertDeps) {
    this.d = d;
  }

  private scrub(msg: string): string {
    return msg.split(this.d.token).join('••••');
  }

  async send(text: string): Promise<void> {
    const f = this.d.fetchFn ?? fetch;
    const res = await f(`https://api.telegram.org/bot${this.d.token}/sendMessage`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ chat_id: this.d.chatId, text, disable_web_page_preview: true }),
      signal: AbortSignal.timeout(10_000),
    });
    if (!res.ok) throw new Error(`telegram: HTTP ${res.status} ${(await res.text().catch(() => '')).slice(0, 200)}`);
  }

  /** One round; returns what was sent (tests). */
  async tick(): Promise<{ opened: string[]; cleared: string[] }> {
    const h = await this.d.health();
    const open: Open = kvGet<Open>(this.d.db, KV_KEY)?.value ?? {};
    const { opened, cleared } = diffProblems(open, h.problems);
    if (!opened.length && !cleared.length) return { opened: [], cleared: [] };
    await this.send(alertText(opened, cleared, this.d.panelUrl)); // a failure keeps the state: retried next round
    for (const p of opened) open[p.id] = { title: p.title, severity: p.severity, at: h.checkedAt };
    for (const c of cleared) delete open[c.id];
    kvSet(this.d.db, KV_KEY, open);
    return { opened: opened.map((p) => p.id), cleared: cleared.map((c) => c.id) };
  }

  start(): void {
    if (this.timer) return;
    const run = async () => {
      if (this.busy) return;
      this.busy = true;
      try {
        await this.tick();
      } catch (e) {
        this.d.log.warn(`alerts: ${this.scrub((e as Error).message)}`);
      } finally {
        this.busy = false;
      }
    };
    setTimeout(run, 30_000).unref();
    this.timer = setInterval(run, ALERT_MS);
    this.timer.unref();
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }
}
