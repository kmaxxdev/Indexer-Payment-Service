import { lang, t } from './i18n';

const NNBSP = ' '; // narrow no-break space: thin, never wraps

/** 81234567 → "81 234 567" with thin separators. */
export function fmtInt(n: number | null | undefined): string {
  if (n == null || !Number.isFinite(n)) return t('na');
  const neg = n < 0;
  const s = Math.round(Math.abs(n)).toString().replace(/\B(?=(\d{3})+(?!\d))/g, NNBSP);
  return neg ? `−${s}` : s;
}

const GIB = 1024 ** 3;

export function fmtBytes(n: number | null | undefined): string {
  if (n == null || !Number.isFinite(n)) return t('na');
  const ru = lang() === 'ru';
  const units = ru ? ['Б', 'КБ', 'МБ', 'ГБ', 'ТБ'] : ['B', 'KB', 'MB', 'GB', 'TB'];
  let v = n;
  let i = 0;
  while (Math.abs(v) >= 1024 && i < units.length - 1) {
    v /= 1024;
    i++;
  }
  const digits = i === 0 ? 0 : v >= 100 ? 0 : 1;
  return `${fmtNum(v, digits)}${NNBSP}${units[i]}`;
}

export function fmtGb(gb: number | null | undefined): string {
  if (gb == null || !Number.isFinite(gb)) return t('na');
  return fmtBytes(gb * GIB);
}

export function fmtNum(n: number, digits = 1): string {
  const s = n.toFixed(digits);
  const [i, f] = s.split('.');
  const int = i.replace(/\B(?=(\d{3})+(?!\d))/g, NNBSP).replace('-', '−');
  return f ? `${int}${lang() === 'ru' ? ',' : '.'}${f}` : int;
}

export function fmtPct(n: number | null | undefined, digits = 1): string {
  if (n == null || !Number.isFinite(n)) return t('na');
  return `${fmtNum(n, digits)}${NNBSP}%`;
}

function parseDate(s: string | null | undefined): Date | null {
  if (!s) return null;
  const d = new Date(s);
  return Number.isNaN(d.getTime()) || d.getTime() <= 0 ? null : d;
}

const pad = (n: number) => String(n).padStart(2, '0');

/** Local "2026-10-07 13:45:12". */
export function fmtTime(s: string | null | undefined): string {
  const d = parseDate(s);
  if (!d) return t('na');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
}

export function fmtDate(s: string | null | undefined): string {
  const d = parseDate(s);
  if (!d) return t('na');
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`;
}

/** Short duration: 45 s, 12 min, 3 h 5 min, 4 d 2 h. */
export function fmtDuration(ms: number): string {
  const ru = lang() === 'ru';
  const u = ru ? { s: 'с', m: 'мин', h: 'ч', d: 'д' } : { s: 's', m: 'min', h: 'h', d: 'd' };
  const s = Math.max(0, Math.floor(ms / 1000));
  if (s < 60) return `${s}${NNBSP}${u.s}`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}${NNBSP}${u.m}`;
  const h = Math.floor(m / 60);
  if (h < 48) return `${h}${NNBSP}${u.h}${m % 60 ? ` ${m % 60}${NNBSP}${u.m}` : ''}`;
  const d = Math.floor(h / 24);
  return `${d}${NNBSP}${u.d}${h % 24 ? ` ${h % 24}${NNBSP}${u.h}` : ''}`;
}

export function fmtAgo(s: string | null | undefined, now = Date.now()): string {
  const d = parseDate(s);
  if (!d) return t('na');
  return t('ago', { x: fmtDuration(now - d.getTime()) });
}

export function since(s: string | null | undefined, now = Date.now()): string | null {
  const d = parseDate(s);
  return d ? fmtDuration(now - d.getTime()) : null;
}
