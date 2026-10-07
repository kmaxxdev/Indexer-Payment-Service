// IP / CIDR helpers.

import { BlockList, isIP } from 'node:net';

export const DEFAULT_TRUSTED_PROXIES = ['10.0.0.0/8', '172.16.0.0/12', '192.168.0.0/16', '127.0.0.0/8', 'fc00::/7', '::1/128'];

/** "::ffff:1.2.3.4" → "1.2.3.4"; "[::1]" → "::1"; lowercased. */
export function normIp(ip: string): string {
  return ip.trim().replace(/^\[|\]$/g, '').replace(/^::ffff:(?=\d+\.\d+\.\d+\.\d+$)/i, '').toLowerCase();
}

export function validCidr(s: string): boolean {
  const [ip, bits, ...rest] = s.split('/');
  if (rest.length || !ip) return false;
  const v = isIP(ip);
  if (!v) return false;
  if (bits === undefined) return true;
  if (!/^\d{1,3}$/.test(bits)) return false;
  return Number(bits) <= (v === 4 ? 32 : 128);
}

/** A matcher over CIDRs / single addresses. Invalid entries are ignored. */
export function cidrSet(list: string[]): (ip: string) => boolean {
  const bl = new BlockList();
  for (const c of list) {
    if (!validCidr(c)) continue;
    const [ip, bits] = c.split('/') as [string, string | undefined];
    const fam = isIP(ip) === 4 ? 'ipv4' : 'ipv6';
    if (bits === undefined) bl.addAddress(ip, fam);
    else bl.addSubnet(ip, Number(bits), fam);
  }
  return (raw: string) => {
    const ip = normIp(raw);
    const v = isIP(ip);
    if (!v) return false;
    return bl.check(ip, v === 4 ? 'ipv4' : 'ipv6');
  };
}

export function parseCidrList(raw: string | undefined, def: string[]): string[] {
  if (!raw?.trim()) return def;
  const list = raw.split(/[\s,]+/).filter(Boolean);
  const bad = list.filter((c) => !validCidr(c));
  if (bad.length) throw new Error(`not an IP or CIDR: ${bad.join(', ')}`);
  return list;
}

/** Rate-limit bucket of an address: IPv4 as is, IPv6 by its /64. */
export function ipBucket(raw: string): string {
  const ip = normIp(raw);
  if (isIP(ip) !== 6) return ip;
  // expand to 8 groups, keep the first 4
  const [head, tail] = ip.includes('::') ? (ip.split('::') as [string, string]) : [ip, ''];
  const h = head ? head.split(':') : [];
  const t = tail ? tail.split(':') : [];
  if (t.some((g) => g.includes('.')) || h.some((g) => g.includes('.'))) return ip; // embedded v4: leave as is
  const groups = [...h, ...Array(8 - h.length - t.length).fill('0'), ...t].map((g) => g.replace(/^0+(?=.)/, ''));
  return `${groups.slice(0, 4).join(':')}::/64`;
}
