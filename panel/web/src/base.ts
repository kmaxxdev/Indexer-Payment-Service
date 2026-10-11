// The panel's base path at runtime. The server writes it into index.html as <base href> ("/<mask>/" under
// the admin mask, else "/"), so one build works under any mask: assets are referenced relatively (vite
// `base: './'`), and the router and every API call take their base from here.

function readBase(): string {
  const href = typeof document !== 'undefined' ? document.querySelector('base')?.getAttribute('href') : null;
  // only a same-origin path; anything else falls back to the root
  if (!href || !href.startsWith('/') || href.startsWith('//')) return '/';
  return href.endsWith('/') ? href : `${href}/`;
}

/** "/" or "/<mask>/". */
export const BASE = readBase();

/** The router's base: "" at the root, "/<mask>" under a mask. */
export const ROUTER_BASE = BASE.slice(0, -1);

/** /api/<path> under the base. */
export function apiUrl(path: string): string {
  return `${BASE}api${path}`;
}

/** A router pathname (which includes the base) as an app path ("/<mask>/projects" → "/projects"). */
export function appPath(pathname: string): string {
  if (!ROUTER_BASE) return pathname;
  if (pathname === ROUTER_BASE) return '/';
  return pathname.startsWith(`${ROUTER_BASE}/`) ? pathname.slice(ROUTER_BASE.length) : pathname;
}
