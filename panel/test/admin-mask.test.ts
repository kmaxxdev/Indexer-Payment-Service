// The admin mask on the panel's side: config validation, the base path written into index.html, the
// session cookie scoped to /<mask>/. The edge's side (routes, decoy, real Caddy) is in edge-v2.test.ts.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { randomBytes } from 'node:crypto';
import { withBase } from '../src/server/api.ts';
import { ConfigError, loadConfig, parseMaskDecoy, parsePanelMask } from '../src/server/config.ts';
import { INTERNAL_TOKEN, login, makePanel } from './helpers.ts';

const MASK = 'Adm1n_mask-0f3c9a';
const baseEnv = () => ({ HUB_MASTER_KEY: randomBytes(32).toString('hex'), HUB_INTERNAL_TOKEN: INTERNAL_TOKEN });

test('HUB_PANEL_MASK: one path segment of 8-64 [A-Za-z0-9_-], not a reserved prefix; empty = no mask', () => {
  assert.equal(parsePanelMask(undefined), null);
  assert.equal(parsePanelMask('  '), null);
  assert.equal(parsePanelMask(` ${MASK} `), MASK);
  assert.equal(parsePanelMask('a'.repeat(64)), 'a'.repeat(64));
  for (const bad of ['short', 'a'.repeat(65), `/${MASK}`, `${MASK}/`, 'abc/defgh', 'abc defgh', 'abc.defgh', 'abc%2Fdefg', 'маска-панели', '../../etc'])
    assert.throws(() => parsePanelMask(bad), ConfigError, bad);
  assert.throws(() => loadConfig({ ...baseEnv(), HUB_PANEL_MASK: 'x/y/zzzzzz' }), /HUB_PANEL_MASK must be one path segment/);
  assert.equal(loadConfig({ ...baseEnv(), HUB_PANEL_MASK: MASK }).panelMask, MASK);
  assert.equal(loadConfig(baseEnv()).panelMask, null);
});

test('HUB_MASK_DECOY: 503 (default) or 404', () => {
  assert.equal(parseMaskDecoy(undefined), 503);
  assert.equal(parseMaskDecoy(''), 503);
  assert.equal(parseMaskDecoy('503'), 503);
  assert.equal(parseMaskDecoy(' 404 '), 404);
  for (const bad of ['500', '200', 'traefik']) assert.throws(() => parseMaskDecoy(bad), ConfigError, bad);
  assert.equal(loadConfig({ ...baseEnv(), HUB_MASK_DECOY: '404' }).maskDecoy, 404);
});

test('an invalid mask refuses to start (exit 2, a clear error, the value never logged)', () => {
  const dir = mkdtempSync(path.join(tmpdir(), 'hub-mask-'));
  try {
    const main = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '..', 'src', 'server', 'main.ts');
    const r = spawnSync(process.execPath, ['--disable-warning=ExperimentalWarning', main], {
      env: { PATH: process.env.PATH, ...baseEnv(), HUB_DB_PATH: path.join(dir, 'hub.db'), HUB_PANEL_MASK: 'secret/part', HUB_PORT: '1', HUB_INTERNAL_PORT: '2' },
      encoding: 'utf8',
      timeout: 30_000,
    });
    assert.equal(r.status, 2, r.stderr + r.stdout);
    const out = r.stderr + r.stdout;
    assert.match(out, /HUB_PANEL_MASK must be one path segment/);
    assert.ok(!out.includes('secret/part'));
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('withBase: replaces the <base> of the build, or adds one to <head>', () => {
  const built = '<!doctype html>\n<html><head>\n<meta charset="utf-8" />\n<base href="/" />\n<script type="module" src="./assets/index-x.js"></script></head></html>';
  const out = withBase(built, `/${MASK}/`);
  assert.ok(out.includes(`<base href="/${MASK}/" />`));
  assert.equal(out.match(/<base/g)!.length, 1);
  assert.ok(out.includes('src="./assets/index-x.js"'));
  assert.equal(withBase(built, '/'), built.replace('<base href="/" />', '<base href="/" />'));
  assert.match(withBase('<html><head lang="en"><title>x</title></head></html>', '/m/'), /<head lang="en">\n {4}<base href="\/m\/" \/>/);
  // never anything but a path in the attribute
  assert.ok(withBase(built, '/a"><script>x</script>/').includes('<base href="/ascriptx/script/" />'));
});

function webDir(): string {
  const dir = mkdtempSync(path.join(tmpdir(), 'hub-web-'));
  mkdirSync(path.join(dir, 'assets'));
  writeFileSync(
    path.join(dir, 'index.html'),
    '<!doctype html><html><head><base href="/" /><script type="module" crossorigin src="./assets/index-abc.js"></script></head><body><div id="root"></div></body></html>',
  );
  writeFileSync(path.join(dir, 'assets', 'index-abc.js'), 'console.log(1)');
  return dir;
}

test('index.html carries the base path (every SPA path and /index.html), assets are served as built, CSP allows a same-origin <base>', async () => {
  const dir = webDir();
  try {
    for (const [mask, base] of [
      [MASK, `/${MASK}/`],
      ['', '/'],
    ] as const) {
      const p = makePanel({ HUB_WEB_DIR: dir, HUB_PANEL_MASK: mask });
      for (const u of ['/', '/projects/zenith', '/login?next=%2Froutes', '/index.html']) {
        const r = await p.app.request(u);
        assert.equal(r.status, 200, u);
        assert.equal(r.headers.get('content-type'), 'text/html; charset=utf-8');
        assert.equal(r.headers.get('cache-control'), 'no-cache');
        assert.match(r.headers.get('content-security-policy')!, /base-uri 'self'/);
        const html = await r.text();
        assert.ok(html.includes(`<base href="${base}" />`), `${u}: ${html}`);
        assert.ok(html.includes('src="./assets/index-abc.js"'));
      }
      const js = await p.app.request('/assets/index-abc.js');
      assert.equal(js.status, 200);
      assert.equal(await js.text(), 'console.log(1)');
      assert.match(js.headers.get('cache-control')!, /immutable/);
      assert.equal((await p.app.request('/assets/missing.js')).status, 404);
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('session cookie: __Secure- and Path=/<mask>/ under the mask (never sent to /v1, /hooks, /node), __Host- and Path=/ without', async () => {
  const p = makePanel({ HUB_PANEL_MASK: MASK });
  const pw = await p.users.add('admin');
  const s = await login(p.app, 'admin', pw);
  const sc = s.res.headers.get('set-cookie')!;
  assert.match(sc, /^__Secure-hub_session=/);
  assert.match(sc, new RegExp(`Path=/${MASK}/(;|$)`));
  assert.match(sc, /Secure/);
  assert.match(sc, /HttpOnly/);
  assert.match(sc, /SameSite=Strict/);
  assert.ok(!/Domain=/i.test(sc));
  // the panel itself sees the stripped paths (the edge removes /<mask>)
  assert.equal((await s.call('GET', '/api/me')).status, 200);
  const out = await s.call('POST', '/api/logout');
  assert.equal(out.status, 204);
  assert.match(out.headers.get('set-cookie')!, new RegExp(`^__Secure-hub_session=; Max-Age=0; Path=/${MASK}/`));
  assert.equal((await s.call('GET', '/api/me')).status, 401);

  const plain = makePanel();
  const s2 = await login(plain.app, 'admin', await plain.users.add('admin'));
  const sc2 = s2.res.headers.get('set-cookie')!;
  assert.match(sc2, /^__Host-hub_session=/);
  assert.match(sc2, /Path=\/(;|$)/);

  // HUB_INSECURE_COOKIE=1 keeps the plain name, still scoped to the mask
  const insecure = makePanel({ HUB_PANEL_MASK: MASK, HUB_INSECURE_COOKIE: '1' });
  const s3 = await login(insecure.app, 'admin', await insecure.users.add('admin'));
  const sc3 = s3.res.headers.get('set-cookie')!;
  assert.match(sc3, /^hub_session=/);
  assert.match(sc3, new RegExp(`Path=/${MASK}/`));
  assert.doesNotMatch(sc3, /Secure/);
});
