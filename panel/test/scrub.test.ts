import { test } from 'node:test';
import assert from 'node:assert/strict';
import { scrub } from '../src/server/dragonfly.ts';
import { likePattern, scrubDbError } from '../src/server/projectdb.ts';

test('Dragonfly errors: passwords and URL credentials removed', () => {
  assert.equal(scrub("ERR Error in ACL SETUSER modifier '>s3cret-pw'", 's3cret-pw'), "ERR Error in ACL SETUSER modifier '>••••'");
  assert.equal(scrub('connect to redis://default:adm1n@dragonfly:6379 failed'), 'connect to redis://default:••••@dragonfly:6379 failed');
  assert.equal(scrub('x', null, undefined, ''), 'x');
});

test('Postgres errors: the URL, its password (also URL-encoded) and any other postgres URL removed', () => {
  const url = 'postgres://ro:p%40ss-w0rd@db.internal:5432/pay';
  assert.equal(scrubDbError(`failed ${url} with p@ss-w0rd and p%40ss-w0rd`, url), 'failed <database url> with •••• and ••••');
  assert.equal(scrubDbError('see postgresql://a:b@c/d now', null), 'see <database url> now');
  assert.equal(likePattern('a%b_c\\d'), '%a\\%b\\_c\\\\d%');
});
