import { test } from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { decrypt, encrypt, generatePassword, hashPassword, safeEqual, verifyPassword } from '../src/server/crypto.ts';
import { parseMasterKey } from '../src/server/config.ts';

const key = randomBytes(32);

test('AES-GCM round trip, v1 format, random IV per value', () => {
  const a = encrypt(key, 'secret value ✓');
  const b = encrypt(key, 'secret value ✓');
  assert.match(a, /^v1:[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]*$/);
  assert.notEqual(a, b);
  assert.equal(Buffer.from(a.split(':')[1]!, 'base64').length, 12);
  assert.equal(decrypt(key, a), 'secret value ✓');
  assert.equal(decrypt(key, encrypt(key, '')), '');
});

test('tampered ciphertext or a wrong key is refused', () => {
  const v = encrypt(key, 'hello');
  const parts = v.split(':');
  const ct = Buffer.from(parts[3]!, 'base64');
  ct[0]! ^= 1;
  assert.throws(() => decrypt(key, [parts[0], parts[1], parts[2], ct.toString('base64')].join(':')));
  assert.throws(() => decrypt(randomBytes(32), v));
  assert.throws(() => decrypt(key, 'v2:a:b:c'));
});

test('scrypt hash format and verification', async () => {
  const h = await hashPassword('correct horse');
  assert.match(h, /^scrypt\$32768\$8\$1\$[^$]+\$[^$]+$/);
  assert.equal(await verifyPassword('correct horse', h), true);
  assert.equal(await verifyPassword('wrong', h), false);
  assert.equal(await verifyPassword('x', 'garbage'), false);
});

test('generated passwords are 24 characters', () => {
  const p = generatePassword();
  assert.equal(p.length, 24);
  assert.notEqual(p, generatePassword());
});

test('safeEqual', () => {
  assert.equal(safeEqual('abc', 'abc'), true);
  assert.equal(safeEqual('abc', 'abd'), false);
  assert.equal(safeEqual('abc', 'abcd'), false);
});

test('master key must be 64 hex chars', () => {
  assert.equal(parseMasterKey('ab'.repeat(32)).length, 32);
  assert.throws(() => parseMasterKey(undefined));
  assert.throws(() => parseMasterKey('ab'.repeat(31)));
  assert.throws(() => parseMasterKey('zz'.repeat(32)));
});
