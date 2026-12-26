import { afterEach, beforeEach, expect, test } from 'bun:test';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, symlinkSync, truncateSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { BACKUP_ARCHIVE_MAX_BYTES, extractPgliteDump, writeNodeFsDump } from '../src/core/backup/archive.ts';

const linux = process.platform === 'linux' && existsSync('/proc/self/fd');
let root: string, db: string, tar: string;
beforeEach(() => {
  root = mkdtempSync(join(tmpdir(), 'cluster-'));
  db = join(root, 'data'); tar = join(root, 'database.tar');
  mkdirSync(join(db, 'global'), { recursive: true });
  writeFileSync(join(db, 'global/pg_control'), 'control');
  writeFileSync(join(db, 'PG_VERSION'), '17');
});
afterEach(() => rmSync(root, { recursive: true, force: true }));

test.if(linux)('round-trips UTF-8 prefix paths, empty directories and a partial last block without exporting the lease', () => {
  const prefix = 'é'.repeat(48);
  mkdirSync(join(db, prefix, 'empty'), { recursive: true });
  mkdirSync(join(db, '.gbrain-lock'));
  writeFileSync(join(db, '.gbrain-lock/lock'), 'not database state');
  const bytes = Buffer.alloc(1024 * 1024 + 13, 0xa3);
  bytes[bytes.length - 1] = 0x31;
  writeFileSync(join(db, prefix, 'data'), bytes);
  writeFileSync(join(db, 'zero'), '');
  writeNodeFsDump(db, tar);
  expect(statSync(tar).mode & 0o777).toBe(0o600);
  const into = join(root, 'restored'); mkdirSync(into);
  extractPgliteDump(tar, into);
  expect(readFileSync(join(into, prefix, 'data'))).toEqual(bytes);
  expect(readdirSync(join(into, prefix, 'empty'))).toEqual([]);
  expect(statSync(join(into, 'zero')).size).toBe(0);
  expect(existsSync(join(into, '.gbrain-lock'))).toBe(false);
});

test.if(linux)('never follows nested links or writes through an existing target', () => {
  const outside = join(root, 'outside'); writeFileSync(outside, 'private');
  symlinkSync(outside, join(db, 'global/redirect'));
  expect(() => writeNodeFsDump(db, tar)).toThrow('non-regular');
  expect(() => writeNodeFsDump(db, outside)).toThrow();
  expect(readFileSync(outside, 'utf8')).toBe('private');
});

test.if(linux)('rejects unsupported names rather than truncating or exporting a nonportable archive', () => {
  writeFileSync(join(db, 'é'.repeat(51)), 'a');
  expect(() => writeNodeFsDump(db, tar)).toThrow('ustar');
  writeFileSync(join(db, 'pg_version'), 'ambiguous');
  rmSync(join(db, 'é'.repeat(51)));
  expect(() => writeNodeFsDump(db, join(root, 'other.tar'))).toThrow('conflicting');
});

test.if(linux)('a sparse file exceeding the remaining payload budget fails before it is copied', () => {
  truncateSync(join(db, 'global/pg_control'), BACKUP_ARCHIVE_MAX_BYTES);
  expect(() => writeNodeFsDump(db, tar)).toThrow('limit');
  expect(statSync(tar).size).toBeLessThan(4096);
});
