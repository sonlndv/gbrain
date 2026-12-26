/**
 * #5312 (wave 14 P4.10): the archive layer's backup → restore round trip on
 * the host it runs on, including the `windows-latest` row of test.yml.
 *
 * `writeBackupArchive` publishes with link(2) and then flushes the output's
 * PARENT DIRECTORY, the site that raised EPERM on Windows before it went
 * through `flushDirectory`'s win32 guard; `readBackupArchive` and
 * `extractPgliteDump` must give back every byte and every EMPTY directory
 * (a PGLite cluster carries ~18 of them; a file-only copy loses them and the
 * restored store fails to initialise with a message that reads like
 * corruption). The PGLite `dumpDataDir` step itself is not exercised here:
 * its Windows ENOENT (#5312, defect 2) is still open and this file makes no
 * claim about it.
 */
import { afterAll, beforeAll, expect, test } from 'bun:test';
import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, realpathSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { extractPgliteDump, hashFile, readBackupArchive, readBackupManifest, writeBackupArchive } from '../src/core/backup/archive.ts';

const blockSize = 1024 * 1024;

let temporary: string;
// realpath: on macOS tmpdir() sits under /var, a symlink the archive root refuses.
beforeAll(() => { temporary = realpathSync(mkdtempSync(join(tmpdir(), 'gbrain-5312-'))); });
afterAll(() => { rmSync(temporary, { recursive: true, force: true }); });

/** One ustar entry the way PGLite's dumpDataDir writes them: /-prefixed, typeflag 0 or 5. */
function ustar(path: string, body: Buffer | null): Buffer {
  const header = Buffer.alloc(512);
  header.write(`/${path}${body === null ? '/' : ''}`, 0, 100, 'utf8');
  header.write(body === null ? '0000755\0' : '0000644\0', 100, 8, 'utf8');
  header.write('0000000\0', 108, 8, 'utf8');
  header.write('0000000\0', 116, 8, 'utf8');
  header.write(`${(body?.length ?? 0).toString(8).padStart(11, '0')}\0`, 124, 12, 'utf8');
  header.write('00000000000\0', 136, 12, 'utf8');
  header.write('        ', 148, 8, 'utf8');
  header[156] = body === null ? 53 : 48;
  header.write('ustar\0', 257, 6, 'utf8');
  header.write('00', 263, 2, 'utf8');
  const sum = header.reduce((n, byte) => n + byte, 0);
  header.write(`${sum.toString(8).padStart(6, '0')}\0 `, 148, 8, 'utf8');
  if (body === null) return header;
  const padded = Buffer.alloc(Math.ceil(body.length / 512) * 512);
  body.copy(padded);
  return Buffer.concat([header, padded]);
}

test('writeBackupArchive publishes next to its parent flush and readBackupArchive returns every byte', async () => {
  const source = join(temporary, 'source'); mkdirSync(join(source, 'memory', 'nested'), { recursive: true });
  const bytes = Buffer.from([0, 1, 2, 255, 128, 10, 13, 26]);
  const large = Buffer.alloc(2 * blockSize + 37, 0x5a);
  large.fill(0xa5, blockSize, 2 * blockSize);
  large.fill(0x3c, 2 * blockSize);
  writeFileSync(join(source, 'memory', 'large.bin'), large);
  writeFileSync(join(source, 'memory', 'nested', 'note.md'), '# nested\n\nbody\n');
  writeFileSync(join(source, 'memory', 'bytes.bin'), bytes);
  writeFileSync(join(source, 'empty.txt'), '');
  const output = join(temporary, 'out', 'brain.gbrain-backup'); mkdirSync(join(temporary, 'out'));
  const manifest = await writeBackupArchive(output, { kind: 'test' }, [
    { path: 'files/memory/large.bin', file: join(source, 'memory', 'large.bin') },
    { path: 'files/memory/nested/note.md', file: join(source, 'memory', 'nested', 'note.md') },
    { path: 'files/memory/bytes.bin', file: join(source, 'memory', 'bytes.bin') },
    { path: 'files/empty.txt', file: join(source, 'empty.txt') },
  ]);
  expect(manifest.entries.map(e => e.path)).toEqual(['files/memory/large.bin', 'files/memory/nested/note.md', 'files/memory/bytes.bin', 'files/empty.txt']);
  expect(readdirSync(join(temporary, 'out'))).toEqual(['brain.gbrain-backup']);
  expect(statSync(output).size).toBeGreaterThan(0);

  const restored = join(temporary, 'restored'); mkdirSync(restored);
  expect(readBackupArchive(output, restored)).toEqual(manifest);
  expect(readFileSync(join(restored, 'files', 'memory', 'large.bin')).equals(large)).toBe(true);
  expect(readFileSync(join(restored, 'files', 'memory', 'nested', 'note.md'), 'utf8')).toBe('# nested\n\nbody\n');
  expect(readFileSync(join(restored, 'files', 'memory', 'bytes.bin'))).toEqual(bytes);
  expect(readFileSync(join(restored, 'files', 'empty.txt'))).toEqual(Buffer.alloc(0));
});

test.each([0, 5, 64 * 1024, blockSize + 1])('hashFile includes every byte of a %i-byte file', size => {
  const path = join(temporary, `hash-${size}`);
  const contents = Buffer.alloc(size, 0xeb);
  if (size) contents[size - 1] = 0x1a;
  writeFileSync(path, contents);
  expect(hashFile(path)).toEqual({ size, sha256: createHash('sha256').update(contents).digest('hex') });
});

test('readBackupManifest rejects a short length header', () => {
  const archive = join(temporary, 'short-header.backup');
  writeFileSync(archive, Buffer.from('GBRAIN-BACKUP-1\n\0\0'));
  expect(() => readBackupManifest(archive)).toThrow('Truncated backup archive.');
});

test('writeBackupArchive does not publish when the expected file digest is stale', async () => {
  const source = join(temporary, 'stale-digest.bin');
  const output = join(temporary, 'stale-digest-output'); mkdirSync(output);
  const original = Buffer.from('original');
  writeFileSync(source, 'modified');
  await expect(writeBackupArchive(join(output, 'archive.backup'), {}, [{
    path: 'data.bin',
    file: source,
    expected: { size: original.length, sha256: createHash('sha256').update(original).digest('hex') },
  }])).rejects.toThrow('A file changed after the database snapshot');
  expect(readdirSync(output)).toEqual([]);
});

test.each(['corrupt', 'truncated'] as const)('readBackupArchive rejects a %s final payload block', async damage => {
  const source = join(temporary, `${damage}.bin`);
  const archive = join(temporary, `${damage}.backup`);
  writeFileSync(source, Buffer.alloc(blockSize + 19, 0xb6));
  await writeBackupArchive(archive, {}, [{ path: 'data.bin', file: source }]);
  const encoded = readFileSync(archive);
  encoded[encoded.length - 1] ^= 0xff;
  writeFileSync(archive, damage === 'truncated' ? encoded.subarray(0, -1) : encoded);
  const destination = join(temporary, `restore-${damage}`);
  mkdirSync(destination);
  expect(() => readBackupArchive(archive, destination)).toThrow(
    damage === 'truncated' ? 'Backup length does not match its inventory.' : 'Backup checksum mismatch: data.bin',
  );
});

test('extractPgliteDump restores the cluster tree, empty directories included', () => {
  const emptyDirectories = ['pg_tblspc', 'pg_wal/archive_status', 'pg_notify', 'pg_stat_tmp', 'pg_snapshots'];
  const relation = Buffer.alloc(blockSize + 17, 0xc1);
  relation.fill(0x27, blockSize);
  const tar = Buffer.concat([
    ustar('PG_VERSION', Buffer.from('16\n')),
    ustar('global', null),
    ustar('global/pg_control', Buffer.alloc(8192, 7)),
    ustar('base', null),
    ustar('base/1', null),
    ustar('base/1/1234', relation),
    ustar('base/1/5678', Buffer.from('small relation')),
    ustar('pg_wal', null),
    ...emptyDirectories.map(d => ustar(d, null)),
    ustar('postmaster.pid', Buffer.from('-42\n/pglite/data\n')),
    Buffer.alloc(blockSize + 1024), // More than one scratch block of zero terminator/padding.
  ]);
  const file = join(temporary, 'database.tar'); writeFileSync(file, tar);
  const cluster = join(temporary, 'cluster'); mkdirSync(cluster);
  extractPgliteDump(file, cluster);
  for (const directory of emptyDirectories) expect(readdirSync(join(cluster, directory))).toEqual([]);
  expect(readFileSync(join(cluster, 'PG_VERSION'), 'utf8')).toBe('16\n');
  expect(readFileSync(join(cluster, 'global', 'pg_control'))).toEqual(Buffer.alloc(8192, 7));
  expect(readFileSync(join(cluster, 'base', '1', '1234')).equals(relation)).toBe(true);
  expect(readFileSync(join(cluster, 'base', '1', '5678'), 'utf8')).toBe('small relation');
  expect(readdirSync(cluster)).not.toContain('postmaster.pid');
});

test('extractPgliteDump rejects nonzero data in the last block after the tar terminator', () => {
  const padding = Buffer.alloc(blockSize + 2);
  padding[padding.length - 1] = 0x01;
  const file = join(temporary, 'trailing-data.tar');
  writeFileSync(file, Buffer.concat([
    ustar('PG_VERSION', Buffer.from('16\n')),
    ustar('global/pg_control', Buffer.alloc(16, 0xa1)),
    Buffer.alloc(512),
    padding,
  ]));
  const cluster = join(temporary, 'trailing-data-cluster'); mkdirSync(cluster);
  expect(() => extractPgliteDump(file, cluster)).toThrow('Data after the PGLite tar terminator.');
});
