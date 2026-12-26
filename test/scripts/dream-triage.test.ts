import { expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { summarizeDream } from '../../scripts/dream-triage.ts';

const report = {
  schema_version: '1', timestamp: '2026-06-01T03:00:00Z', status: 'partial', duration_ms: 4356,
  brain_dir: '/private/brain', totals: { pages_embedded: 23, pages_extracted: 0 },
  phases: [
    { phase: 'embed', status: 'ok', summary: 'private page', details: { input: 'private input' } },
    { phase: 'lint', status: 'warn', details: { issues: 4, fixed: 2, slugs: ['private-slug'] } },
    { phase: 'extract', status: 'fail', error: { message: 'private message' }, details: { staleRemaining: 5 } },
    { phase: 'patterns', status: 'skipped', details: { reason: 'disabled' } },
    { phase: 'sync', status: 'skipped', details: { reason: 'disabled' } },
  ],
};

test('keeps partial failures, backlog, skip reasons and totals without copying report text', () => {
  const result = summarizeDream(report);
  expect(result).toMatchObject({ status: 'partial', duration_ms: 4356, totals: { pages_embedded: 23 },
    ok: ['embed'], warn: ['lint'], fail: ['extract'], skipped: { disabled: 2 },
    counts: { lint: { issues: 4, fixed: 2 }, extract: { staleRemaining: 5 } } });
  expect(JSON.stringify(result)).not.toContain('private');
});

test('dry-run totals are estimates, not completed embeddings', () => {
  const result = summarizeDream({ ...report, status: 'ok', phases: [
    { phase: 'embed', status: 'ok', details: { dryRun: true, embedded: 0, would_embed: 23 } },
  ] });
  expect(result).toMatchObject({ dry_run: true, projected_totals: { pages_embedded: 23 } });
  expect(result.totals).toBeUndefined();
});

test('a warning cannot be summarized as a successful run', () => {
  for (const status of ['ok', 'clean']) {
    expect(() => summarizeDream({ ...report, status, phases: [report.phases[1]] })).toThrow('Invalid dream phase');
  }
});

test('a skipped cycle is distinct from a malformed or duplicate phase list', () => {
  expect(summarizeDream({ ...report, status: 'skipped', reason: 'cycle_already_running', phases: [] }))
    .toMatchObject({ status: 'skipped', reason: 'cycle_already_running' });
  for (const phases of [[], [report.phases[0], report.phases[0]], [{ phase: 'lint', status: 'unknown' }]]) {
    expect(() => summarizeDream({ ...report, status: 'ok', phases })).toThrow();
  }
  expect(() => summarizeDream({ ...report, schema_version: '2' })).toThrow();
});

test('one missing or unreadable report does not hide a later failure or echo a path', () => {
  const root = mkdtempSync(join(tmpdir(), 'private-'));
  try {
    const paths = ['missing', 'broken', 'valid'].map(name => join(root, name));
    writeFileSync(paths[1], '{private'); writeFileSync(paths[2], JSON.stringify(report));
    const child = Bun.spawnSync([process.execPath, '--no-env-file', join(import.meta.dir, '../../scripts/dream-triage.ts'), ...paths]);
    expect(child.exitCode).toBe(2);
    expect(child.stdout.toString() + child.stderr.toString()).not.toContain('private');
    expect(child.stdout.toString().trim().split('\n').map(line => JSON.parse(line))).toMatchObject([
      { input: 1, status: 'invalid' }, { input: 2, status: 'invalid' }, { input: 3, status: 'partial', fail: ['extract'] },
    ]);
  } finally { rmSync(root, { recursive: true, force: true }); }
});
