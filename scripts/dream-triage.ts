#!/usr/bin/env bun
/**
 * First pass for an agent reviewing saved `gbrain dream --json` receipts:
 *   bun scripts/dream-triage.ts run/{dream,source.dream,questions}.json
 * One JSON line per input in argument order. Inspect the original for warnings,
 * failures and unexpected skips. Does not open a brain, run a cycle or certify
 * freshness, completeness of the requested phase set, or the native exit code.
 * Exit 0 means parsed (even for a failed cycle); 2 means usage/invalid input.
 */
import { readFileSync } from 'node:fs';
import type { CycleReport } from '../src/core/cycle.ts';

const counters = ['issues', 'fixed', 'pages_scanned', 'staleRemaining', 'stale_pages_drained',
  'pages_processed', 'factsInserted', 'pagesFailed', 'failed', 'refreshed', 'candidates',
  'blocked', 'in_progress', 'conflicts'];
const totals = ['pages_extracted', 'pages_embedded', 'orphans_found'];
function counts(data: Record<string, unknown>, keys: string[]) {
  return Object.fromEntries(keys.filter(key => Number.isSafeInteger(data[key]) && data[key] !== 0).map(key => [key, data[key]]));
}
function reason(value: unknown) {
  return typeof value === 'string' && /^[a-z][a-z0-9_-]{0,63}$/.test(value) ? value : 'other';
}

export function summarizeDream(report: unknown) {
  const r = report as CycleReport;
  if (r?.schema_version !== '1' || !['ok', 'clean', 'partial', 'skipped', 'failed'].includes(r.status)
    || typeof r.timestamp !== 'string' || !Number.isFinite(Date.parse(r.timestamp)) || !Number.isFinite(r.duration_ms)
    || !r.totals || typeof r.totals !== 'object' || Array.isArray(r.totals)
    || !Array.isArray(r.phases) || (!r.phases.length && ['ok', 'clean'].includes(r.status))) {
    throw new Error('Invalid dream report');
  }
  const phases = { ok: [] as string[], warn: [] as string[], fail: [] as string[] };
  const skipped = new Map<string, number>();
  const seen = new Set<string>();
  let dryRun = false;
  const details: Record<string, Record<string, unknown>> = Object.create(null);
  for (const { phase, status, details: data } of r.phases) {
    if (typeof phase !== 'string' || !/^[a-z][a-z0-9_-]{0,63}$/.test(phase) || seen.has(phase)
      || !['ok', 'warn', 'fail', 'skipped'].includes(status)
      || ((status === 'fail' || status === 'warn') && ['ok', 'clean'].includes(r.status))) {
      throw new Error('Invalid dream phase');
    }
    seen.add(phase);
    if (data?.dryRun === true) dryRun = true;
    if (status === 'skipped') {
      const key = reason(data?.reason);
      skipped.set(key, (skipped.get(key) ?? 0) + 1);
      if (phase === 'patterns') details[phase] = { reason: key };
    } else {
      phases[status].push(phase);
      const nonzero = counts(data ?? {}, counters);
      if (Object.keys(nonzero).length) details[phase] = nonzero;
    }
  }
  return {
    timestamp: new Date(r.timestamp).toISOString(), status: r.status, duration_ms: r.duration_ms,
    reason: r.reason ? reason(r.reason) : undefined,
    ...(dryRun ? { dry_run: true, projected_totals: counts(r.totals, totals) } : { totals: counts(r.totals, totals) }),
    ok: phases.ok, warn: phases.warn.length ? phases.warn : undefined, fail: phases.fail.length ? phases.fail : undefined,
    skipped: skipped.size ? Object.fromEntries(skipped) : undefined, counts: details,
  };
}

if (import.meta.main) {
  const files = process.argv.slice(2);
  if (!files.length) {
    console.error('Usage: bun scripts/dream-triage.ts <dream.json> [...]');
    process.exitCode = 2;
  }
  for (const [i, file] of files.entries()) {
    try {
      const summary = summarizeDream(JSON.parse(readFileSync(file, 'utf8')));
      console.log(JSON.stringify({ input: i + 1, ...summary }));
    } catch {
      console.log(JSON.stringify({ input: i + 1, status: 'invalid' }));
      process.exitCode = 2;
    }
  }
}
