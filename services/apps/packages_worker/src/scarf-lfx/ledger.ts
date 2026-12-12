import { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'

import { DiscoveredRun, ImportResult, LedgerRun, LfxTable } from './types'

const PARTITION_LOCK_KEY = 'scarf_lfx_import_ledger:partitions'
const CLAIM_LOCK_KEY = 'scarf_lfx_import_ledger:claim'

export function partitionName(day: string): string {
  return `scarf_lfx_import_ledger_p${day.replace(/-/g, '')}`
}

function nextDay(day: string): string {
  const d = new Date(`${day}T00:00:00Z`)
  d.setUTCDate(d.getUTCDate() + 1)
  return d.toISOString().slice(0, 10)
}

export async function ensureDayPartitions(qx: QueryExecutor, days: string[]): Promise<void> {
  const unique = [...new Set(days)].sort()
  if (unique.length === 0) return

  await qx.tx(async (tx) => {
    await tx.selectOne('SELECT pg_advisory_xact_lock(hashtext($(key)))', {
      key: PARTITION_LOCK_KEY,
    })
    for (const day of unique) {
      await tx.result(
        `CREATE TABLE IF NOT EXISTS $(partition:name) PARTITION OF scarf_lfx_import_ledger
         FOR VALUES FROM ($(from)) TO ($(to))`,
        { partition: partitionName(day), from: day, to: nextDay(day) },
      )
    }
  })
}

export async function insertDiscoveredRuns(
  qx: QueryExecutor,
  runs: DiscoveredRun[],
): Promise<number> {
  let inserted = 0
  for (const run of runs) {
    inserted += await qx.result(
      `INSERT INTO scarf_lfx_import_ledger (
         day, table_name, export_id, status, data_uri, success_uri, rows, downloads_count,
         packages, format, source, job, export_duration_ms, exported_at
       ) VALUES (
         $(day), $(table), $(exportId), 'pending', $(dataUri), $(successUri), $(rows),
         $(downloadsCount), $(packages), $(format), $(source), $(job), $(exportDurationMs),
         $(exportedAt)
       )
       ON CONFLICT (day, table_name, export_id) DO NOTHING`,
      run,
    )
  }
  return inserted
}

export async function supersedeOlderPendingRuns(
  qx: QueryExecutor,
  days: string[],
): Promise<number> {
  if (days.length === 0) return 0
  return qx.result(
    `UPDATE scarf_lfx_import_ledger l
     SET status = 'superseded', superseded_by = newest.export_id, updated_at = NOW()
     FROM (
       SELECT day, table_name, max(export_id) AS export_id
       FROM scarf_lfx_import_ledger
       WHERE day = ANY($(days)::date[])
       GROUP BY day, table_name
     ) newest
     WHERE l.day = newest.day
       AND l.table_name = newest.table_name
       AND l.export_id < newest.export_id
       AND l.status IN ('pending', 'failed')`,
    { days },
  )
}

// The advisory lock serialises claims so two runs of one table and day are never imported at once.
export async function claimNextRun(
  qx: QueryExecutor,
  maxAttempts: number,
  leaseMinutes: number,
): Promise<LedgerRun | null> {
  return qx.tx(async (tx) => {
    await tx.selectOne('SELECT pg_advisory_xact_lock(hashtext($(key)))', { key: CLAIM_LOCK_KEY })
    const row = await tx.selectOneOrNone(
      `UPDATE scarf_lfx_import_ledger l
       SET status = 'claimed',
           processing_started_at = date_trunc('milliseconds', NOW()),
           attempts = l.attempts + 1,
           error = NULL,
           updated_at = NOW()
       FROM (
         SELECT c.day, c.table_name, c.export_id
         FROM scarf_lfx_import_ledger c
         WHERE (
             c.status = 'pending'
             OR (c.status = 'failed' AND c.attempts < $(maxAttempts) AND c.next_attempt_at <= NOW())
             OR (c.status IN ('claimed', 'importing')
                 AND c.processing_started_at < NOW() - $(leaseMinutes) * interval '1 minute')
           )
           AND NOT EXISTS (
             SELECT 1 FROM scarf_lfx_import_ledger n
             WHERE n.day = c.day AND n.table_name = c.table_name AND n.export_id > c.export_id
           )
           AND NOT EXISTS (
             SELECT 1 FROM scarf_lfx_import_ledger s
             WHERE s.day = c.day AND s.table_name = c.table_name AND s.export_id <> c.export_id
               AND s.status IN ('claimed', 'importing')
               AND s.processing_started_at >= NOW() - $(leaseMinutes) * interval '1 minute'
           )
         ORDER BY c.day, c.table_name
         LIMIT 1
         FOR UPDATE SKIP LOCKED
       ) picked
       WHERE l.day = picked.day AND l.table_name = picked.table_name
         AND l.export_id = picked.export_id
       RETURNING l.day::text AS day, l.table_name AS "table", l.export_id AS "exportId",
                 l.status, l.data_uri AS "dataUri", l.rows, l.downloads_count AS "downloadsCount",
                 l.packages, l.attempts, l.processing_started_at AS "processingStartedAt"`,
      { maxAttempts, leaseMinutes },
    )
    return row ? toLedgerRun(row) : null
  })
}

function toNumberOrNull(value: unknown): number | null {
  return value === null || value === undefined ? null : Number(value)
}

function toLedgerRun(row: Record<string, unknown>): LedgerRun {
  return {
    day: row.day as string,
    table: row.table as LfxTable,
    exportId: row.exportId as string,
    status: row.status as LedgerRun['status'],
    dataUri: row.dataUri as string,
    rows: Number(row.rows),
    downloadsCount: toNumberOrNull(row.downloadsCount),
    packages: toNumberOrNull(row.packages),
    attempts: Number(row.attempts),
    processingStartedAt: row.processingStartedAt as Date,
  }
}

const OWNED_BY_CLAIM = `day = $(day) AND table_name = $(table) AND export_id = $(exportId)
  AND status IN ('claimed', 'importing') AND processing_started_at = $(processingStartedAt)`

function claimParams(run: LedgerRun) {
  return {
    day: run.day,
    table: run.table,
    exportId: run.exportId,
    processingStartedAt: run.processingStartedAt,
  }
}

export async function markImporting(
  qx: QueryExecutor,
  run: LedgerRun,
  datasource: string,
  jobId: string,
): Promise<boolean> {
  const updated = await qx.result(
    `UPDATE scarf_lfx_import_ledger
     SET status = 'importing', tinybird_datasource = $(datasource), tinybird_job_id = $(jobId),
         updated_at = NOW()
     WHERE ${OWNED_BY_CLAIM}`,
    { ...claimParams(run), datasource, jobId },
  )
  return updated === 1
}

export async function markDone(
  qx: QueryExecutor,
  run: LedgerRun,
  result: ImportResult,
): Promise<boolean> {
  return qx.tx(async (tx) => {
    const updated = await tx.result(
      `UPDATE scarf_lfx_import_ledger
       SET status = 'done', tinybird_datasource = $(datasource), tinybird_job_id = $(jobId),
           imported_rows = $(importedRows), imported_downloads_count = $(importedDownloadsCount),
           completed_at = NOW(), updated_at = NOW()
       WHERE ${OWNED_BY_CLAIM}`,
      { ...claimParams(run), ...result },
    )
    if (updated !== 1) return false

    await tx.result(
      `UPDATE scarf_lfx_import_ledger
       SET status = 'superseded', superseded_by = $(exportId), updated_at = NOW()
       WHERE day = $(day) AND table_name = $(table) AND export_id < $(exportId)
         AND status IN ('pending', 'done', 'failed')`,
      claimParams(run),
    )
    return true
  })
}

export function serializeImportError(err: unknown): Record<string, unknown> {
  if (err instanceof Error) {
    return { name: err.name, message: err.message, stack: err.stack }
  }
  return { message: String(err) }
}

export async function markFailed(
  qx: QueryExecutor,
  run: LedgerRun,
  err: unknown,
  retryDelaySec: number,
): Promise<boolean> {
  const updated = await qx.result(
    `UPDATE scarf_lfx_import_ledger
     SET status = 'failed', error = $(error)::jsonb,
         next_attempt_at = NOW() + $(delaySec) * power(2, GREATEST(attempts - 1, 0)) * interval '1 second',
         updated_at = NOW()
     WHERE ${OWNED_BY_CLAIM}`,
    {
      ...claimParams(run),
      error: JSON.stringify(serializeImportError(err)),
      delaySec: retryDelaySec,
    },
  )
  return updated === 1
}

export async function releaseClaim(qx: QueryExecutor, run: LedgerRun): Promise<boolean> {
  const updated = await qx.result(
    `UPDATE scarf_lfx_import_ledger
     SET status = 'pending', processing_started_at = NULL, attempts = GREATEST(attempts - 1, 0),
         updated_at = NOW()
     WHERE ${OWNED_BY_CLAIM}`,
    claimParams(run),
  )
  return updated === 1
}
