import { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import { TinybirdClient, TinybirdJob } from '@crowd/database'
import { getServiceChildLogger } from '@crowd/logging'

import { markImporting } from './ledger'
import { ObjectStore, parseS3Uri } from './s3'
import { TABLE_TARGETS, cascadeSql, isWithinTtl, replaceCondition, verificationSql } from './tables'
import { ImportResult, LedgerRun } from './types'

const log = getServiceChildLogger('scarf-lfx-importer')

export type TinybirdApi = Pick<TinybirdClient, 'importDatasourceFromUrl' | 'getJob' | 'executeSql'>

export interface ImportDeps {
  qx: QueryExecutor
  store: ObjectStore
  tinybird: TinybirdApi
  presignTtlSec: number
  jobTimeoutSec: number
  jobPollMs: number
  now: () => Date
  sleep: (ms: number) => Promise<void>
}

export class LostClaimError extends Error {
  constructor(run: LedgerRun) {
    super(`Claim on ${run.table} ${run.day} ${run.exportId} was taken over by another worker`)
    this.name = 'LostClaimError'
  }
}

export class VerificationError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'VerificationError'
  }
}

interface CountRow {
  rows: number | string
  downloadsCount: number | string | null
  packages: number | string | null
}

function expectEqual(
  what: string,
  actual: number | null,
  expected: number | null,
  source = 'Tinybird',
): void {
  if (expected === null) return
  if (actual !== expected) {
    throw new VerificationError(`${what}: ${source} has ${actual}, _SUCCESS says ${expected}`)
  }
}

function toNumber(value: number | string | null | undefined): number | null {
  return value === null || value === undefined ? null : Number(value)
}

async function querySingleRow(tinybird: TinybirdApi, sql: string): Promise<CountRow> {
  const result = await tinybird.executeSql<{ data: CountRow[] }>(sql)
  const row = result?.data?.[0]
  if (!row) throw new VerificationError(`Tinybird returned no rows for: ${sql}`)
  return row
}

export async function precheckParquet(store: ObjectStore, run: LedgerRun): Promise<void> {
  const { bucket, prefix: key } = parseS3Uri(run.dataUri)
  const parquet = await store.inspectParquet(bucket, key)
  const missing = TABLE_TARGETS[run.table].columns.filter((c) => !parquet.columns.includes(c))
  if (missing.length > 0) {
    throw new VerificationError(`Parquet file is missing columns: ${missing.join(', ')}`)
  }
  expectEqual('Parquet row count', parquet.rows, run.rows, 'the file')
}

export async function waitForJob(deps: ImportDeps, jobId: string): Promise<TinybirdJob> {
  const deadline = deps.now().getTime() + deps.jobTimeoutSec * 1000
  for (;;) {
    const job = await deps.tinybird.getJob(jobId)
    if (job.status === 'done') return job
    if (job.status === 'error' || job.status === 'cancelled') {
      const detail = job.error ?? job.errors?.join('; ') ?? 'no error message'
      throw new Error(`Tinybird job ${jobId} ended with status ${job.status}: ${detail}`)
    }
    if (deps.now().getTime() >= deadline) {
      throw new Error(`Tinybird job ${jobId} did not finish within ${deps.jobTimeoutSec}s`)
    }
    await deps.sleep(deps.jobPollMs)
  }
}

function verifyAppend(
  run: LedgerRun,
  job: TinybirdJob,
): { importedRows: number; importedDownloadsCount: number | null } {
  const appended = toNumber(job.statistics?.row_count)
  if (appended === null) {
    throw new VerificationError('Tinybird job has no statistics.row_count to confirm the append')
  }
  expectEqual(`${TABLE_TARGETS[run.table].datasource} appended rows`, appended, run.rows)
  return { importedRows: appended, importedDownloadsCount: null }
}

export async function verifyImport(
  deps: ImportDeps,
  run: LedgerRun,
  job: TinybirdJob,
): Promise<{ importedRows: number; importedDownloadsCount: number | null }> {
  if ((job.quarantine_rows ?? 0) > 0 || (job.invalid_lines ?? 0) > 0) {
    throw new VerificationError(
      `Tinybird quarantined ${job.quarantine_rows ?? 0} rows and rejected ` +
        `${job.invalid_lines ?? 0} lines`,
    )
  }

  if (TABLE_TARGETS[run.table].mode === 'append') {
    return verifyAppend(run, job)
  }

  const target = TABLE_TARGETS[run.table]
  const counts = await querySingleRow(deps.tinybird, verificationSql(run.table, run.day))
  const importedRows = Number(counts.rows)
  const importedDownloadsCount = toNumber(counts.downloadsCount)

  if (isWithinTtl(run.table, run.day, deps.now())) {
    expectEqual(`${target.datasource} rows`, importedRows, run.rows)
    if (target.hasPackages) {
      expectEqual(`${target.datasource} packages`, toNumber(counts.packages), run.packages)
    }
  }
  if (target.hasDownloadsCount) {
    expectEqual(`${target.datasource} downloadsCount`, importedDownloadsCount, run.downloadsCount)
  }

  const cascade = cascadeSql(run.table, run.day)
  if (cascade && target.cascadeDatasource) {
    const uniques = await querySingleRow(deps.tinybird, cascade)
    expectEqual(`${target.cascadeDatasource} packages`, toNumber(uniques.packages), run.packages)
  }

  return { importedRows, importedDownloadsCount }
}

export async function importRun(deps: ImportDeps, run: LedgerRun): Promise<ImportResult> {
  const target = TABLE_TARGETS[run.table]
  await precheckParquet(deps.store, run)

  const { bucket, prefix: key } = parseS3Uri(run.dataUri)
  const url = await deps.store.presignGet(bucket, key, deps.presignTtlSec)
  const condition = replaceCondition(run.table, run.day)

  const response = await deps.tinybird.importDatasourceFromUrl(target.datasource, url, {
    mode: target.mode,
    format: 'parquet',
    replaceCondition: condition,
  })
  const jobId = response.job_id ?? response.id
  log.info(
    {
      table: run.table,
      day: run.day,
      exportId: run.exportId,
      datasource: target.datasource,
      jobId,
    },
    'Tinybird import started',
  )

  if (!(await markImporting(deps.qx, run, target.datasource, jobId))) {
    throw new LostClaimError(run)
  }

  const job = await waitForJob(deps, jobId)
  const verified = await verifyImport(deps, run, job)

  return { datasource: target.datasource, jobId, ...verified }
}
