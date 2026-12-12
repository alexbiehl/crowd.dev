import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getDbConnection } from '@crowd/database'

import { ImportDeps } from '../importer'
import { processNextRun } from '../index'
import { insertDiscoveredRuns } from '../ledger'
import { TABLE_TARGETS } from '../tables'
import { DiscoveredRun, LfxTable } from '../types'
import { FakeObjectStore, FakeTinybird, fakeObjectStore, fakeTinybird } from './fakes'
import { FIXTURE_FROM_DAY, discoveredRun } from './fixtures'

// Integration test: hits the running packages-db. Skipped automatically when any of
// the DB env vars are missing, matching osv/__tests__/reconcileOsvRanges.integration.test.ts.
const HAVE_DB =
  !!process.env.CROWD_PACKAGES_DB_WRITE_HOST &&
  !!process.env.CROWD_PACKAGES_DB_PORT &&
  !!process.env.CROWD_PACKAGES_DB_USERNAME &&
  !!process.env.CROWD_PACKAGES_DB_DATABASE &&
  !!process.env.CROWD_PACKAGES_DB_PASSWORD

const RUN_1 = '20261211T030000Z-aaaa0001'
const CONFIG = { maxAttempts: 3, leaseMinutes: 30, retryDelaySec: 60, lookbackDays: 60 }
const NOW = new Date('2099-12-11T12:00:00Z')

async function cleanupFixtures(qx: QueryExecutor): Promise<void> {
  await qx.result(`DELETE FROM scarf_lfx_import_ledger WHERE day >= $(from)`, {
    from: FIXTURE_FROM_DAY,
  })
}

function matching(run: DiscoveredRun) {
  return (sql: string) => {
    if (sql.includes('package_downloads_daily_uniques_ds'))
      return [{ rows: 2, packages: run.packages }]
    return [{ rows: run.rows, downloadsCount: run.downloadsCount, packages: run.packages }]
  }
}

describe.skipIf(!HAVE_DB)('processNextRun', () => {
  let qx: QueryExecutor
  let store: FakeObjectStore
  let tinybird: FakeTinybird
  let shuttingDown: boolean

  beforeAll(async () => {
    const conn = await getDbConnection({
      host: process.env.CROWD_PACKAGES_DB_WRITE_HOST ?? '',
      port: parseInt(process.env.CROWD_PACKAGES_DB_PORT ?? '0', 10),
      database: process.env.CROWD_PACKAGES_DB_DATABASE ?? '',
      user: process.env.CROWD_PACKAGES_DB_USERNAME ?? '',
      password: process.env.CROWD_PACKAGES_DB_PASSWORD ?? '',
    })
    qx = pgpQx(conn)
    await cleanupFixtures(qx)
  })

  afterAll(async () => {
    if (qx) await cleanupFixtures(qx)
  })

  beforeEach(async () => {
    await cleanupFixtures(qx)
    store = fakeObjectStore()
    shuttingDown = false
  })

  function deps(): ImportDeps {
    return {
      qx,
      store,
      tinybird,
      presignTtlSec: 7200,
      jobTimeoutSec: 60,
      jobPollMs: 5000,
      now: () => NOW,
      isShuttingDown: () => shuttingDown,
    }
  }

  async function seedRun(
    table: LfxTable,
    day: string,
    overrides: Partial<DiscoveredRun> = {},
    parquet: { rows?: number; columns?: string[] } = {},
  ): Promise<DiscoveredRun> {
    const run = discoveredRun(table, day, RUN_1, overrides)
    await insertDiscoveredRuns(qx, [run])
    store.parquet.set(run.dataUri.replace('s3://', ''), {
      rows: parquet.rows ?? run.rows,
      columns: parquet.columns ?? TABLE_TARGETS[table].columns,
    })
    tinybird = fakeTinybird(matching(run))
    return run
  }

  async function ledgerRow() {
    return qx.selectOne(
      `SELECT status, attempts, tinybird_datasource AS datasource, tinybird_job_id AS "jobId",
              imported_rows::int AS "importedRows",
              imported_downloads_count::int AS "importedDownloadsCount",
              error->>'message' AS error
       FROM scarf_lfx_import_ledger WHERE day >= $(from)`,
      { from: FIXTURE_FROM_DAY },
    )
  }

  it('replaces one day of a table and marks the run done after Tinybird confirms the counts', async () => {
    await seedRun('totals', '2099-12-10')

    expect(await processNextRun(deps(), CONFIG)).toBe('done')

    expect(tinybird.imports).toEqual([
      {
        name: 'package_downloads_daily_totals',
        url: `https://s3.test/lfx-test/lfx-aggregates/totals/date=2099-12-10/run=${RUN_1}/data.parquet?X-Amz-Expires=7200`,
        options: {
          mode: 'replace',
          format: 'parquet',
          replaceCondition: 'toYYYYMMDD(date) = 20991210',
        },
      },
    ])
    expect(await ledgerRow()).toEqual({
      status: 'done',
      attempts: 1,
      datasource: 'package_downloads_daily_totals',
      jobId: 'job-1',
      importedRows: 4,
      importedDownloadsCount: 29,
      error: null,
    })
  })

  it('waits for the Tinybird job with the configured poll interval and timeout', async () => {
    await seedRun('versions', '2099-12-10')

    expect(await processNextRun(deps(), CONFIG)).toBe('done')
    expect(tinybird.waits).toEqual([{ jobId: 'job-1', pollMs: 5000, timeoutMs: 60_000 }])
  })

  it('releases the claim instead of failing the run when the worker shuts down', async () => {
    await seedRun('totals', '2099-12-10')
    tinybird.job = { id: 'job-1', status: 'working' }
    tinybird.waitForJobCompletion = async (jobId) => {
      shuttingDown = true
      throw new Error(`Stopped waiting for job ${jobId}`)
    }

    expect(await processNextRun(deps(), CONFIG)).toBe('released')
    expect(await ledgerRow()).toMatchObject({ status: 'pending', attempts: 0, error: null })
  })

  it('fails the run when Tinybird has fewer downloads than _SUCCESS', async () => {
    const run = await seedRun('countries', '2099-12-10')
    tinybird.answer = () => [{ rows: run.rows, downloadsCount: 28, packages: run.packages }]

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect(await ledgerRow()).toMatchObject({
      status: 'failed',
      error: 'package_downloads_daily_countries downloadsCount: Tinybird has 28, _SUCCESS says 29',
    })
  })

  it('fails the run when Tinybird quarantined rows', async () => {
    await seedRun('companies', '2099-12-10')
    tinybird.job = { id: 'job-1', status: 'done', quarantine_rows: 3, invalid_lines: 0 }

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect((await ledgerRow()).error).toBe('Tinybird quarantined 3 rows and rejected 0 lines')
  })

  it('fails the run when the Tinybird job errors', async () => {
    await seedRun('totals', '2099-12-10')
    tinybird.job = { id: 'job-1', status: 'error', error: 'replace_condition is invalid' }

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect((await ledgerRow()).error).toBe(
      'Tinybird job job-1 failed: replace_condition is invalid',
    )
  })

  it('fails the run when the Tinybird job outlives the timeout', async () => {
    await seedRun('totals', '2099-12-10')
    tinybird.job = { id: 'job-1', status: 'working' }

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect((await ledgerRow()).error).toBe(
      'Timeout waiting for job job-1 to complete after 60000ms',
    )
  })

  it('fails before calling Tinybird when the Parquet row count differs from _SUCCESS', async () => {
    await seedRun('totals', '2099-12-10', {}, { rows: 5 })

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect(tinybird.imports).toEqual([])
    expect((await ledgerRow()).error).toBe('Parquet row count: the file has 5, _SUCCESS says 4')
  })

  it('fails before calling Tinybird when the Parquet file misses a column', async () => {
    await seedRun(
      'companies',
      '2099-12-10',
      {},
      { columns: ['packageId', 'date', 'downloadsCount'] },
    )

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect(tinybird.imports).toEqual([])
    expect((await ledgerRow()).error).toBe('Parquet file is missing columns: companyId, domain')
  })

  it('checks the uniques rollup after replacing downloaders', async () => {
    const run = await seedRun('downloaders', '2099-12-10', { downloadsCount: null })
    tinybird.answer = (sql) =>
      sql.includes('package_downloads_daily_uniques_ds')
        ? [{ rows: 1, packages: 1 }]
        : [{ rows: run.rows, downloadsCount: null, packages: run.packages }]

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect((await ledgerRow()).error).toBe(
      'package_downloads_daily_uniques_ds packages: Tinybird has 1, _SUCCESS says 2',
    )
  })

  it('skips the landing row check for downloaders past the 7 day TTL', async () => {
    const run = await seedRun('downloaders', '2099-11-01', { downloadsCount: null })
    tinybird.answer = (sql) =>
      sql.includes('package_downloads_daily_uniques_ds')
        ? [{ rows: 2, packages: run.packages }]
        : [{ rows: 0, downloadsCount: null, packages: 0 }]

    expect(await processNextRun(deps(), CONFIG)).toBe('done')
    expect(tinybird.imports[0].options.replaceCondition).toBe('toYYYYMMDD(date) = 20991101')
  })

  it('appends company attributes and confirms the row count from the Tinybird job', async () => {
    await seedRun('company_attributes', '2099-12-10', {
      rows: 3,
      downloadsCount: null,
      packages: null,
    })
    tinybird.job = { id: 'job-1', status: 'done', statistics: { row_count: 3 } }

    expect(await processNextRun(deps(), CONFIG)).toBe('done')
    expect(tinybird.imports[0].options).toEqual({
      mode: 'append',
      format: 'parquet',
      replaceCondition: undefined,
    })
    expect(tinybird.sql).toEqual([])
    expect(await ledgerRow()).toMatchObject({ status: 'done', importedRows: 3 })
  })

  it('fails an append when Tinybird appended a different number of rows', async () => {
    await seedRun('company_attributes', '2099-12-10', {
      rows: 3,
      downloadsCount: null,
      packages: null,
    })
    tinybird.job = { id: 'job-1', status: 'done', statistics: { row_count: 2 } }

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect((await ledgerRow()).error).toBe(
      'scarf_companies appended rows: Tinybird has 2, _SUCCESS says 3',
    )
  })

  it('fails an append when the Tinybird job reports no row count', async () => {
    await seedRun('company_attributes', '2099-12-10', {
      rows: 3,
      downloadsCount: null,
      packages: null,
    })
    tinybird.job = { id: 'job-1', status: 'done' }

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect((await ledgerRow()).error).toBe(
      'Tinybird job has no statistics.row_count to confirm the append',
    )
  })

  it('returns idle when nothing is claimable', async () => {
    tinybird = fakeTinybird(() => [])
    expect(await processNextRun(deps(), CONFIG)).toBe('idle')
  })
})
