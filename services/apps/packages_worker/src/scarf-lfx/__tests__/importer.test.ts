import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import { ImportDeps } from '../importer'
import { processNextRun } from '../index'
import { ensureDayPartitions, insertDiscoveredRuns } from '../ledger'
import { TABLE_TARGETS } from '../tables'
import { DiscoveredRun, LfxTable } from '../types'
import { FakeObjectStore, FakeTinybird, fakeObjectStore, fakeTinybird } from './fakes'
import {
  HAVE_DB,
  LedgerTestDb,
  createLedgerTestDb,
  discoveredRun,
  resetLedger,
} from './ledgerTestDb'

const RUN_1 = '20261211T030000Z-aaaa0001'
const CONFIG = { maxAttempts: 3, leaseMinutes: 30, retryDelaySec: 60 }
const NOW = new Date('2026-12-11T12:00:00Z')

function matching(run: DiscoveredRun) {
  return (sql: string) => {
    if (sql.includes('package_downloads_daily_uniques'))
      return [{ rows: 2, packages: run.packages }]
    return [{ rows: run.rows, downloadsCount: run.downloadsCount, packages: run.packages }]
  }
}

describe.skipIf(!HAVE_DB)('processNextRun', () => {
  let db: LedgerTestDb
  let store: FakeObjectStore
  let tinybird: FakeTinybird
  let now: Date

  beforeAll(async () => {
    db = await createLedgerTestDb('importer')
  })

  afterAll(async () => {
    await db?.close()
  })

  beforeEach(async () => {
    await resetLedger(db.qx)
    store = fakeObjectStore()
    now = NOW
  })

  function deps(): ImportDeps {
    return {
      qx: db.qx,
      store,
      tinybird,
      presignTtlSec: 7200,
      jobTimeoutSec: 60,
      jobPollMs: 5000,
      now: () => now,
      sleep: async (ms) => {
        now = new Date(now.getTime() + ms)
      },
    }
  }

  async function seedRun(
    table: LfxTable,
    day: string,
    overrides: Partial<DiscoveredRun> = {},
    parquet: { rows?: number; columns?: string[] } = {},
  ): Promise<DiscoveredRun> {
    const run = discoveredRun(table, day, RUN_1, overrides)
    await ensureDayPartitions(db.qx, [day])
    await insertDiscoveredRuns(db.qx, [run])
    store.parquet.set(run.dataUri.replace('s3://', ''), {
      rows: parquet.rows ?? run.rows,
      columns: parquet.columns ?? TABLE_TARGETS[table].columns,
    })
    tinybird = fakeTinybird(matching(run))
    return run
  }

  async function ledgerRow() {
    return db.qx.selectOne(
      `SELECT status, attempts, tinybird_datasource AS datasource, tinybird_job_id AS "jobId",
              imported_rows::int AS "importedRows",
              imported_downloads_count::int AS "importedDownloadsCount",
              error->>'message' AS error
       FROM scarf_lfx_import_ledger`,
    )
  }

  it('replaces one day of a table and marks the run done after Tinybird confirms the counts', async () => {
    await seedRun('totals', '2026-12-10')

    expect(await processNextRun(deps(), CONFIG)).toBe('done')

    expect(tinybird.imports).toEqual([
      {
        name: 'package_downloads_daily_totals',
        url: `https://s3.test/lfx-test/lfx-aggregates/totals/date=2026-12-10/run=${RUN_1}/data.parquet?X-Amz-Expires=7200`,
        options: {
          mode: 'replace',
          format: 'parquet',
          replaceCondition: 'toYYYYMMDD(date) = 20261210',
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

  it('polls the Tinybird job until it is done', async () => {
    await seedRun('versions', '2026-12-10')
    tinybird.jobs = [
      { id: 'job-1', status: 'waiting' },
      { id: 'job-1', status: 'working' },
      { id: 'job-1', status: 'done', quarantine_rows: 0, invalid_lines: 0 },
    ]

    expect(await processNextRun(deps(), CONFIG)).toBe('done')
    expect(now.getTime() - NOW.getTime()).toBe(10_000)
  })

  it('fails the run when Tinybird has fewer downloads than _SUCCESS', async () => {
    const run = await seedRun('countries', '2026-12-10')
    tinybird.answer = () => [{ rows: run.rows, downloadsCount: 28, packages: run.packages }]

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect(await ledgerRow()).toMatchObject({
      status: 'failed',
      error: 'package_downloads_daily_countries downloadsCount: Tinybird has 28, _SUCCESS says 29',
    })
  })

  it('fails the run when Tinybird quarantined rows', async () => {
    await seedRun('companies', '2026-12-10')
    tinybird.jobs = [{ id: 'job-1', status: 'done', quarantine_rows: 3, invalid_lines: 0 }]

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect((await ledgerRow()).error).toBe('Tinybird quarantined 3 rows and rejected 0 lines')
  })

  it('fails the run when the Tinybird job errors', async () => {
    await seedRun('totals', '2026-12-10')
    tinybird.jobs = [{ id: 'job-1', status: 'error', error: 'replace_condition is invalid' }]

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect((await ledgerRow()).error).toBe(
      'Tinybird job job-1 ended with status error: replace_condition is invalid',
    )
  })

  it('fails the run when the Tinybird job outlives the timeout', async () => {
    await seedRun('totals', '2026-12-10')
    tinybird.jobs = [{ id: 'job-1', status: 'working' }]

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect((await ledgerRow()).error).toBe('Tinybird job job-1 did not finish within 60s')
  })

  it('fails before calling Tinybird when the Parquet row count differs from _SUCCESS', async () => {
    await seedRun('totals', '2026-12-10', {}, { rows: 5 })

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect(tinybird.imports).toEqual([])
    expect((await ledgerRow()).error).toBe('Parquet row count: the file has 5, _SUCCESS says 4')
  })

  it('fails before calling Tinybird when the Parquet file misses a column', async () => {
    await seedRun(
      'companies',
      '2026-12-10',
      {},
      { columns: ['packageId', 'date', 'downloadsCount'] },
    )

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect(tinybird.imports).toEqual([])
    expect((await ledgerRow()).error).toBe('Parquet file is missing columns: companyId, domain')
  })

  it('checks the uniques rollup after replacing downloaders', async () => {
    const run = await seedRun('downloaders', '2026-12-10', { downloadsCount: null })
    tinybird.answer = (sql) =>
      sql.includes('package_downloads_daily_uniques')
        ? [{ rows: 1, packages: 1 }]
        : [{ rows: run.rows, downloadsCount: null, packages: run.packages }]

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect((await ledgerRow()).error).toBe(
      'package_downloads_daily_uniques packages: Tinybird has 1, _SUCCESS says 2',
    )
  })

  it('skips the landing row check for downloaders past the 7 day TTL', async () => {
    const run = await seedRun('downloaders', '2026-11-01', { downloadsCount: null })
    tinybird.answer = (sql) =>
      sql.includes('package_downloads_daily_uniques')
        ? [{ rows: 2, packages: run.packages }]
        : [{ rows: 0, downloadsCount: null, packages: 0 }]

    expect(await processNextRun(deps(), CONFIG)).toBe('done')
    expect(tinybird.imports[0].options.replaceCondition).toBe('toYYYYMMDD(date) = 20261101')
  })

  it('appends company attributes and confirms the row count from the Tinybird job', async () => {
    await seedRun('company_attributes', '2026-12-10', {
      rows: 3,
      downloadsCount: null,
      packages: null,
    })
    tinybird.jobs = [{ id: 'job-1', status: 'done', statistics: { row_count: 3 } }]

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
    await seedRun('company_attributes', '2026-12-10', {
      rows: 3,
      downloadsCount: null,
      packages: null,
    })
    tinybird.jobs = [{ id: 'job-1', status: 'done', statistics: { row_count: 2 } }]

    expect(await processNextRun(deps(), CONFIG)).toBe('failed')
    expect((await ledgerRow()).error).toBe(
      'scarf_companies appended rows: Tinybird has 2, _SUCCESS says 3',
    )
  })

  it('fails an append when the Tinybird job reports no row count', async () => {
    await seedRun('company_attributes', '2026-12-10', {
      rows: 3,
      downloadsCount: null,
      packages: null,
    })
    tinybird.jobs = [{ id: 'job-1', status: 'done' }]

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
