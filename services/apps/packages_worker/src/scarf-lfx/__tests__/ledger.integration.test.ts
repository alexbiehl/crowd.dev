import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getDbConnection } from '@crowd/database'

import {
  claimNextRun,
  insertDiscoveredRuns,
  markDone,
  markFailed,
  markImporting,
  supersedeOlderPendingRuns,
} from '../ledger'
import { LedgerRun } from '../types'
import { FIXTURE_FROM_DAY, discoveredRun, ledgerStatuses } from './fixtures'

// Integration test: hits the running packages-db. Skipped automatically when any of
// the DB env vars are missing, matching osv/__tests__/reconcileOsvRanges.integration.test.ts.
const HAVE_DB =
  !!process.env.CROWD_PACKAGES_DB_WRITE_HOST &&
  !!process.env.CROWD_PACKAGES_DB_PORT &&
  !!process.env.CROWD_PACKAGES_DB_USERNAME &&
  !!process.env.CROWD_PACKAGES_DB_DATABASE &&
  !!process.env.CROWD_PACKAGES_DB_PASSWORD

const MAX_ATTEMPTS = 3
const LEASE_MINUTES = 30
const RUN_1 = '20261211T030000Z-aaaa0001'
const RUN_2 = '20261211T090000Z-bbbb0002'
const RUN_3 = '20261211T150000Z-cccc0003'

const importResult = {
  datasource: 'package_downloads_daily_totals',
  jobId: 'job-1',
  importedRows: 4,
  importedDownloadsCount: 29,
}

async function cleanupFixtures(qx: QueryExecutor): Promise<void> {
  await qx.result(`DELETE FROM scarf_lfx_import_ledger WHERE day >= $(from)`, {
    from: FIXTURE_FROM_DAY,
  })
}

function claim(qx: QueryExecutor, sinceDay = FIXTURE_FROM_DAY): Promise<LedgerRun | null> {
  return claimNextRun(qx, { maxAttempts: MAX_ATTEMPTS, leaseMinutes: LEASE_MINUTES, sinceDay })
}

describe.skipIf(!HAVE_DB)('scarf_lfx_import_ledger', () => {
  let qx: QueryExecutor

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
  })

  describe('daily partitions', () => {
    it('is managed by pg_partman with daily partitions and a retention window', async () => {
      const config = await qx.selectOne(
        `SELECT partition_interval AS interval, retention, retention_keep_table AS "keepTable"
         FROM partman.part_config WHERE parent_table = 'public.scarf_lfx_import_ledger'`,
      )
      expect(config).toEqual({ interval: '1 day', retention: '90 days', keepTable: false })
    })
  })

  describe('insertDiscoveredRuns', () => {
    it('records each table, day and run once', async () => {
      const run = discoveredRun('totals', '2099-12-10', RUN_1)
      await insertDiscoveredRuns(qx, [run])

      const insertedAgain = await insertDiscoveredRuns(qx, [run])

      expect(insertedAgain).toBe(0)
      expect(await ledgerStatuses(qx)).toEqual({
        [`totals 2099-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
      })
    })
  })

  describe('newest run wins', () => {
    it('supersedes older pending runs for the same table and day only', async () => {
      await insertDiscoveredRuns(qx, [
        discoveredRun('totals', '2099-12-10', RUN_1),
        discoveredRun('totals', '2099-12-10', RUN_2),
        discoveredRun('versions', '2099-12-10', RUN_1),
        discoveredRun('totals', '2099-12-09', RUN_1),
      ])

      const superseded = await supersedeOlderPendingRuns(qx, ['2099-12-09', '2099-12-10'])

      expect(superseded).toBe(1)
      expect(await ledgerStatuses(qx)).toEqual({
        [`totals 2099-12-09 ${RUN_1}`]: { status: 'pending', supersededBy: null },
        [`totals 2099-12-10 ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
        [`totals 2099-12-10 ${RUN_2}`]: { status: 'pending', supersededBy: null },
        [`versions 2099-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
      })
    })

    it('claims only the newest run of a table and day even before supersede ran', async () => {
      await insertDiscoveredRuns(qx, [
        discoveredRun('totals', '2099-12-10', RUN_2),
        discoveredRun('totals', '2099-12-10', RUN_1),
      ])

      const first = await claim(qx)
      const second = await claim(qx)

      expect(first?.exportId).toBe(RUN_2)
      expect(second).toBeNull()
    })

    it('orders runs by the _SUCCESS created_at, not by the export_id text', async () => {
      await insertDiscoveredRuns(qx, [
        discoveredRun('totals', '2099-12-10', 'run-b', { exportedAt: '2099-12-11T03:00:00Z' }),
        discoveredRun('totals', '2099-12-10', 'run-a', { exportedAt: '2099-12-11T09:00:00Z' }),
      ])

      await supersedeOlderPendingRuns(qx, ['2099-12-10'])

      expect(await ledgerStatuses(qx)).toEqual({
        'totals 2099-12-10 run-a': { status: 'pending', supersededBy: null },
        'totals 2099-12-10 run-b': { status: 'superseded', supersededBy: 'run-a' },
      })
      expect((await claim(qx))?.exportId).toBe('run-a')
    })

    it('does not re-import a done run', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const run = (await claim(qx)) as LedgerRun
      await markDone(qx, run, importResult)

      expect(await claim(qx)).toBeNull()
    })

    it('imports a newer run over a done run and then supersedes the done run', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const older = (await claim(qx)) as LedgerRun
      await markDone(qx, older, importResult)

      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_2)])
      await supersedeOlderPendingRuns(qx, ['2099-12-10'])
      const newer = (await claim(qx)) as LedgerRun

      expect(newer.exportId).toBe(RUN_2)
      expect((await ledgerStatuses(qx))[`totals 2099-12-10 ${RUN_1}`].status).toBe('done')

      await markDone(qx, newer, { ...importResult, jobId: 'job-2' })

      expect(await ledgerStatuses(qx)).toEqual({
        [`totals 2099-12-10 ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
        [`totals 2099-12-10 ${RUN_2}`]: { status: 'done', supersededBy: null },
      })
    })

    it('waits for an in-flight import before claiming a newer run of the same table and day', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const inFlight = (await claim(qx)) as LedgerRun
      await markImporting(qx, inFlight, 'package_downloads_daily_totals')
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_2)])

      expect(await claim(qx)).toBeNull()

      await markDone(qx, inFlight, importResult)
      expect((await claim(qx))?.exportId).toBe(RUN_2)
    })

    it('never claims an older failed run once a newer run exists', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const failed = (await claim(qx)) as LedgerRun
      await markFailed(qx, failed, new Error('Tinybird down'), 0)
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_3)])
      await supersedeOlderPendingRuns(qx, ['2099-12-10'])

      const next = await claim(qx)

      expect(next?.exportId).toBe(RUN_3)
      expect((await ledgerStatuses(qx))[`totals 2099-12-10 ${RUN_1}`]).toEqual({
        status: 'superseded',
        supersededBy: RUN_3,
      })
    })
  })

  describe('retries', () => {
    it('retries a failed run after its backoff until attempts run out', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])

      for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
        const run = (await claim(qx)) as LedgerRun
        expect(run.attempts).toBe(attempt)
        await markFailed(qx, run, new Error(`attempt ${attempt}`), 0)
      }

      expect(await claim(qx)).toBeNull()
      const row = await qx.selectOne(
        `SELECT status, attempts, error->>'message' AS message FROM scarf_lfx_import_ledger
         WHERE day >= $(from)`,
        { from: FIXTURE_FROM_DAY },
      )
      expect(row).toEqual({ status: 'failed', attempts: MAX_ATTEMPTS, message: 'attempt 3' })
    })

    it('keeps a failed run back until next_attempt_at passes', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const run = (await claim(qx)) as LedgerRun
      await markFailed(qx, run, new Error('rate limited'), 600)

      expect(await claim(qx)).toBeNull()
    })

    it('reclaims a run whose worker stopped renewing its lease', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const abandoned = (await claim(qx)) as LedgerRun
      await qx.result(
        `UPDATE scarf_lfx_import_ledger
         SET processing_started_at = NOW() - interval '31 minutes' WHERE day >= $(from)`,
        { from: FIXTURE_FROM_DAY },
      )

      const reclaimed = (await claim(qx)) as LedgerRun

      expect(reclaimed.exportId).toBe(RUN_1)
      expect(reclaimed.attempts).toBe(2)
      expect(await markDone(qx, abandoned, importResult)).toBe(false)
      expect(await markDone(qx, reclaimed, importResult)).toBe(true)
    })

    it('stops reclaiming an abandoned run once its attempts are used up', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
        await qx.result(
          `UPDATE scarf_lfx_import_ledger
           SET processing_started_at = NOW() - interval '31 minutes' WHERE day >= $(from)`,
          { from: FIXTURE_FROM_DAY },
        )
        expect((await claim(qx))?.attempts).toBe(attempt)
      }
      await qx.result(
        `UPDATE scarf_lfx_import_ledger
         SET processing_started_at = NOW() - interval '31 minutes' WHERE day >= $(from)`,
        { from: FIXTURE_FROM_DAY },
      )

      expect(await claim(qx)).toBeNull()
    })
  })

  describe('claim window', () => {
    it('only claims runs on or after the given day', async () => {
      await insertDiscoveredRuns(qx, [
        discoveredRun('totals', '2099-12-01', RUN_1),
        discoveredRun('totals', '2099-12-10', RUN_1),
      ])

      expect((await claim(qx, '2099-12-05'))?.day).toBe('2099-12-10')
      expect(await claim(qx, '2099-12-05')).toBeNull()
    })
  })

  describe('claim race', () => {
    it('hands every claimable run to exactly one of many parallel workers', async () => {
      const days = ['2099-12-01', '2099-12-02', '2099-12-03', '2099-12-04', '2099-12-05']
      const tables = ['totals', 'versions', 'countries', 'companies'] as const
      await insertDiscoveredRuns(
        qx,
        days.flatMap((day) =>
          tables.flatMap((table) => [
            discoveredRun(table, day, RUN_1),
            discoveredRun(table, day, RUN_2),
          ]),
        ),
      )

      const claimedByWorker = await Promise.all(
        Array.from({ length: 12 }, async () => {
          const claimed: string[] = []
          for (let run = await claim(qx); run; run = await claim(qx)) {
            claimed.push(`${run.table} ${run.day} ${run.exportId}`)
          }
          return claimed
        }),
      )

      const all = claimedByWorker.flat()
      expect(all).toHaveLength(days.length * tables.length)
      expect(new Set(all).size).toBe(all.length)
      expect(all.every((key) => key.endsWith(RUN_2))).toBe(true)
      const statuses = await qx.select(
        `SELECT status, count(*)::int AS n FROM scarf_lfx_import_ledger
         WHERE day >= $(from) GROUP BY status ORDER BY status`,
        { from: FIXTURE_FROM_DAY },
      )
      expect(statuses).toEqual([
        { status: 'claimed', n: 20 },
        { status: 'pending', n: 20 },
      ])
    })

    it('lets only one worker win when many race for runs of the same table and day', async () => {
      await insertDiscoveredRuns(qx, [
        discoveredRun('downloaders', '2099-12-10', RUN_1),
        discoveredRun('downloaders', '2099-12-10', RUN_2),
        discoveredRun('downloaders', '2099-12-10', RUN_3),
      ])

      const results = await Promise.all(Array.from({ length: 10 }, () => claim(qx)))

      const winners = results.filter((r): r is LedgerRun => r !== null)
      expect(winners.map((r) => r.exportId)).toEqual([RUN_3])
    })
  })
})
