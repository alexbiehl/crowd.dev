import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'

import {
  claimNextRun,
  ensureDayPartitions,
  insertDiscoveredRuns,
  markDone,
  markFailed,
  markImporting,
  partitionName,
  supersedeOlderPendingRuns,
} from '../ledger'
import { LedgerRun } from '../types'
import {
  HAVE_DB,
  LedgerTestDb,
  createLedgerTestDb,
  discoveredRun,
  ledgerStatuses,
  resetLedger,
} from './ledgerTestDb'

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

async function seed(qx: QueryExecutor, runs: ReturnType<typeof discoveredRun>[]) {
  await ensureDayPartitions(
    qx,
    runs.map((r) => r.day),
  )
  await insertDiscoveredRuns(qx, runs)
}

function claim(qx: QueryExecutor): Promise<LedgerRun | null> {
  return claimNextRun(qx, MAX_ATTEMPTS, LEASE_MINUTES)
}

describe.skipIf(!HAVE_DB)('scarf_lfx_import_ledger', () => {
  let db: LedgerTestDb

  beforeAll(async () => {
    db = await createLedgerTestDb('ledger')
  })

  afterAll(async () => {
    await db?.close()
  })

  beforeEach(async () => {
    await resetLedger(db.qx)
  })

  describe('ensureDayPartitions', () => {
    it('creates one partition per export day, idempotently', async () => {
      await ensureDayPartitions(db.qx, ['2026-12-10', '2026-12-11', '2026-12-10'])
      await ensureDayPartitions(db.qx, ['2026-12-11'])

      const partitions: { name: string; bound: string }[] = await db.qx.select(
        `SELECT c.relname AS name, pg_get_expr(c.relpartbound, c.oid) AS bound
         FROM pg_inherits i
         JOIN pg_class c ON c.oid = i.inhrelid
         JOIN pg_class p ON p.oid = i.inhparent
         WHERE p.relname = 'scarf_lfx_import_ledger'
           AND c.relnamespace = p.relnamespace
           AND c.relname IN ($(names:csv))
         ORDER BY c.relname`,
        { names: [partitionName('2026-12-10'), partitionName('2026-12-11')] },
      )

      expect(partitions).toEqual([
        {
          name: 'scarf_lfx_import_ledger_p20261210',
          bound: "FOR VALUES FROM ('2026-12-10') TO ('2026-12-11')",
        },
        {
          name: 'scarf_lfx_import_ledger_p20261211',
          bound: "FOR VALUES FROM ('2026-12-11') TO ('2026-12-12')",
        },
      ])
    })

    it('rejects rows for a day without a partition', async () => {
      await expect(
        insertDiscoveredRuns(db.qx, [discoveredRun('totals', '2031-01-01', RUN_1)]),
      ).rejects.toThrow(/no partition of relation/)
    })
  })

  describe('insertDiscoveredRuns', () => {
    it('records each table, day and run once', async () => {
      const run = discoveredRun('totals', '2026-12-10', RUN_1)
      await seed(db.qx, [run])

      const insertedAgain = await insertDiscoveredRuns(db.qx, [run])

      expect(insertedAgain).toBe(0)
      expect(await ledgerStatuses(db.qx)).toEqual({
        [`totals 2026-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
      })
    })
  })

  describe('newest run wins', () => {
    it('supersedes older pending runs for the same table and day only', async () => {
      await seed(db.qx, [
        discoveredRun('totals', '2026-12-10', RUN_1),
        discoveredRun('totals', '2026-12-10', RUN_2),
        discoveredRun('versions', '2026-12-10', RUN_1),
        discoveredRun('totals', '2026-12-09', RUN_1),
      ])

      const superseded = await supersedeOlderPendingRuns(db.qx, ['2026-12-09', '2026-12-10'])

      expect(superseded).toBe(1)
      expect(await ledgerStatuses(db.qx)).toEqual({
        [`totals 2026-12-09 ${RUN_1}`]: { status: 'pending', supersededBy: null },
        [`totals 2026-12-10 ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
        [`totals 2026-12-10 ${RUN_2}`]: { status: 'pending', supersededBy: null },
        [`versions 2026-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
      })
    })

    it('claims only the newest run of a table and day even before supersede ran', async () => {
      await seed(db.qx, [
        discoveredRun('totals', '2026-12-10', RUN_2),
        discoveredRun('totals', '2026-12-10', RUN_1),
      ])

      const first = await claim(db.qx)
      const second = await claim(db.qx)

      expect(first?.exportId).toBe(RUN_2)
      expect(second).toBeNull()
    })

    it('does not re-import a done run', async () => {
      await seed(db.qx, [discoveredRun('totals', '2026-12-10', RUN_1)])
      const run = (await claim(db.qx)) as LedgerRun
      await markDone(db.qx, run, importResult)

      expect(await claim(db.qx)).toBeNull()
    })

    it('imports a newer run over a done run and then supersedes the done run', async () => {
      await seed(db.qx, [discoveredRun('totals', '2026-12-10', RUN_1)])
      const older = (await claim(db.qx)) as LedgerRun
      await markDone(db.qx, older, importResult)

      await seed(db.qx, [discoveredRun('totals', '2026-12-10', RUN_2)])
      await supersedeOlderPendingRuns(db.qx, ['2026-12-10'])
      const newer = (await claim(db.qx)) as LedgerRun

      expect(newer.exportId).toBe(RUN_2)
      expect((await ledgerStatuses(db.qx))[`totals 2026-12-10 ${RUN_1}`].status).toBe('done')

      await markDone(db.qx, newer, { ...importResult, jobId: 'job-2' })

      expect(await ledgerStatuses(db.qx)).toEqual({
        [`totals 2026-12-10 ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
        [`totals 2026-12-10 ${RUN_2}`]: { status: 'done', supersededBy: null },
      })
    })

    it('waits for an in-flight import before claiming a newer run of the same table and day', async () => {
      await seed(db.qx, [discoveredRun('totals', '2026-12-10', RUN_1)])
      const inFlight = (await claim(db.qx)) as LedgerRun
      await markImporting(db.qx, inFlight, 'package_downloads_daily_totals', 'job-1')
      await seed(db.qx, [discoveredRun('totals', '2026-12-10', RUN_2)])

      expect(await claim(db.qx)).toBeNull()

      await markDone(db.qx, inFlight, importResult)
      expect((await claim(db.qx))?.exportId).toBe(RUN_2)
    })

    it('never claims an older failed run once a newer run exists', async () => {
      await seed(db.qx, [discoveredRun('totals', '2026-12-10', RUN_1)])
      const failed = (await claim(db.qx)) as LedgerRun
      await markFailed(db.qx, failed, new Error('Tinybird down'), 0)
      await seed(db.qx, [discoveredRun('totals', '2026-12-10', RUN_3)])
      await supersedeOlderPendingRuns(db.qx, ['2026-12-10'])

      const next = await claim(db.qx)

      expect(next?.exportId).toBe(RUN_3)
      expect((await ledgerStatuses(db.qx))[`totals 2026-12-10 ${RUN_1}`]).toEqual({
        status: 'superseded',
        supersededBy: RUN_3,
      })
    })
  })

  describe('retries', () => {
    it('retries a failed run after its backoff until attempts run out', async () => {
      await seed(db.qx, [discoveredRun('totals', '2026-12-10', RUN_1)])

      for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
        const run = (await claim(db.qx)) as LedgerRun
        expect(run.attempts).toBe(attempt)
        await markFailed(db.qx, run, new Error(`attempt ${attempt}`), 0)
      }

      expect(await claim(db.qx)).toBeNull()
      const row = await db.qx.selectOne(
        `SELECT status, attempts, error->>'message' AS message FROM scarf_lfx_import_ledger`,
      )
      expect(row).toEqual({ status: 'failed', attempts: MAX_ATTEMPTS, message: 'attempt 3' })
    })

    it('keeps a failed run back until next_attempt_at passes', async () => {
      await seed(db.qx, [discoveredRun('totals', '2026-12-10', RUN_1)])
      const run = (await claim(db.qx)) as LedgerRun
      await markFailed(db.qx, run, new Error('rate limited'), 600)

      expect(await claim(db.qx)).toBeNull()
    })

    it('reclaims a run whose worker stopped renewing its lease', async () => {
      await seed(db.qx, [discoveredRun('totals', '2026-12-10', RUN_1)])
      const abandoned = (await claim(db.qx)) as LedgerRun
      await db.qx.result(
        `UPDATE scarf_lfx_import_ledger
         SET processing_started_at = NOW() - interval '31 minutes'`,
      )

      const reclaimed = (await claim(db.qx)) as LedgerRun

      expect(reclaimed.exportId).toBe(RUN_1)
      expect(reclaimed.attempts).toBe(2)
      expect(await markDone(db.qx, abandoned, importResult)).toBe(false)
      expect(await markDone(db.qx, reclaimed, importResult)).toBe(true)
    })
  })

  describe('claim race', () => {
    it('hands every claimable run to exactly one of many parallel workers', async () => {
      const days = ['2026-12-01', '2026-12-02', '2026-12-03', '2026-12-04', '2026-12-05']
      const tables = ['totals', 'versions', 'countries', 'companies'] as const
      await seed(
        db.qx,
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
          for (let run = await claim(db.qx); run; run = await claim(db.qx)) {
            claimed.push(`${run.table} ${run.day} ${run.exportId}`)
          }
          return claimed
        }),
      )

      const all = claimedByWorker.flat()
      expect(all).toHaveLength(days.length * tables.length)
      expect(new Set(all).size).toBe(all.length)
      expect(all.every((key) => key.endsWith(RUN_2))).toBe(true)
      const statuses = await db.qx.select(
        `SELECT status, count(*)::int AS n FROM scarf_lfx_import_ledger GROUP BY status ORDER BY status`,
      )
      expect(statuses).toEqual([
        { status: 'claimed', n: 20 },
        { status: 'pending', n: 20 },
      ])
    })

    it('lets only one worker win when many race for runs of the same table and day', async () => {
      await seed(db.qx, [
        discoveredRun('downloaders', '2026-12-10', RUN_1),
        discoveredRun('downloaders', '2026-12-10', RUN_2),
        discoveredRun('downloaders', '2026-12-10', RUN_3),
      ])

      const results = await Promise.all(Array.from({ length: 10 }, () => claim(db.qx)))

      const winners = results.filter((r): r is LedgerRun => r !== null)
      expect(winners.map((r) => r.exportId)).toEqual([RUN_3])
    })
  })
})
