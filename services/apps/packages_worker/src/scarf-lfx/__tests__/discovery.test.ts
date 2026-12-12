import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import {
  discoverRuns,
  listRunsWithSuccess,
  parseSuccessKey,
  parseSuccessMarker,
} from '../discovery'
import { LfxTable, RunLocation, S3Location } from '../types'
import { FakeObjectStore, fakeObjectStore } from './fakes'
import {
  HAVE_DB,
  LedgerTestDb,
  createLedgerTestDb,
  ledgerStatuses,
  resetLedger,
} from './ledgerTestDb'

const LOCATION: S3Location = { bucket: 'lfx-test', prefix: 'lfx-aggregates' }
const RUN_1 = '20261211T030000Z-aaaa0001'
const RUN_2 = '20261211T090000Z-bbbb0002'

function marker(table: string, date: string, exportId: string, overrides = {}) {
  return {
    table,
    date,
    export_id: exportId,
    file: 'data.parquet',
    rows: 4,
    downloads_count: 29,
    packages: 2,
    duration_ms: 1200,
    format: 'parquet',
    source: 'analytics.events_clean',
    job: 'data-utils lfx-aggregates-export',
    created_at: '2026-12-11T03:00:05Z',
    ...overrides,
  }
}

function putRun(
  store: FakeObjectStore,
  table: string,
  date: string,
  exportId: string,
  opts: { success?: boolean; marker?: Record<string, unknown> } = {},
) {
  const runPrefix = `lfx-test/lfx-aggregates/${table}/date=${date}/run=${exportId}`
  store.objects.set(`${runPrefix}/data.parquet`, 'PAR1')
  if (opts.success !== false) {
    store.objects.set(
      `${runPrefix}/_SUCCESS`,
      JSON.stringify({ ...marker(table, date, exportId), ...opts.marker }),
    )
  }
}

function runAt(table: LfxTable, date: string, exportId: string): RunLocation {
  return {
    table,
    day: date,
    exportId,
    successKey: `lfx-aggregates/${table}/date=${date}/run=${exportId}/_SUCCESS`,
  }
}

describe('parseSuccessKey', () => {
  it('reads table, day and export id from a _SUCCESS key', () => {
    expect(
      parseSuccessKey(
        'lfx-aggregates',
        `lfx-aggregates/companies/date=2026-12-10/run=${RUN_1}/_SUCCESS`,
      ),
    ).toEqual(runAt('companies', '2026-12-10', RUN_1))
  })

  it('works without a prefix', () => {
    expect(parseSuccessKey('', `totals/date=2026-12-10/run=${RUN_1}/_SUCCESS`)).toEqual({
      table: 'totals',
      day: '2026-12-10',
      exportId: RUN_1,
      successKey: `totals/date=2026-12-10/run=${RUN_1}/_SUCCESS`,
    })
  })

  it.each([
    ['a data file', `lfx-aggregates/totals/date=2026-12-10/run=${RUN_1}/data.parquet`],
    ['an unknown table', `lfx-aggregates/users/date=2026-12-10/run=${RUN_1}/_SUCCESS`],
    ['another prefix', `other/totals/date=2026-12-10/run=${RUN_1}/_SUCCESS`],
    ['a nested run', `lfx-aggregates/totals/date=2026-12-10/run=${RUN_1}/x/_SUCCESS`],
    ['a malformed date', `lfx-aggregates/totals/date=2026-1-10/run=${RUN_1}/_SUCCESS`],
  ])('ignores %s', (_, key) => {
    expect(parseSuccessKey('lfx-aggregates', key)).toBeNull()
  })
})

describe('parseSuccessMarker', () => {
  const run = runAt('totals', '2026-12-10', RUN_1)

  it('maps the _SUCCESS fields to a ledger run next to its data file', () => {
    expect(
      parseSuccessMarker(LOCATION, run, JSON.stringify(marker('totals', '2026-12-10', RUN_1))),
    ).toEqual({
      day: '2026-12-10',
      table: 'totals',
      exportId: RUN_1,
      dataUri: `s3://lfx-test/lfx-aggregates/totals/date=2026-12-10/run=${RUN_1}/data.parquet`,
      successUri: `s3://lfx-test/lfx-aggregates/totals/date=2026-12-10/run=${RUN_1}/_SUCCESS`,
      rows: 4,
      downloadsCount: 29,
      packages: 2,
      format: 'parquet',
      source: 'analytics.events_clean',
      job: 'data-utils lfx-aggregates-export',
      exportDurationMs: 1200,
      exportedAt: '2026-12-11T03:00:05Z',
    })
  })

  it('accepts null counts for tables without downloads', () => {
    const body = JSON.stringify(
      marker('company_attributes', '2026-12-10', RUN_1, { downloads_count: null, packages: null }),
    )
    const parsed = parseSuccessMarker(
      LOCATION,
      runAt('company_attributes', '2026-12-10', RUN_1),
      body,
    )
    expect([parsed.downloadsCount, parsed.packages]).toEqual([null, null])
  })

  it.each([
    ['a different export id', { export_id: RUN_2 }, /does not match its path/],
    ['a different day', { date: '2026-12-09' }, /does not match its path/],
    ['a different table', { table: 'versions' }, /does not match its path/],
    ['a file outside the run prefix', { file: '../other/data.parquet' }, /inside the run prefix/],
    ['a bad created_at', { created_at: 'yesterday' }, /not a timestamp/],
    ['a non-parquet format', { format: 'csv' }, /parquet/],
    ['negative rows', { rows: -1 }, /rows/],
  ])('rejects %s', (_, overrides, error) => {
    const body = JSON.stringify(marker('totals', '2026-12-10', RUN_1, overrides))
    expect(() => parseSuccessMarker(LOCATION, run, body)).toThrow(error)
  })
})

describe('listRunsWithSuccess', () => {
  it('lists only runs with a _SUCCESS marker inside the lookback window', async () => {
    const store = fakeObjectStore()
    putRun(store, 'totals', '2026-12-08', RUN_1)
    putRun(store, 'totals', '2026-12-09', RUN_1)
    putRun(store, 'totals', '2026-12-10', RUN_1)
    putRun(store, 'totals', '2026-12-10', RUN_2, { success: false })
    putRun(store, 'downloaders', '2026-12-10', RUN_2)
    store.objects.set(`lfx-test/lfx-aggregates/users/date=2026-12-10/run=${RUN_1}/_SUCCESS`, '{}')

    const runs = await listRunsWithSuccess(store, LOCATION, '2026-12-09')

    expect(runs).toEqual([
      runAt('totals', '2026-12-09', RUN_1),
      runAt('totals', '2026-12-10', RUN_1),
      runAt('downloaders', '2026-12-10', RUN_2),
    ])
  })
})

describe.skipIf(!HAVE_DB)('discoverRuns', () => {
  let db: LedgerTestDb
  let store: FakeObjectStore

  beforeAll(async () => {
    db = await createLedgerTestDb('discovery')
  })

  afterAll(async () => {
    await db?.close()
  })

  beforeEach(async () => {
    await resetLedger(db.qx)
    store = fakeObjectStore()
  })

  it('records new runs once and skips unreadable markers', async () => {
    putRun(store, 'totals', '2026-12-10', RUN_1)
    putRun(store, 'company_attributes', '2026-12-10', RUN_1, {
      marker: { downloads_count: null, packages: null },
    })
    putRun(store, 'versions', '2026-12-10', RUN_1, { marker: { export_id: RUN_2 } })

    const first = await discoverRuns(db.qx, store, LOCATION, '2026-12-01')
    const second = await discoverRuns(db.qx, store, LOCATION, '2026-12-01')

    expect(first).toEqual({ found: 3, inserted: 2, superseded: 0, invalid: 1 })
    expect(second).toEqual({ found: 3, inserted: 0, superseded: 0, invalid: 1 })
    expect(await ledgerStatuses(db.qx)).toEqual({
      [`company_attributes 2026-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
      [`totals 2026-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
    })
  })

  it('stores each run in the partition of its export day', async () => {
    putRun(store, 'totals', '2026-12-09', RUN_1)
    putRun(store, 'totals', '2026-12-10', RUN_1)

    await discoverRuns(db.qx, store, LOCATION, '2026-12-01')

    const rows = await db.qx.select(
      `SELECT tableoid::regclass::text AS partition, day::text AS day
       FROM scarf_lfx_import_ledger ORDER BY day`,
    )
    expect(rows).toEqual([
      { partition: 'scarf_lfx_import_ledger_p20261209', day: '2026-12-09' },
      { partition: 'scarf_lfx_import_ledger_p20261210', day: '2026-12-10' },
    ])
  })

  it('supersedes the older pending run when a newer run of the same table and day appears', async () => {
    putRun(store, 'totals', '2026-12-10', RUN_1)
    await discoverRuns(db.qx, store, LOCATION, '2026-12-01')
    putRun(store, 'totals', '2026-12-10', RUN_2)

    const result = await discoverRuns(db.qx, store, LOCATION, '2026-12-01')

    expect(result).toEqual({ found: 2, inserted: 1, superseded: 1, invalid: 0 })
    expect(await ledgerStatuses(db.qx)).toEqual({
      [`totals 2026-12-10 ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
      [`totals 2026-12-10 ${RUN_2}`]: { status: 'pending', supersededBy: null },
    })
  })
})
