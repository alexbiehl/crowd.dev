import fs from 'fs'
import path from 'path'

import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getDbInstance } from '@crowd/database'

import { DiscoveredRun, LfxTable } from '../types'

export const HAVE_DB =
  !!process.env.CROWD_PACKAGES_DB_WRITE_HOST &&
  !!process.env.CROWD_PACKAGES_DB_PORT &&
  !!process.env.CROWD_PACKAGES_DB_USERNAME &&
  !!process.env.CROWD_PACKAGES_DB_DATABASE &&
  !!process.env.CROWD_PACKAGES_DB_PASSWORD

const MIGRATION = path.resolve(
  __dirname,
  '../../../../../../backend/src/osspckgs/migrations/V1797082870__scarf_lfx_import_ledger.sql',
)

export interface LedgerTestDb {
  qx: QueryExecutor
  close(): Promise<void>
}

function connectionConfig(schema: string) {
  return {
    host: process.env.CROWD_PACKAGES_DB_WRITE_HOST,
    port: Number(process.env.CROWD_PACKAGES_DB_PORT),
    database: process.env.CROWD_PACKAGES_DB_DATABASE,
    user: process.env.CROWD_PACKAGES_DB_USERNAME,
    password: process.env.CROWD_PACKAGES_DB_PASSWORD,
    options: `-c search_path=${schema}`,
    max: 20,
  }
}

// Each suite gets its own schema so it never touches ledger rows in a shared packages-db.
export async function createLedgerTestDb(suite: string): Promise<LedgerTestDb> {
  const schema = `scarf_lfx_test_${suite}_${process.pid}`
  const pgp = getDbInstance()
  const admin = pgp(connectionConfig('public'))
  await admin.none(`DROP SCHEMA IF EXISTS ${schema} CASCADE; CREATE SCHEMA ${schema}`)

  const main = pgp(connectionConfig(schema))
  await main.none(fs.readFileSync(MIGRATION, 'utf8'))

  return {
    qx: pgpQx(main),
    async close() {
      await admin.none(`DROP SCHEMA IF EXISTS ${schema} CASCADE`)
      await Promise.all([admin, main].map((db) => db.$pool.end()))
    },
  }
}

export async function resetLedger(qx: QueryExecutor): Promise<void> {
  await qx.result('TRUNCATE scarf_lfx_import_ledger')
}

export function discoveredRun(
  table: LfxTable,
  day: string,
  exportId: string,
  overrides: Partial<DiscoveredRun> = {},
): DiscoveredRun {
  const runPrefix = `s3://lfx-test/lfx-aggregates/${table}/date=${day}/run=${exportId}`
  return {
    day,
    table,
    exportId,
    dataUri: `${runPrefix}/data.parquet`,
    successUri: `${runPrefix}/_SUCCESS`,
    rows: 4,
    downloadsCount: 29,
    packages: 2,
    format: 'parquet',
    source: 'analytics.events_clean',
    job: 'data-utils lfx-aggregates-export',
    exportDurationMs: 1200,
    exportedAt: '2026-12-11T03:00:00Z',
    ...overrides,
  }
}

export async function ledgerStatuses(
  qx: QueryExecutor,
): Promise<Record<string, { status: string; supersededBy: string | null }>> {
  const rows: { key: string; status: string; supersededBy: string | null }[] = await qx.select(
    `SELECT table_name || ' ' || day::text || ' ' || export_id AS key, status,
            superseded_by AS "supersededBy"
     FROM scarf_lfx_import_ledger ORDER BY key`,
  )
  return Object.fromEntries(
    rows.map((r) => [r.key, { status: r.status, supersededBy: r.supersededBy }]),
  )
}
