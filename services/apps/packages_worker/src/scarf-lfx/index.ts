import { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import { getServiceChildLogger } from '@crowd/logging'

import { discoverRuns, subtractDays } from './discovery'
import { ImportDeps, LostClaimError, importRun } from './importer'
import { claimNextRun, markDone, markFailed, releaseClaim } from './ledger'
import { ObjectStore } from './s3'
import { S3Location, ScarfLfxImportConfig } from './types'

const log = getServiceChildLogger('scarf-lfx-import')

interface WorkerDeps extends ImportDeps {
  location: S3Location
  sleep: (ms: number) => Promise<void>
}

export type ProcessOutcome = 'idle' | 'done' | 'failed' | 'lost' | 'released'

export async function processNextRun(
  deps: ImportDeps,
  config: Pick<
    ScarfLfxImportConfig,
    'maxAttempts' | 'leaseMinutes' | 'retryDelaySec' | 'lookbackDays'
  >,
): Promise<ProcessOutcome> {
  const run = await claimNextRun(deps.qx, {
    maxAttempts: config.maxAttempts,
    leaseMinutes: config.leaseMinutes,
    sinceDay: subtractDays(today(deps.now()), config.lookbackDays),
  })
  if (!run) return 'idle'

  const logContext = {
    table: run.table,
    day: run.day,
    exportId: run.exportId,
    attempt: run.attempts,
  }

  try {
    const result = await importRun(deps, run)
    if (!(await markDone(deps.qx, run, result))) {
      log.warn(logContext, 'Import finished but the claim was taken over; not marking done')
      return 'lost'
    }
    log.info({ ...logContext, ...result }, 'Run imported')
    return 'done'
  } catch (err) {
    if (err instanceof LostClaimError) {
      log.warn({ ...logContext, err }, 'Claim lost during import')
      return 'lost'
    }
    if (deps.isShuttingDown()) {
      await releaseClaim(deps.qx, run)
      log.info({ ...logContext, err }, 'Shutting down; claim released')
      return 'released'
    }
    log.error({ ...logContext, err }, 'Run import failed')
    await markFailed(deps.qx, run, err, config.retryDelaySec)
    return 'failed'
  }
}

function today(now: Date): string {
  return now.toISOString().slice(0, 10)
}

export async function runDiscoveryOnce(
  qx: QueryExecutor,
  store: ObjectStore,
  location: S3Location,
  lookbackDays: number,
  now: Date,
) {
  const result = await discoverRuns(qx, store, location, subtractDays(today(now), lookbackDays))
  log.info(result, 'Discovery pass finished')
  return result
}

async function discoveryLoop(
  deps: WorkerDeps,
  config: ScarfLfxImportConfig,
  isShuttingDown: () => boolean,
): Promise<void> {
  while (!isShuttingDown()) {
    try {
      await runDiscoveryOnce(deps.qx, deps.store, deps.location, config.lookbackDays, deps.now())
    } catch (err) {
      log.error({ err }, 'Discovery pass failed')
    }
    await sleepUnlessShuttingDown(deps, config.discoveryIntervalSec * 1000, isShuttingDown)
  }
}

async function importLoop(
  deps: WorkerDeps,
  config: ScarfLfxImportConfig,
  isShuttingDown: () => boolean,
): Promise<void> {
  while (!isShuttingDown()) {
    let outcome: ProcessOutcome
    try {
      outcome = await processNextRun(deps, config)
    } catch (err) {
      log.error({ err }, 'Import loop error')
      outcome = 'idle'
    }
    if (outcome === 'idle') {
      await sleepUnlessShuttingDown(deps, config.idleSleepSec * 1000, isShuttingDown)
    }
  }
}

async function sleepUnlessShuttingDown(
  deps: Pick<WorkerDeps, 'sleep'>,
  totalMs: number,
  isShuttingDown: () => boolean,
): Promise<void> {
  const stepMs = 1000
  for (let waited = 0; waited < totalMs && !isShuttingDown(); waited += stepMs) {
    await deps.sleep(Math.min(stepMs, totalMs - waited))
  }
}

export async function runScarfLfxImport(
  deps: WorkerDeps,
  config: ScarfLfxImportConfig,
  isShuttingDown: () => boolean,
): Promise<void> {
  const importers = Array.from({ length: config.concurrency }, () =>
    importLoop(deps, config, isShuttingDown),
  )
  await Promise.all([discoveryLoop(deps, config, isShuttingDown), ...importers])
}
