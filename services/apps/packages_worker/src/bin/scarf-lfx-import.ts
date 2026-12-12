import { TinybirdClient } from '@crowd/database'
import { getServiceLogger } from '@crowd/logging'

import { getPackagesTinybirdToken, getScarfLfxImportConfig } from '../config'
import { getPackagesDb } from '../db'
import { runScarfLfxImport } from '../scarf-lfx'
import { createObjectStore, createS3Client, parseS3Uri } from '../scarf-lfx/s3'

const log = getServiceLogger()

const JOB_POLL_MS = 5000

let shuttingDown = false

const shutdown = async () => {
  if (shuttingDown) return
  shuttingDown = true
  log.info('Shutting down scarf-lfx-import...')
}

process.on('SIGINT', shutdown)
process.on('SIGTERM', shutdown)

const main = async () => {
  log.info('scarf-lfx-import starting...')

  const config = getScarfLfxImportConfig()
  const location = parseS3Uri(config.s3.uri)

  const qx = await getPackagesDb()
  await qx.selectOne('SELECT 1')
  log.info('Connected to packages-db.')

  log.info(
    {
      bucket: location.bucket,
      prefix: location.prefix,
      concurrency: config.concurrency,
      lookbackDays: config.lookbackDays,
    },
    'Starting scarf-lfx-import loops',
  )

  await runScarfLfxImport(
    {
      qx,
      location,
      store: createObjectStore(createS3Client(config.s3)),
      tinybird: new TinybirdClient(getPackagesTinybirdToken()),
      presignTtlSec: config.s3.presignTtlSec,
      jobTimeoutSec: config.jobTimeoutSec,
      jobPollMs: JOB_POLL_MS,
      now: () => new Date(),
      isShuttingDown: () => shuttingDown,
      sleep: (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
    },
    config,
    () => shuttingDown,
  )

  log.info('scarf-lfx-import stopped.')
  process.exit(0)
}

main().catch((err) => {
  log.error({ err }, 'scarf-lfx-import fatal error')
  process.exit(1)
})
