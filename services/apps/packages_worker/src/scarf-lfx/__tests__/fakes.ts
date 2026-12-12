import { TinybirdJob, TinybirdJobResponse } from '@crowd/database'

import { TinybirdApi } from '../importer'
import { ObjectStore } from '../s3'

export interface FakeParquet {
  rows: number
  columns: string[]
}

export interface FakeObjectStore extends ObjectStore {
  objects: Map<string, string>
  parquet: Map<string, FakeParquet>
}

export function fakeObjectStore(): FakeObjectStore {
  const objects = new Map<string, string>()
  const parquet = new Map<string, FakeParquet>()
  return {
    objects,
    parquet,
    async *listKeys(bucket, prefix, startAfter) {
      const keys = [...objects.keys()]
        .filter((k) => k.startsWith(`${bucket}/`))
        .map((k) => k.slice(bucket.length + 1))
        .filter((k) => k.startsWith(prefix) && (!startAfter || k > startAfter))
        .sort()
      for (const key of keys) yield key
    },
    async getText(bucket, key) {
      const body = objects.get(`${bucket}/${key}`)
      if (body === undefined) throw new Error(`NoSuchKey: ${bucket}/${key}`)
      return body
    },
    async presignGet(bucket, key, ttlSec) {
      return `https://s3.test/${bucket}/${key}?X-Amz-Expires=${ttlSec}`
    },
    async inspectParquet(bucket, key) {
      const file = parquet.get(`${bucket}/${key}`)
      if (!file) throw new Error(`NoSuchKey: ${bucket}/${key}`)
      return { rows: file.rows, columns: file.columns }
    },
  }
}

export interface ImportCall {
  name: string
  url: string
  options: { mode: 'append' | 'replace'; format?: string; replaceCondition?: string }
}

export interface FakeTinybird extends TinybirdApi {
  imports: ImportCall[]
  sql: string[]
  jobs: TinybirdJob[]
  answer: (sql: string) => Record<string, unknown>[]
}

export function fakeTinybird(answer: (sql: string) => Record<string, unknown>[]): FakeTinybird {
  const fake: FakeTinybird = {
    imports: [],
    sql: [],
    jobs: [
      {
        id: 'job-1',
        status: 'done',
        quarantine_rows: 0,
        invalid_lines: 0,
        statistics: { row_count: 4 },
      },
    ],
    answer,
    async importDatasourceFromUrl(name, url, options) {
      fake.imports.push({ name, url, options })
      return {
        id: 'job-1',
        job_id: 'job-1',
        job_url: 'https://tb.test/v0/jobs/job-1',
        status: 'waiting',
      } as TinybirdJobResponse
    },
    async getJob() {
      return fake.jobs.length > 1 ? (fake.jobs.shift() as TinybirdJob) : fake.jobs[0]
    },
    async executeSql<T>(sql: string): Promise<T> {
      fake.sql.push(sql)
      return { data: fake.answer(sql) } as T
    },
  }
  return fake
}
