// 运行连接的两件维护：busy_timeout 与按大小的 WAL checkpoint。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createEventBackend, WAL_CHECKPOINT_BYTES, WAL_CHECKPOINT_EVERY } from '../lib/backend-sqlite.js'
import { BUSY_TIMEOUT_MS } from '../lib/schema.js'
import { tempDb, cleanup } from './helpers.mjs'

function open(dbPath, extra = {}) {
  return createEventBackend({ path: dbPath, migrate: true, ...extra })
}

test('运行连接默认 busy_timeout 与迁移路径同值', () => {
  const dbPath = tempDb()
  const backend = open(dbPath)
  try {
    const row = backend.db.prepare('PRAGMA busy_timeout').get()
    assert.equal(Number(row.timeout), BUSY_TIMEOUT_MS)
    // 显式配置能覆盖：测试要短窗口，别每个用例都等 5 秒
    const quick = open(dbPath, { busyTimeoutMs: 250 })
    try {
      assert.equal(Number(quick.db.prepare('PRAGMA busy_timeout').get().timeout), 250)
    } finally {
      quick.close()
    }
  } finally {
    backend.close()
    cleanup(dbPath)
  }
})

test('另一个连接持有写锁时，运行连接按 busy_timeout 等待而不是立刻 SQLITE_BUSY', () => {
  const dbPath = tempDb()
  const holder = open(dbPath)
  const waiter = open(dbPath, { busyTimeoutMs: 300 })
  try {
    holder.db.exec('BEGIN IMMEDIATE')
    const started = Date.now()
    let error
    try {
      waiter.append({ name: 'app.lock.test', payload: { n: 1 } })
    } catch (caught) {
      error = caught
    }
    const waited = Date.now() - started
    assert.ok(error, '锁没放，写入该失败')
    assert.match(String(error.message), /SQLITE_BUSY|database is locked/i)
    assert.ok(waited >= 250, `该等满 busy_timeout 才失败，实际 ${waited}ms`)
  } finally {
    try {
      holder.db.exec('ROLLBACK')
    } catch {
      // 已经回滚过就算了
    }
    waiter.close()
    holder.close()
    cleanup(dbPath)
  }
})

test('WAL 超过阈值时在 publish 路径上触发 checkpoint，-wal 变小', () => {
  const dbPath = tempDb()
  // 阈值收到 4KB、每写一次就检查，测试里几十毫秒攒出一次真 checkpoint
  const backend = open(dbPath, { walCheckpointBytes: 4096, walCheckpointEvery: 1 })
  try {
    const blob = 'x'.repeat(1024)
    let previous = backend.walSize()
    let shrankTo = null
    for (let i = 0; i < 16; i += 1) {
      backend.append({ name: 'app.wal.test', payload: { i, blob } })
      const size = backend.walSize()
      if (previous > 4096 && size < previous) shrankTo = size
      previous = size
    }
    assert.ok(backend.checkpoints >= 1, `该触发过 checkpoint，实际 ${backend.checkpoints} 次`)
    assert.ok(shrankTo !== null, '-wal 该被截小过')
    assert.ok(shrankTo < 4096, `checkpoint 后 -wal 该落回阈值下，实际 ${shrankTo}`)
    // 数据还在，checkpoint 不丢行
    const rows = backend.read({ topic: 'app.wal.test', fromSeq: 0, limit: 32 })
    assert.equal(rows.length, 16)
  } finally {
    backend.close()
    cleanup(dbPath)
  }
})

test('默认不每次写都 stat：阈值 64 次、检查计数攒够才触发', () => {
  assert.equal(WAL_CHECKPOINT_BYTES, 4 * 1024 * 1024)
  assert.equal(WAL_CHECKPOINT_EVERY, 64)
  const dbPath = tempDb()
  const backend = open(dbPath)
  try {
    for (let i = 0; i < 3; i += 1) backend.append({ name: 'app.wal.idle', payload: { i } })
    assert.equal(backend.checkpoints, 0, '默认节流下三次写入不该去看 -wal')
  } finally {
    backend.close()
    cleanup(dbPath)
  }
})

test('手动 checkpoint 默认 PASSIVE，没读者时顺手截断 -wal', () => {
  const dbPath = tempDb()
  const backend = open(dbPath)
  try {
    for (let i = 0; i < 8; i += 1) backend.append({ name: 'app.wal.manual', payload: { i, blob: 'y'.repeat(512) } })
    assert.ok(backend.walSize() > 0)
    const result = backend.checkpoint()
    assert.equal(result.busy, 0)
    assert.equal(backend.walSize(), 0)
  } finally {
    backend.close()
    cleanup(dbPath)
  }
})
