// volatile 配 replay 的启动告警：提醒但别抛错、别阻断订阅。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createEvents } from '../lib/index.js'
import { tempDb, cleanup, waitFor, sleep } from './helpers.mjs'

function open(dbPath, warns) {
  const events = createEvents({ path: dbPath, migrate: true, warn: (message) => warns.push(message) })
  events.defineEvent({ name: 'app.ping', version: 1, durability: 'volatile' })
  events.defineEvent({ name: 'app.tick', version: 1, durability: 'durable' })
  return events
}

test('volatile 订阅要 replay=all：warn 一条说清不落盘，订阅照常生效', async () => {
  const dbPath = tempDb()
  const warns = []
  const events = open(dbPath, warns)
  try {
    const got = []
    const sub = events.subscribe('app.ping', (event) => got.push(event.payload), {
      subscriberId: 'volatile-replay-all',
      replay: { mode: 'all' },
    })
    assert.equal(warns.length, 1, `该恰好告警一次：${warns.join(' | ')}`)
    assert.match(warns[0], /volatile 事件不落盘/)
    assert.match(warns[0], /replay=all 不会有历史/)
    assert.match(warns[0], /app\.ping/)

    // 告警不阻断：订阅之后的 volatile 事件照样收到
    events.publish({ name: 'app.ping', payload: { n: 1 } })
    await waitFor(() => got.length === 1)
    assert.deepEqual(got, [{ n: 1 }])
    sub.stop()
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('volatile 订阅要 replay=window 也告警', async () => {
  const dbPath = tempDb()
  const warns = []
  const events = open(dbPath, warns)
  try {
    events.subscribe('app.ping', () => {}, { subscriberId: 'volatile-replay-window', replay: { mode: 'window', ms: 60_000 } })
    assert.equal(warns.length, 1)
    assert.match(warns[0], /replay=window/)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('durable 订阅要 replay：不告警', async () => {
  const dbPath = tempDb()
  const warns = []
  const events = open(dbPath, warns)
  try {
    events.publish({ name: 'app.tick', payload: { n: 1 } })
    const got = []
    events.subscribe('app.tick', (event) => got.push(event.seq), {
      subscriberId: 'durable-replay',
      replay: { mode: 'all' },
    })
    await waitFor(() => got.length === 1)
    assert.deepEqual(warns, [])
    assert.deepEqual(got, [1])
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('replay 缺省、空对象、none：都不告警，空对象按 none 处理', async () => {
  const dbPath = tempDb()
  const warns = []
  const events = open(dbPath, warns)
  try {
    events.subscribe('app.ping', () => {}, { subscriberId: 'no-replay-default' })
    events.subscribe('app.ping', () => {}, { subscriberId: 'no-replay-empty', replay: {} })
    events.subscribe('app.ping', () => {}, { subscriberId: 'no-replay-none', replay: { mode: 'none' } })
    assert.deepEqual(warns, [])
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('pattern 同时命中 durable 和 volatile：不算纯 volatile，不告警', async () => {
  const dbPath = tempDb()
  const warns = []
  const events = open(dbPath, warns)
  try {
    events.subscribe('app.*', () => {}, { subscriberId: 'mixed-pattern', replay: { mode: 'all' } })
    assert.deepEqual(warns, [])
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('空 replay 不会被当成非法 mode 抛错', async () => {
  const dbPath = tempDb()
  const warns = []
  const events = open(dbPath, warns)
  try {
    assert.doesNotThrow(() => events.subscribe('app.tick', () => {}, { subscriberId: 'empty-object', replay: {} }))
    await sleep(10)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})
