// EV-003 单次投递超时：超时算失败、走重试/死信；晚归不得二次写结果。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createEvents, CODES } from '../lib/index.js'
import { tempDb, cleanup, waitFor, sleep } from './helpers.mjs'

function open(dbPath) {
  const events = createEvents({ path: dbPath, migrate: true, warn: () => {} })
  events.defineEvent({ name: 'app.hourly.tick', version: 1, durability: 'durable' })
  events.defineEvent({ name: 'app.ping', version: 1, durability: 'volatile' })
  return events
}

test('正常投递在超时窗口内结束：ack 照走，不产生 EV-003', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    events.publish({ name: 'app.hourly.tick', payload: { n: 1 } })
    const sub = events.subscribe('app.hourly.tick', async () => {
      await sleep(20)
    }, {
      subscriberId: 'fast-sub',
      replay: { mode: 'all' },
      timeoutMs: 500,
    })
    await waitFor(() => events.backend.subscriberCursor('fast-sub') === 1)
    assert.deepEqual(sub.errors, [])
    assert.equal(events.backend.attemptOf('fast-sub', 1).attempt, 0)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('超时按失败进重试，错误码 EV-003 带 topic + subscriberId + 毫秒', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    events.publish({ name: 'app.hourly.tick', payload: { hang: true } })
    let calls = 0
    const sub = events.subscribe('app.hourly.tick', () => {
      calls += 1
      return new Promise(() => {}) // 永不结束，只能靠超时闸
    }, {
      subscriberId: 'slow-sub',
      replay: { mode: 'all' },
      timeoutMs: 25,
      retry: { max: 3, backoff: { delays: [5, 5, 5] } },
    })

    await waitFor(() => sub.errors.some((item) => item.code === CODES.TIMEOUT))
    const timeoutError = sub.errors.find((item) => item.code === CODES.TIMEOUT).error
    assert.match(timeoutError.message, /^\[EV-003\]/)
    assert.match(timeoutError.message, /topic=app\.hourly\.tick/)
    assert.match(timeoutError.message, /subscriberId=slow-sub/)
    assert.match(timeoutError.message, /25ms/)
    assert.equal(timeoutError.details.timeoutMs, 25)
    assert.equal(timeoutError.details.topic, 'app.hourly.tick')
    assert.equal(timeoutError.details.subscriberId, 'slow-sub')

    // 失败落进 dsh_attempt，nextRetryAt 被排上
    await waitFor(() => events.backend.attemptOf('slow-sub', 1).attempt >= 1)
    const attempt = events.backend.attemptOf('slow-sub', 1)
    assert.equal(attempt.dead, false)
    assert.ok(attempt.nextRetryAt, '超时后该排重试')
    assert.ok(calls >= 1)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('一直超时会走完重试并转死信', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    events.publish({ name: 'app.hourly.tick', payload: { hang: true } })
    const deads = []
    events.subscribe('app.hourly.tick', () => new Promise(() => {}), {
      subscriberId: 'always-slow',
      replay: { mode: 'all' },
      timeoutMs: 10,
      retry: { max: 2, backoff: { delays: [5, 5] } },
      onDead: (error, event) => deads.push({ code: error.code, seq: event.seq }),
    })
    await waitFor(() => deads.length === 1, { timeout: 3000 })
    assert.equal(deads[0].code, CODES.DEAD)
    assert.equal(events.backend.attemptOf('always-slow', 1).dead, true)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('超时后 handler 晚归：不 ack、不二次写结果', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    events.publish({ name: 'app.hourly.tick', payload: { late: true } })
    let calls = 0
    const sub = events.subscribe('app.hourly.tick', async () => {
      calls += 1
      await sleep(150) // 远超 20ms 的超时闸
    }, {
      subscriberId: 'late-sub',
      replay: { mode: 'all' },
      timeoutMs: 20,
      // 重试推到一分钟以后：这段时间里只该有「晚归」这一件事，不该有第二次投递。
      retry: { max: 3, backoff: { delays: [60_000] } },
    })

    await waitFor(() => sub.errors.some((item) => item.code === CODES.TIMEOUT))
    // 等到 handler 真正晚归之后再验：如果晚归触发 ack，游标会变成 1。
    await sleep(220)
    assert.equal(calls, 1, '超时后不该马上重投')
    assert.equal(events.backend.subscriberCursor('late-sub') ?? 0, 0, '晚归不得 ack')
    assert.equal(events.backend.attemptOf('late-sub', 1).attempt, 1, 'attempt 仍只记超时那一次')
    assert.equal(sub.errors.filter((item) => item.code === CODES.TIMEOUT).length, 1)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('volatile 投递同样吃超时：EV-003 记进订阅者 errors，publish 不抛', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    const sub = events.subscribe('app.ping', () => new Promise(() => {}), {
      subscriberId: 'volatile-slow',
      timeoutMs: 20,
    })
    assert.doesNotThrow(() => events.publish({ name: 'app.ping', payload: { n: 1 } }))
    await waitFor(() => sub.errors.some((item) => item.code === CODES.TIMEOUT))
    const timeoutError = sub.errors.find((item) => item.code === CODES.TIMEOUT).error
    assert.match(timeoutError.message, /topic=app\.ping/)
    assert.match(timeoutError.message, /20ms/)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('timeoutMs 0 关掉超时闸：挂死的 handler 不报 EV-003', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    events.publish({ name: 'app.hourly.tick', payload: {} })
    const sub = events.subscribe('app.hourly.tick', () => new Promise(() => {}), {
      subscriberId: 'no-timeout',
      replay: { mode: 'all' },
      timeoutMs: 0,
    })
    await sleep(120)
    assert.deepEqual(sub.errors, [])
    assert.equal(events.backend.attemptOf('no-timeout', 1).attempt, 0)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})
