// 订阅侧：重放、游标、重启续投、通配匹配、退避、死信。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createEvents, computeRetryDelay, DEFAULT_RETRY, CODES } from '../lib/index.js'
import { tempDb, cleanup, waitFor, sleep } from './helpers.mjs'

function open(dbPath) {
  const events = createEvents({ path: dbPath, migrate: true })
  events.defineEvent({ name: 'app.hourly.tick', version: 1, durability: 'durable' })
  events.defineEvent({ name: 'app.daily.tick', version: 1, durability: 'durable' })
  events.defineEvent({ name: 'order.published', version: 1, durability: 'durable' })
  events.defineEvent({ name: 'app.ping', version: 1, durability: 'volatile' })
  events.defineEvent({ name: 'dsh.dead', version: 1, durability: 'durable' })
  return events
}

test('durable 写入后按游标重放，ack 把游标推到末尾', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    events.publish({ name: 'app.hourly.tick', payload: { n: 1 } })
    events.publish({ name: 'app.hourly.tick', payload: { n: 2 } })
    events.publish({ name: 'app.daily.tick', payload: { n: 3 } })

    const got = []
    const sub = events.subscribe('app.*', (event) => got.push(event.seq), {
      subscriberId: 'replay-all',
      replay: { mode: 'all' },
    })
    await waitFor(() => got.length === 3)
    assert.deepEqual(got, [1, 2, 3])
    assert.equal(events.backend.subscriberCursor('replay-all'), 3)
    sub.stop()
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('replay=none 只接新事件，不重放历史', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    events.publish({ name: 'app.hourly.tick', payload: { n: 1 } })
    const got = []
    events.subscribe('app.*', (event) => got.push(event.seq), { subscriberId: 'only-new' })
    await sleep(30)
    assert.deepEqual(got, [])
    events.publish({ name: 'app.hourly.tick', payload: { n: 2 } })
    await waitFor(() => got.length === 1)
    assert.deepEqual(got, [2])
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('重启后端后游标还在，从 lastAckSeq+1 续投', async () => {
  const dbPath = tempDb()
  const first = open(dbPath)
  first.publish({ name: 'app.hourly.tick', payload: { n: 1 } })
  first.publish({ name: 'app.hourly.tick', payload: { n: 2 } })
  const seen = []
  first.subscribe('app.*', (event) => seen.push(event.seq), { subscriberId: 'durable-sub', replay: { mode: 'all' } })
  await waitFor(() => seen.length === 2)
  assert.equal(first.backend.subscriberCursor('durable-sub'), 2)
  first.close()

  const second = open(dbPath)
  try {
    second.publish({ name: 'app.hourly.tick', payload: { n: 3 } })
    const after = []
    // 同一个 subscriberId，这是「重启后续投」的关键
    second.subscribe('app.*', (event) => after.push(event.seq), { subscriberId: 'durable-sub' })
    await waitFor(() => after.length === 1)
    assert.deepEqual(after, [3], '只该收到重启后新增的那条')
    assert.equal(second.backend.subscriberCursor('durable-sub'), 3)
  } finally {
    second.close()
    cleanup(dbPath)
  }
})

test('通配订阅 app.* 能匹配多层，不串到别的命名空间', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    const got = []
    events.subscribe('app.*', (event) => got.push(event.name), { subscriberId: 'wild' })
    events.publish({ name: 'app.hourly.tick', payload: {} })
    events.publish({ name: 'order.published', payload: {} })
    events.publish({ name: 'app.daily.tick', payload: {} })
    await waitFor(() => got.length === 2)
    assert.deepEqual(got, ['app.hourly.tick', 'app.daily.tick'])
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('同一个 pattern 同时匹配 durable 和 volatile 时两条路都走', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    const got = []
    events.subscribe('app.*', (event) => got.push(`${event.name}:${event.durability}`), { subscriberId: 'mixed' })
    events.publish({ name: 'app.ping', payload: {} })
    events.publish({ name: 'app.hourly.tick', payload: {} })
    await waitFor(() => got.length === 2)
    assert.deepEqual(got.sort(), ['app.hourly.tick:durable', 'app.ping:volatile'])
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('handler 抛错后按退避重试，成功就 ack', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    events.publish({ name: 'app.hourly.tick', payload: { once: true } })
    const calls = []
    events.subscribe(
      'app.*',
      () => {
        calls.push(Date.now())
        if (calls.length < 3) throw new Error(`第 ${calls.length} 次失败`)
      },
      {
        subscriberId: 'retry-sub',
        replay: { mode: 'all' },
        retry: { max: 3, backoff: { delays: [10, 40, 80] } },
      },
    )
    await waitFor(() => calls.length === 3)
    await waitFor(() => events.backend.subscriberCursor('retry-sub') === 1)
    assert.ok(calls[1] - calls[0] >= 8, `第一次退避太短：${calls[1] - calls[0]}ms`)
    assert.ok(calls[2] - calls[1] >= 30, `第二次退避太短：${calls[2] - calls[1]}ms`)
    assert.equal(events.backend.attemptOf('retry-sub', 1).attempt, 0, '成功后 dsh_attempt 该清掉')
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('重试超过 3 次进 dead、抛 EV-004、不自动复活', async () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    events.publish({ name: 'app.hourly.tick', payload: { bad: true } })
    const calls = []
    const deads = []
    events.subscribe(
      'app.*',
      () => {
        calls.push(Date.now())
        throw new Error('永远失败')
      },
      {
        subscriberId: 'dead-sub',
        replay: { mode: 'all' },
        retry: { max: 3, backoff: { delays: [5, 5, 5] } },
        deadLetter: 'dsh.dead',
        onDead: (error, event) => deads.push({ code: error.code, seq: event.seq }),
      },
    )
    await waitFor(() => deads.length === 1)
    assert.equal(deads[0].code, CODES.DEAD)
    assert.equal(deads[0].seq, 1)
    assert.equal(calls.length, 4, '首次 + 3 次重试 = 4 次')

    const attempt = events.backend.attemptOf('dead-sub', 1)
    assert.equal(attempt.dead, true)
    assert.equal(attempt.attempt, 4)

    // 死信本身也是一条事件，落在 events 表里，名字用 dsh.dead
    const deadEvents = events.backend.read({ topic: 'dsh.dead', fromSeq: 0, limit: 10 })
    assert.equal(deadEvents.length, 1)
    assert.equal(deadEvents[0].payload.original.seq, 1)

    // 不自动复活：再等一会儿，调用次数不再涨
    await sleep(60)
    assert.equal(calls.length, 4)
    assert.equal(events.backend.subscriberCursor('dead-sub'), 1, '死信要 ack 掉，别挡队列')
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('退避算法：delays 数组和几何参数两种写法都认', () => {
  const minutes = [60_000, 300_000, 900_000]
  const policy = { max: 3, backoff: { baseMs: 200, factor: 2, capMs: 30_000, delays: minutes } }
  assert.equal(computeRetryDelay(policy, 0), 60_000)
  assert.equal(computeRetryDelay(policy, 1), 300_000)
  assert.equal(computeRetryDelay(policy, 2), 900_000)
  assert.equal(computeRetryDelay(policy, 9), 900_000, '超出数组就取最后一个')

  const geometric = { max: 3, backoff: { baseMs: 200, factor: 2, capMs: 30_000 } }
  assert.deepEqual(
    [0, 1, 2, 3, 20].map((attempt) => computeRetryDelay(geometric, attempt)),
    [200, 400, 800, 1600, 30_000],
  )
})

test('发布未注册的事件名抛 EV-007，跟注册冲突分开', () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    assert.throws(
      () => events.publish({ name: 'nope.nothing', payload: {} }),
      (error) => error.code === CODES.PUBLISH && /未注册/.test(error.message),
    )
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('指定版本发布但版本没注册，也抛 EV-007', () => {
  const dbPath = tempDb()
  const events = open(dbPath)
  try {
    assert.throws(
      () => events.publish({ name: 'app.hourly.tick', version: 9, payload: {} }),
      (error) => error.code === CODES.PUBLISH && /版本不匹配/.test(error.message),
    )
    // 版本对得上就正常落库
    const ok = events.publish({ name: 'app.hourly.tick', version: 1, payload: {} })
    assert.equal(ok.seq, 1)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('默认退避就是 1 / 5 / 15 分钟', () => {
  assert.deepEqual(DEFAULT_RETRY.backoff.delays, [60_000, 300_000, 900_000])
  assert.equal(DEFAULT_RETRY.max, 3)
  assert.deepEqual(
    [0, 1, 2, 5].map((attempt) => computeRetryDelay(DEFAULT_RETRY, attempt)),
    [60_000, 300_000, 900_000, 900_000],
  )
})
