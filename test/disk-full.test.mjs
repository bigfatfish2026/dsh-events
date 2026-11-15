// EV-005 磁盘满退让：mock 后端抛 SQLITE_FULL，不真把盘写满。
//
// 覆盖磁盘满退让：识别 → 停止 publish（快速失败、不排队）→ 泵暂停不推位点 →
// 探针恢复后从原位续投、不重复 ack；volatile 不受影响；进/出日志各一条。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createEvents, createEventBackend, CODES, isDiskFullError, describeDiskFull } from '../lib/index.js'
import { tempDb, cleanup, waitFor, sleep } from './helpers.mjs'

function sqliteFullError() {
  const error = new Error('database or disk is full')
  error.code = 'ERR_SQLITE_ERROR'
  error.errcode = 13
  error.errstr = 'database or disk is full'
  return error
}

function patternToRegExp(pattern) {
  const source = String(pattern)
    .split('*')
    .map((part) => part.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'))
    .join('.*')
  return new RegExp(`^${source}$`)
}

/**
 * 最小 mock 后端：只实现 index.js 真会用到的那几个口。full=true 时 append /
 * fail / ack / probeWritable 都抛 SQLITE_FULL，等价于磁盘满。
 */
function createMockBackend() {
  const rows = []
  const cursors = new Map()
  const attempts = new Map()
  const calls = { append: 0, ack: [], fail: [], probe: 0, read: 0, initCursor: 0 }
  let seq = 0
  // 默认满：每个用例都从「磁盘满」开场，恢复用 setFull(false) 显式切。
  let full = true

  const key = (id, s) => `${id}\u0000${s}`

  return {
    calls,
    setFull(value) {
      full = value
    },
    seed(name, payload = {}) {
      seq += 1
      const row = {
        seq,
        eventId: `seed-${seq}`,
        name,
        version: 1,
        durability: 'durable',
        payload,
        createdAt: Date.now(),
      }
      rows.push(row)
      return row
    },
    append(record) {
      calls.append += 1
      if (full) throw sqliteFullError()
      seq += 1
      rows.push({
        seq,
        eventId: record.eventId,
        name: record.name,
        version: record.version,
        durability: 'durable',
        payload: record.payload,
        createdAt: record.createdAt,
      })
      return seq
    },
    read(q = {}) {
      calls.read += 1
      const re = patternToRegExp(q.topic)
      const from = Number.isFinite(q.fromSeq) ? Number(q.fromSeq) : 0
      const limit = Number.isFinite(q.limit) ? Math.max(1, Number(q.limit)) : 100
      return rows
        .filter((row) => re.test(row.name) && row.seq >= from)
        .sort((a, b) => a.seq - b.seq)
        .slice(0, limit)
        .map((row) => ({ ...row }))
    },
    ack(subscriberId, s) {
      calls.ack.push({ subscriberId, seq: s })
      if (full) throw sqliteFullError()
      cursors.set(subscriberId, Math.max(cursors.get(subscriberId) ?? 0, s))
    },
    fail(subscriberId, s, _error, opts = {}) {
      calls.fail.push({ subscriberId, seq: s, opts })
      if (full) throw sqliteFullError()
      const current = attempts.get(key(subscriberId, s)) ?? { attempt: 0, nextRetryAt: null, dead: false }
      const next = {
        attempt: current.attempt + 1,
        nextRetryAt: opts.nextRetryAt ? new Date(opts.nextRetryAt).toISOString() : null,
        dead: Boolean(opts.dead),
      }
      attempts.set(key(subscriberId, s), next)
      return next.attempt
    },
    subscriberCursor(subscriberId) {
      return cursors.get(subscriberId)
    },
    initSubscriberCursor(subscriberId, s) {
      calls.initCursor += 1
      if (full) throw sqliteFullError()
      if (!cursors.has(subscriberId)) cursors.set(subscriberId, Number(s))
    },
    lastSeq() {
      return seq
    },
    attemptOf(subscriberId, s) {
      return attempts.get(key(subscriberId, s)) ?? { attempt: 0, nextRetryAt: null, dead: false }
    },
    probeWritable() {
      calls.probe += 1
      if (full) throw sqliteFullError()
      return true
    },
    close() {},
    get path() {
      return ':mock:'
    },
  }
}

function open(mock, extra = {}) {
  const logs = { warn: [], info: [] }
  const events = createEvents({
    backend: mock,
    warn: (message) => logs.warn.push(String(message)),
    info: (message) => logs.info.push(String(message)),
    ...extra,
  })
  events.defineEvent({ name: 'task.done', version: 1, durability: 'durable' })
  events.defineEvent({ name: 'ping.tick', version: 1, durability: 'volatile' })
  return { events, logs }
}

test('识别磁盘满：SQLITE_FULL / SQLITE_IOERR 子码 / ENOSPC / 错误信息，BUSY 不算', () => {
  const full = sqliteFullError()
  assert.equal(isDiskFullError(full), true)
  assert.equal(isDiskFullError({ errcode: 778, message: 'disk I/O error' }), true, 'SQLITE_IOERR_WRITE 低八位是 10')
  assert.equal(isDiskFullError({ code: 'ENOSPC', message: 'no space left on device' }), true)
  assert.equal(isDiskFullError(new Error('database or disk is full')), true)
  assert.equal(isDiskFullError({ errcode: 5, message: 'database is locked' }), false, 'SQLITE_BUSY 不退让')

  const detail = describeDiskFull(full)
  assert.equal(detail.sqliteCode, 'SQLITE_FULL(13)')
  assert.equal(detail.errcode, 13)
  assert.equal(detail.errstr, 'database or disk is full')
})

test('publish 遇磁盘满：抛 EV-005 带 sqlite code + 库路径，进退让、不排队', () => {
  const mock = createMockBackend()
  const { events } = open(mock)
  try {
    let caught
    try {
      events.publish({ name: 'task.done', payload: { n: 1 } })
    } catch (error) {
      caught = error
    }
    assert.ok(caught, '磁盘满必须抛出来')
    assert.equal(caught.code, 'EV-005')
    assert.match(caught.message, /^\[EV-005\]/)
    assert.match(caught.message, /SQLITE_FULL\(13\)/)
    assert.match(caught.message, /:mock:/)
    assert.equal(caught.details.path, ':mock:')
    assert.equal(caught.details.sqliteCode, 'SQLITE_FULL(13)')
    assert.equal(caught.details.degraded, true)

    assert.equal(mock.calls.append, 1)
    assert.deepEqual(mock.calls.fail, [], '失败不该进重试队列')
    assert.equal(events.degraded, true)
    assert.equal(events.degradedInfo.sqliteCode, 'SQLITE_FULL(13)')
  } finally {
    events.close()
  }
})

test('退让期第二次 publish 快速失败：不再碰 backend，拒收次数累加', () => {
  const mock = createMockBackend()
  const { events } = open(mock)
  try {
    assert.throws(() => events.publish({ name: 'task.done', payload: { n: 1 } }), /EV-005/)
    const appendAfterFirst = mock.calls.append

    let second
    try {
      events.publish({ name: 'task.done', payload: { n: 2 } })
    } catch (error) {
      second = error
    }
    assert.equal(second.code, 'EV-005')
    assert.match(second.message, /退让中/)
    assert.equal(second.details.degraded, true)
    assert.equal(mock.calls.append, appendAfterFirst, '退让期不该再尝试写')
    assert.equal(mock.calls.probe >= 0, true)
    assert.equal(events.degradedInfo.rejections, 1, '只数退让期被拒的那次')
  } finally {
    events.close()
  }
})

test('泵暂停：不投递、不 ack、游标不推进', async () => {
  const mock = createMockBackend()
  const { events } = open(mock)
  try {
    mock.seed('task.done', { n: 1 })
    assert.throws(() => events.publish({ name: 'task.done', payload: { n: 2 } }), /EV-005/)
    assert.equal(events.degraded, true)

    const seen = []
    events.subscribe('task.done', (event) => seen.push(event.seq), {
      subscriberId: 'paused-sub',
      replay: { mode: 'all' },
    })

    await sleep(60)
    assert.deepEqual(seen, [], '退让期不该投递')
    assert.deepEqual(mock.calls.ack, [], '不能 ack / 推进位点')
    assert.equal(mock.subscriberCursor('paused-sub') ?? 0, 0, '位点保持在原处')
    assert.deepEqual(mock.calls.fail, [], '不该写尝试记录')
  } finally {
    events.close()
  }
})

test('探针成功自动恢复：未 ack 事件补投、位点续上、不重复 ack', async () => {
  const mock = createMockBackend()
  const { events, logs } = open(mock)
  try {
    mock.seed('task.done', { n: 1 })
    assert.throws(() => events.publish({ name: 'task.done', payload: { n: 2 } }), /EV-005/)

    const seen = []
    events.subscribe('task.done', (event) => seen.push(event.seq), {
      subscriberId: 'resume-sub',
      replay: { mode: 'all' },
    })
    await sleep(30)
    assert.deepEqual(seen, [])

    mock.setFull(false)
    const recovered = events.probeNow()
    assert.equal(recovered, true, '探针能写就该自动恢复')
    assert.equal(events.degraded, false)

    await waitFor(() => mock.subscriberCursor('resume-sub') === 1)
    assert.deepEqual(seen, [1], '退让前的未 ack 事件恢复后补投')
    assert.deepEqual(mock.calls.ack, [{ subscriberId: 'resume-sub', seq: 1 }], '每条只 ack 一次')

    // 再等一会：泵不许把已 ack 的事件重投/重 ack
    await sleep(60)
    assert.deepEqual(seen, [1])
    assert.equal(mock.calls.ack.length, 1)
    assert.equal(logs.info.filter((m) => m.includes('退让解除')).length, 1)
  } finally {
    events.close()
  }
})

test('探针由定时器自己跑：写回正常后无需手动 probeNow 也会恢复', async () => {
  const mock = createMockBackend()
  const { events } = open(mock, { degradedProbeMs: 10 })
  try {
    mock.seed('task.done', { n: 1 })
    assert.throws(() => events.publish({ name: 'task.done', payload: { n: 2 } }), /EV-005/)
    const seen = []
    events.subscribe('task.done', (event) => seen.push(event.seq), {
      subscriberId: 'timer-sub',
      replay: { mode: 'all' },
    })
    await sleep(25)
    assert.equal(events.degraded, true, '盘还满时探针失败、保持退让')

    mock.setFull(false)
    await waitFor(() => events.degraded === false, { timeout: 1000 })
    await waitFor(() => mock.subscriberCursor('timer-sub') === 1)
    assert.deepEqual(seen, [1])
    assert.equal(mock.calls.probe >= 2, true, '定时器探了不止一次')
  } finally {
    events.close()
  }
})

test('volatile 路径不受磁盘满影响：publish 照发、订阅照收', async () => {
  const mock = createMockBackend()
  const { events } = open(mock)
  try {
    assert.throws(() => events.publish({ name: 'task.done', payload: { n: 1 } }), /EV-005/)
    const seen = []
    events.subscribe('ping.tick', (event) => seen.push(event.payload), { subscriberId: 'volatile-sub' })

    let out
    assert.doesNotThrow(() => {
      out = events.publish({ name: 'ping.tick', payload: { n: 9 } })
    })
    assert.equal(out.seq, null)
    assert.equal(events.degraded, true)
    await waitFor(() => seen.length === 1)
    assert.deepEqual(seen[0], { n: 9 })
    assert.equal(mock.calls.append, 1, 'volatile 不落盘，append 还是只有失败那一次')
  } finally {
    events.close()
  }
})

test('进/出退让各只打一条日志，探针失败不刷屏', () => {
  const mock = createMockBackend()
  const { events, logs } = open(mock)
  try {
    for (let i = 0; i < 3; i += 1) {
      assert.throws(() => events.publish({ name: 'task.done', payload: { i } }), /EV-005/)
    }
    assert.equal(logs.warn.filter((m) => m.includes('EV-005 退让')).length, 1, '进只打一次')
    assert.match(logs.warn.find((m) => m.includes('EV-005 退让')), /publish 拒绝/)
    assert.match(logs.warn.find((m) => m.includes('EV-005 退让')), /泵暂停/)
    assert.match(logs.warn.find((m) => m.includes('EV-005 退让')), /位点保留/)

    // 还满着连探三次：不许打任何新日志
    const warnBefore = logs.warn.length
    assert.equal(events.probeNow(), false)
    assert.equal(events.probeNow(), false)
    assert.equal(logs.warn.length, warnBefore, '探针失败要安静')

    mock.setFull(false)
    assert.equal(events.probeNow(), true)
    assert.equal(logs.info.filter((m) => m.includes('退让解除')).length, 1)
    assert.equal(events.probeNow(), false, '已恢复，再探不该有动作')
    assert.equal(logs.info.filter((m) => m.includes('退让解除')).length, 1, '出不重复打')
  } finally {
    events.close()
  }
})

test('真 sqlite 的写探针：能写返回 true，回滚不留痕迹、不动 lastSeq', () => {
  const dbPath = tempDb()
  const backend = createEventBackend({ path: dbPath, migrate: true })
  try {
    const before = backend.lastSeq()
    assert.equal(backend.probeWritable(), true)
    assert.equal(backend.lastSeq(), before, '探针回滚，不能推 lastSeq')
    assert.equal(
      backend.db.prepare("SELECT COUNT(*) AS n FROM meta WHERE key = 'probe'").get().n,
      0,
      '探针行已回滚',
    )
  } finally {
    backend.close()
    cleanup(dbPath)
  }
})

test('close 时清掉探针定时器，不再进退让', async () => {
  const mock = createMockBackend()
  const { events } = open(mock, { degradedProbeMs: 10 })
  assert.throws(() => events.publish({ name: 'task.done', payload: {} }), /EV-005/)
  events.close()
  const probes = mock.calls.probe
  await sleep(40)
  assert.equal(mock.calls.probe, probes, '关掉之后不该再探')
  assert.equal(CODES.BACKEND, 'EV-005')
})
