// sqlite 后端：表结构、64KB 上限、volatile 不落库、事务性 outbox、重启游标。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import path from 'node:path'
import { spawnSync } from 'node:child_process'
import { DatabaseSync } from 'node:sqlite'
import { createEvents, createEventBackend, CODES, MAX_PAYLOAD_BYTES } from '../lib/index.js'
import { tempDb, cleanup } from './helpers.mjs'

test('事件表用 events，不是 dsh_event；补的列都在', () => {
  const dbPath = tempDb()
  const backend = createEventBackend({ path: dbPath, migrate: true })
  try {
    const db = new DatabaseSync(dbPath)
    const tables = db
      .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
      .all()
      .map((row) => row.name)
    assert.ok(tables.includes('events'), 'events 表应该在')
    assert.ok(!tables.includes('dsh_event'), '不该另建 dsh_event')
    assert.ok(tables.includes('dsh_subscriber_cursor'))
    assert.ok(tables.includes('dsh_attempt'))

    const columns = db
      .prepare('PRAGMA table_info(events)')
      .all()
      .map((row) => row.name)
    for (const column of ['seq', 'ticketId', 'type', 'payload', 'ts', 'eventId', 'version', 'durability', 'idempotencyKey']) {
      assert.ok(columns.includes(column), `events 缺列 ${column}`)
    }
    assert.equal(db.prepare('PRAGMA journal_mode').get().journal_mode, 'wal')
    db.close()
  } finally {
    backend.close()
    cleanup(dbPath)
  }
})

test('旧宿主的老 events 表能被补列打开，老行按 durable/v0 读出来', () => {
  const dbPath = tempDb()
  // 照旧宿主现在的建表语句造一个老库
  const seed = new DatabaseSync(dbPath)
  seed.exec(`
    CREATE TABLE events (
      seq      INTEGER PRIMARY KEY,
      ticketId TEXT NOT NULL,
      type     TEXT NOT NULL,
      payload  TEXT NOT NULL,
      ts       TEXT NOT NULL
    );
    CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
    INSERT INTO meta(key, value) VALUES ('lastSeq', '7');
    INSERT INTO events(seq, ticketId, type, payload, ts)
      VALUES (7, 't-old', 'delivered', '{"kind":"delivered"}', '2026-11-01T00:00:00.000Z');
  `)
  seed.close()

  const backend = createEventBackend({ path: dbPath, migrate: true })
  try {
    const rows = backend.read({ topic: '*', fromSeq: 0, limit: 10 })
    assert.equal(rows.length, 1)
    assert.equal(rows[0].seq, 7)
    assert.equal(rows[0].name, 'delivered')
    assert.equal(rows[0].version, 0)
    assert.equal(rows[0].durability, 'durable')
    assert.equal(rows[0].eventId, 'legacy:7')
    // 新写入接着 lastSeq 往下走
    const next = backend.append({ eventId: 'e-8', name: 'app.tick', version: 1, durability: 'durable', payload: { ok: true } })
    assert.equal(next, 8)
  } finally {
    backend.close()
    cleanup(dbPath)
  }
})

test('payload 超过 64KB 被拒，抛 EV-002，库里不留行', () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true })
  try {
    events.defineEvent({ name: 'app.big', version: 1, durability: 'durable' })
    const big = 'x'.repeat(MAX_PAYLOAD_BYTES + 1)
    assert.throws(
      () => events.publish({ name: 'app.big', payload: { text: big } }),
      (error) => error.code === CODES.SCHEMA && /64|65536|上限/.test(error.message),
    )
    assert.equal(events.backend.read({ topic: 'app.big', fromSeq: 0, limit: 10 }).length, 0)
    // 刚好卡在边界下的能过
    const okPayload = 'y'.repeat(2000)
    const result = events.publish({ name: 'app.big', payload: { text: okPayload } })
    assert.equal(result.seq, 1)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('defineEvent 的 maxBytes 能放宽单条上限，EV-002 报实际字节和实际上限', () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true })
  try {
    const limit = MAX_PAYLOAD_BYTES * 4
    events.defineEvent({ name: 'app.wide', version: 1, durability: 'durable', maxBytes: limit })
    const under = 'x'.repeat(MAX_PAYLOAD_BYTES * 2)
    assert.equal(events.publish({ name: 'app.wide', payload: { text: under } }).seq, 1)

    const over = 'y'.repeat(limit)
    assert.throws(
      () => events.publish({ name: 'app.wide', payload: { text: over } }),
      (error) =>
        error.code === CODES.SCHEMA &&
        error.message.includes(String(limit)) &&
        error.message.includes(String(Buffer.byteLength(JSON.stringify({ text: over }), 'utf8'))),
    )
    assert.equal(events.backend.read({ topic: 'app.wide', fromSeq: 0, limit: 10 }).length, 1)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('volatile 不落库、不占 seq、不进 pending', () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true })
  try {
    events.defineEvent({ name: 'app.hourly.tick', version: 1, durability: 'volatile' })
    const seen = []
    events.subscribe('app.*', (event) => seen.push(event), { subscriberId: 'volatile-sub' })
    const result = events.publish({ name: 'app.hourly.tick', payload: { at: 1 } })
    assert.equal(seen.length, 1)
    assert.equal(seen[0].name, 'app.hourly.tick')
    assert.equal(result.seq, null)
    assert.equal(events.backend.lastSeq(), 0)
    assert.equal(events.backend.read({ topic: 'app.*', fromSeq: 0, limit: 10 }).length, 0)
    assert.deepEqual(events.backend.pending('volatile-sub'), [])
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('事务性 outbox：业务写失败时事件一起回滚', () => {
  const dbPath = tempDb()
  const backend = createEventBackend({ path: dbPath, migrate: true })
  try {
    backend.db.exec('CREATE TABLE biz (id TEXT PRIMARY KEY)')
    assert.throws(() =>
      backend.transaction(() => {
        backend.db.prepare('INSERT INTO biz(id) VALUES (?)').run('b1')
        backend.append({ eventId: 'e1', name: 'order.published', version: 1, durability: 'durable', payload: { id: 'b1' } })
        throw new Error('业务侧炸了')
      }),
    )
    assert.equal(backend.read({ topic: 'order.*', fromSeq: 0, limit: 10 }).length, 0)
    assert.equal(backend.lastSeq(), 0)
    assert.equal(backend.db.prepare('SELECT COUNT(*) AS n FROM biz').get().n, 0)
  } finally {
    backend.close()
    cleanup(dbPath)
  }
})

test('重启后端后 subscriber 游标还在，pending 从 lastAckSeq 之后算', () => {
  const dbPath = tempDb()
  const first = createEventBackend({ path: dbPath, migrate: true })
  const one = first.append({ eventId: 'e1', name: 'order.published', version: 1, durability: 'durable', payload: { n: 1 } })
  const two = first.append({ eventId: 'e2', name: 'order.published', version: 1, durability: 'durable', payload: { n: 2 } })
  first.ack('order-worker', one)
  assert.equal(first.subscriberCursor('order-worker'), one)
  first.close()

  const second = createEventBackend({ path: dbPath, migrate: true })
  try {
    assert.equal(second.subscriberCursor('order-worker'), one)
    assert.deepEqual(second.pending('order-worker', { topic: 'order.*' }), [two])
  } finally {
    second.close()
    cleanup(dbPath)
  }
})

test('ack 只推进不回退', () => {
  const dbPath = tempDb()
  const backend = createEventBackend({ path: dbPath, migrate: true })
  try {
    backend.ack('s', 10)
    backend.ack('s', 4)
    assert.equal(backend.subscriberCursor('s'), 10)
  } finally {
    backend.close()
    cleanup(dbPath)
  }
})

test('打开库不自动迁移：老表缺列直接抛 EV-005，表结构一个字节不动', () => {
  const dbPath = tempDb()
  const seed = new DatabaseSync(dbPath)
  seed.exec(`
    CREATE TABLE events (
      seq INTEGER PRIMARY KEY, ticketId TEXT NOT NULL, type TEXT NOT NULL,
      payload TEXT NOT NULL, ts TEXT NOT NULL
    );
  `)
  seed.close()

  assert.throws(
    () => createEventBackend({ path: dbPath }),
    (error) => error.code === CODES.BACKEND && /migrate-events\.mjs/.test(error.message),
  )

  const check = new DatabaseSync(dbPath, { readOnly: true })
  try {
    const columns = check
      .prepare('PRAGMA table_info(events)')
      .all()
      .map((row) => row.name)
    assert.deepEqual(columns, ['seq', 'ticketId', 'type', 'payload', 'ts'], '不许被偷偷 ALTER')
  } finally {
    check.close()
    cleanup(dbPath)
  }
})

test('迁移脚本 --dry-run 不动结构，正式跑才补列', () => {
  const dbPath = tempDb()
  const seed = new DatabaseSync(dbPath)
  seed.exec(`
    CREATE TABLE events (
      seq INTEGER PRIMARY KEY, ticketId TEXT NOT NULL, type TEXT NOT NULL,
      payload TEXT NOT NULL, ts TEXT NOT NULL
    );
    CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
    INSERT INTO meta(key, value) VALUES ('lastSeq', '0');
  `)
  seed.close()

  const script = path.join(import.meta.dirname, '..', 'scripts', 'migrate-events.mjs')
  const dry = spawnSync(process.execPath, [script, dbPath, '--dry-run'], { encoding: 'utf8' })
  assert.equal(dry.status, 0, dry.stderr)
  assert.match(dry.stdout, /ALTER TABLE events ADD COLUMN eventId/)

  const afterDry = new DatabaseSync(dbPath, { readOnly: true })
  const dryColumns = afterDry.prepare('PRAGMA table_info(events)').all().map((row) => row.name)
  afterDry.close()
  assert.equal(dryColumns.includes('eventId'), false, '--dry-run 不该动结构')

  const real = spawnSync(process.execPath, [script, dbPath], { encoding: 'utf8' })
  assert.equal(real.status, 0, real.stderr)
  assert.match(real.stdout, /迁移完成/)

  const backend = createEventBackend({ path: dbPath })
  try {
    assert.equal(backend.lastSeq(), 0)
  } finally {
    backend.close()
    cleanup(dbPath)
  }
})
