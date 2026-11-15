// publish 的可选 ticketId：给了就落 events.ticketId，不给仍写空串；
// 幂等键、maxBytes、volatile 的既有语义都不变。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { createEvents, createEventBackend, CODES } from '../lib/index.js'
import { tempDb, cleanup } from './helpers.mjs'

function readRows(dbPath) {
  const db = new DatabaseSync(dbPath)
  try {
    return db.prepare('SELECT seq, ticketId, type, payload FROM events ORDER BY seq').all()
  } finally {
    db.close()
  }
}

test('durable publish 带 ticketId：落库写进 events.ticketId', () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true })
  try {
    events.defineEvent({ name: 'order.reported', version: 1, durability: 'durable' })
    const out = events.publish({
      name: 'order.reported',
      payload: { id: 't-abc', report: { text: '好了' } },
      ticketId: 't-abc',
    })
    assert.equal(out.seq, 1)
    const rows = readRows(dbPath)
    assert.equal(rows.length, 1)
    assert.equal(rows[0].ticketId, 't-abc')
    assert.equal(rows[0].type, 'order.reported')
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('durable publish 不给 ticketId：照样落库，ticketId 是空串', () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true })
  try {
    events.defineEvent({ name: 'app.tick', version: 1, durability: 'durable' })
    events.publish({ name: 'app.tick', payload: { n: 1 } })
    const rows = readRows(dbPath)
    assert.equal(rows.length, 1)
    assert.equal(rows[0].ticketId, '')
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('backend.append 也透传 ticketId，不传写空串', () => {
  const dbPath = tempDb()
  const backend = createEventBackend({ path: dbPath, migrate: true })
  try {
    backend.append({ eventId: 'e-1', name: 'order.published', payload: { id: 't-1' }, ticketId: 't-1' })
    backend.append({ eventId: 'e-2', name: 'order.closed', payload: { id: 't-2' } })
    const rows = readRows(dbPath)
    assert.deepEqual(
      rows.map((row) => row.ticketId),
      ['t-1', ''],
    )
  } finally {
    backend.close()
    cleanup(dbPath)
  }
})

test('幂等命中时 ticketId 用首次那条，第二次带别的业务键也不覆盖', () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true })
  try {
    events.defineEvent({ name: 'order.published', version: 1, durability: 'durable' })
    const first = events.publish({
      name: 'order.published',
      payload: { id: 't-1' },
      ticketId: 't-1',
      idempotencyKey: 'order.published:t-1',
    })
    const second = events.publish({
      name: 'order.published',
      payload: { id: 't-1', again: true },
      ticketId: 't-other',
      idempotencyKey: 'order.published:t-1',
    })
    assert.equal(second.seq, first.seq)
    assert.equal(second.eventId, first.eventId)
    assert.equal(events.backend.lastSeq(), 1)
    const rows = readRows(dbPath)
    assert.equal(rows.length, 1)
    assert.equal(rows[0].ticketId, 't-1')
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('volatile 带 ticketId 也不落库，seq 仍为 null', () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true })
  try {
    events.defineEvent({ name: 'app.hourly.tick', version: 1, durability: 'volatile' })
    const out = events.publish({ name: 'app.hourly.tick', payload: {}, ticketId: 't-1' })
    assert.equal(out.seq, null)
    assert.equal(events.backend.lastSeq(), 0)
    assert.equal(readRows(dbPath).length, 0)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('带 ticketId 时 maxBytes 上限照旧：超限抛 EV-002，库里不留行', () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true })
  try {
    events.defineEvent({ name: 'order.reported', version: 1, durability: 'durable', maxBytes: 32 })
    assert.throws(
      () =>
        events.publish({
          name: 'order.reported',
          payload: { text: 'x'.repeat(64) },
          ticketId: 't-1',
        }),
      (error) => error?.code === CODES.SCHEMA,
    )
    assert.equal(readRows(dbPath).length, 0)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})
