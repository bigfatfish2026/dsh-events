// 幂等键：作用域是「事件名 + key」，重复发布折叠到第一次的 seq。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createEvents } from '../lib/index.js'
import { tempDb, cleanup } from './helpers.mjs'

test('同一个键重复发布只有一条，第二次起返回首次的 seq 和 eventId', () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true })
  try {
    events.defineEvent({ name: 'order.published', version: 1, durability: 'durable' })
    const first = events.publish({
      name: 'order.published',
      payload: { ticketId: 't-1', rev: 1 },
      idempotencyKey: 'order.published:t-1:1',
    })
    const second = events.publish({
      name: 'order.published',
      payload: { ticketId: 't-1', rev: 1 },
      idempotencyKey: 'order.published:t-1:1',
    })
    assert.equal(second.seq, first.seq)
    assert.equal(second.eventId, first.eventId)
    assert.equal(events.backend.read({ topic: 'order.*', fromSeq: 0, limit: 10 }).length, 1)
    assert.equal(events.backend.lastSeq(), 1, '第二次不该占 seq')
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('同一个键换一个事件名互不影响', () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true })
  try {
    events.defineEvent({ name: 'order.published', version: 1, durability: 'durable' })
    events.defineEvent({ name: 'order.closed', version: 1, durability: 'durable' })
    const key = 'same-key'
    const a = events.publish({ name: 'order.published', payload: {}, idempotencyKey: key })
    const b = events.publish({ name: 'order.closed', payload: {}, idempotencyKey: key })
    assert.notEqual(a.seq, b.seq)
    assert.equal(events.backend.lastSeq(), 2)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('不传幂等键就不去重，每次都算新事件', () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true })
  try {
    events.defineEvent({ name: 'order.published', version: 1, durability: 'durable' })
    const a = events.publish({ name: 'order.published', payload: { n: 1 } })
    const b = events.publish({ name: 'order.published', payload: { n: 1 } })
    assert.notEqual(a.seq, b.seq)
    assert.equal(events.backend.lastSeq(), 2)
  } finally {
    events.close()
    cleanup(dbPath)
  }
})

test('幂等去重跨重启有效，因为账记在库里', () => {
  const dbPath = tempDb()
  const first = createEvents({ path: dbPath, migrate: true })
  first.defineEvent({ name: 'order.published', version: 1, durability: 'durable' })
  const one = first.publish({ name: 'order.published', payload: { n: 1 }, idempotencyKey: 'k' })
  first.close()

  const second = createEvents({ path: dbPath, migrate: true })
  try {
    second.defineEvent({ name: 'order.published', version: 1, durability: 'durable' })
    const two = second.publish({ name: 'order.published', payload: { n: 2 }, idempotencyKey: 'k' })
    assert.equal(two.seq, one.seq)
    assert.equal(two.eventId, one.eventId)
    assert.equal(second.backend.lastSeq(), 1)
  } finally {
    second.close()
    cleanup(dbPath)
  }
})
