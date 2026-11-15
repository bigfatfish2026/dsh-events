// 插件入口：Config 校验 + apply 挂服务 / dispose 收连接。
// 用假 ctx 只验入口自己的契约（provide 什么、effect 清了什么），不碰 Cordis 内部。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { DatabaseSync } from 'node:sqlite'
import { Config, apply, name } from '../lib/plugin.js'
import { createEventBackend } from '../lib/index.js'
import { tempDb, cleanup } from './helpers.mjs'

function fakeContext() {
  const services = new Map()
  const disposers = []
  return {
    provide(serviceName, value) {
      services.set(serviceName, value)
      const dispose = () => services.delete(serviceName)
      disposers.push(dispose)
      return dispose
    },
    effect(factory) {
      const dispose = factory()
      if (typeof dispose === 'function') disposers.push(dispose)
      return () => {}
    },
    get(serviceName) {
      return services.get(serviceName)
    },
    dispose() {
      for (let i = disposers.length - 1; i >= 0; i -= 1) disposers[i]()
      disposers.length = 0
    },
  }
}

test('插件名和 Config：path 必填、migrate 默认 false、未知键拒收', () => {
  assert.equal(name, 'dsh-events')
  const validate = Config['~standard'].validate

  const missing = validate({})
  assert.ok(missing.issues?.some((issue) => issue.path[0] === 'path'))

  const ok = validate({ path: '/tmp/events.db' })
  assert.deepEqual(ok.value, { path: '/tmp/events.db', migrate: false })

  const badMigrate = validate({ path: '/tmp/events.db', migrate: 'yes' })
  assert.ok(badMigrate.issues?.some((issue) => issue.path[0] === 'migrate'))

  const unknown = validate({ path: '/tmp/events.db', nope: 1 })
  assert.ok(unknown.issues?.some((issue) => issue.path[0] === 'nope'))
})

test('apply 之后 ctx.get("events") 拿到服务，dispose 之后拿不到且连接已关', () => {
  const dbPath = tempDb()
  // 先按迁移模式建库，apply 默认 migrate:false 只做校验。
  createEventBackend({ path: dbPath, migrate: true }).close()

  const ctx = fakeContext()
  apply(ctx, { path: dbPath, migrate: false })

  const events = ctx.get('events')
  assert.ok(events)
  assert.equal(typeof events.publish, 'function')
  assert.equal(typeof events.subscribe, 'function')

  events.defineEvent({ name: 'test.plugin.ping', version: 1, durability: 'durable' })
  events.publish({ name: 'test.plugin.ping', payload: { n: 1 } })

  const db = new DatabaseSync(dbPath)
  try {
    assert.equal(db.prepare('SELECT COUNT(*) AS c FROM events').get().c, 1)
  } finally {
    db.close()
  }

  ctx.dispose()
  assert.equal(ctx.get('events'), undefined)
  // events.close() 已经跑过：再 publish 会撞「事件总线已关闭」。
  assert.throws(() => events.publish({ name: 'test.plugin.ping', payload: { n: 2 } }), /已关闭/)
  // backend.close 可重复调，disposer 跑两次也不炸。
  assert.doesNotThrow(() => events.close())

  cleanup(dbPath)
})

test('apply 默认不迁移：库没建过就直接报错，不会偷偷 ALTER', () => {
  const dbPath = tempDb()
  const ctx = fakeContext()
  assert.throws(() => apply(ctx, { path: dbPath }), /打不开事件库/)
  assert.equal(ctx.get('events'), undefined)
  cleanup(dbPath)
})
