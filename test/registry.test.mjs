// 类型注册表：命名空间、重复注册、版本这三条规则，重点是 EV-001 的两种触发。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createRegistry, CODES } from '../lib/index.js'

test('裸名注册报 EV-001', () => {
  const registry = createRegistry()
  assert.throws(
    () => registry.defineEvent({ name: 'tick', version: 1, durability: 'volatile' }),
    (error) => error.code === CODES.REGISTRY && /命名空间/.test(error.message),
  )
})

test('没有点号、点号开头或结尾都算裸名', () => {
  const registry = createRegistry()
  for (const name of ['', '.tick', 'app.', 'app..tick', ' app.tick']) {
    assert.throws(() => registry.defineEvent({ name, version: 1 }), (error) => error.code === CODES.REGISTRY, name)
  }
})

test('同名同版本重复注册报 EV-001，不做静默覆盖', () => {
  const registry = createRegistry()
  registry.defineEvent({ name: 'app.hourly.tick', version: 1, durability: 'volatile' })
  assert.throws(
    () => registry.defineEvent({ name: 'app.hourly.tick', version: 1, durability: 'durable' }),
    (error) => error.code === CODES.REGISTRY && /重复注册/.test(error.message),
  )
})

test('同名不同版本算两个类型，不带版本取最新', () => {
  const registry = createRegistry()
  const v1 = registry.defineEvent({ name: 'app.hourly.tick', version: 1, durability: 'volatile' })
  const v2 = registry.defineEvent({ name: 'app.hourly.tick', version: 2, durability: 'durable' })
  assert.equal(registry.get('app.hourly.tick', 1).durability, 'volatile')
  assert.equal(registry.get('app.hourly.tick').version, 2)
  assert.equal(v1.version, 1)
  assert.equal(v2.version, 2)
})

test('注册表冻结后再注册报 EV-001', () => {
  const registry = createRegistry()
  registry.defineEvent({ name: 'app.hourly.tick', version: 1 })
  registry.freeze()
  assert.equal(registry.frozen, true)
  assert.throws(
    () => registry.defineEvent({ name: 'app.daily.tick', version: 1 }),
    (error) => error.code === CODES.REGISTRY && /冻结/.test(error.message),
  )
})

test("oversize: 'store' 在注册期就抛 EV-002，不留运行期地雷", () => {
  const registry = createRegistry()
  assert.throws(
    () => registry.defineEvent({ name: 'app.big', version: 1, durability: 'durable', oversize: 'store' }),
    (error) => error.code === CODES.SCHEMA && /本版未实现/.test(error.message),
  )
})

test('durability 只认 volatile / durable', () => {
  const registry = createRegistry()
  assert.throws(
    () => registry.defineEvent({ name: 'app.hourly.tick', version: 1, durability: 'memory' }),
    (error) => error.code === CODES.REGISTRY,
  )
})
