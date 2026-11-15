/**
 * 事件类型注册表。接口：
 *
 *   defineEvent({ name, version, durability, payloadSchema })
 *
 * 三条硬规则：
 * - name 必须带命名空间，至少一段点号分隔，裸名（tick）直接报 EV-001；
 * - 同名同版本重复注册报 EV-001，不做静默覆盖；
 * - 同名不同版本算两个类型，subscribe 不带版本时匹配最新版本。
 *
 * 接口之外的三个可选字段：
 * - oversize：'reject' | 'store'，注册期选定，默认 'reject'；
 *   本版只实现 reject，注册成 store 直接在 defineEvent 抛 EV-002；
 * - payloadSchema：只认函数，返回 false 或抛错即 EV-002；
 * - maxBytes：单条 payload 上限，默认 64KB，事件类型可显式覆盖。
 *
 * 注册表在宿主启动完成后冻结（freeze），之后 defineEvent 一律 EV-001。
 */
import { CODES, evError } from './errors.js'

const DURABILITIES = new Set(['volatile', 'durable'])
const OVERSIZES = new Set(['reject', 'store'])
const NAME_RE = /^[A-Za-z0-9_-]+(\.[A-Za-z0-9_-]+)+$/

function normalize(def) {
  if (!def || typeof def !== 'object') {
    throw evError(CODES.REGISTRY, 'defineEvent 要一个对象', { got: typeof def })
  }
  const name = def.name
  if (typeof name !== 'string' || !name) {
    throw evError(CODES.REGISTRY, 'defineEvent 缺 name', { name })
  }
  if (!NAME_RE.test(name)) {
    throw evError(CODES.REGISTRY, `事件名必须带命名空间（至少一个点），收到裸名 "${name}"`, { name })
  }
  const version = def.version ?? 1
  if (!Number.isInteger(version) || version < 0) {
    throw evError(CODES.REGISTRY, `version 必须是非负整数，收到 ${String(def.version)}`, { name, version })
  }
  const durability = def.durability ?? 'durable'
  if (!DURABILITIES.has(durability)) {
    throw evError(CODES.REGISTRY, `durability 只能是 volatile 或 durable，收到 ${String(durability)}`, {
      name,
      durability,
    })
  }
  if (def.payloadSchema !== undefined && def.payloadSchema !== null && typeof def.payloadSchema !== 'function') {
    throw evError(CODES.REGISTRY, 'payloadSchema 这一刀只支持函数校验器（返回 false 或抛错即不通过）', {
      name,
      got: typeof def.payloadSchema,
    })
  }
  const oversize = def.oversize ?? 'reject'
  if (!OVERSIZES.has(oversize)) {
    throw evError(CODES.REGISTRY, `oversize 只能是 reject 或 store，收到 ${String(oversize)}`, { name, oversize })
  }
  if (oversize === 'store') {
    // 注册期就炸，别留一个到 publish 才爆的运行期地雷。
    throw evError(CODES.SCHEMA, "oversize: 'store' 本版未实现", { name, oversize })
  }
  // 默认 64KB，跟 backend 的兜底上限一致；事件类型可以显式放宽或收紧。
  // 注册期就校验，别让负数到 publish 时把语义弄反。
  const maxBytes = def.maxBytes ?? 64 * 1024
  if (!Number.isInteger(maxBytes) || maxBytes <= 0) {
    throw evError(CODES.REGISTRY, `maxBytes 必须是正整数，收到 ${String(def.maxBytes)}`, { name, maxBytes })
  }
  return Object.freeze({ name, version, durability, payloadSchema: def.payloadSchema, oversize, maxBytes })
}

export function createRegistry() {
  /** key = `${name}@${version}` */
  const types = new Map()
  let frozen = false

  function defineEvent(def) {
    if (frozen) {
      throw evError(CODES.REGISTRY, '注册表已冻结，运行期不许再 defineEvent', { name: def?.name })
    }
    const normalized = normalize(def)
    const key = `${normalized.name}@${normalized.version}`
    if (types.has(key)) {
      throw evError(CODES.REGISTRY, `事件类型重复注册：${normalized.name} v${normalized.version}`, {
        name: normalized.name,
        version: normalized.version,
      })
    }
    types.set(key, normalized)
    return normalized
  }

  /** 带版本精确取；不带版本取该名字下最大的 version。 */
  function get(name, version) {
    if (version !== undefined) return types.get(`${name}@${version}`)
    let best
    for (const def of types.values()) {
      if (def.name !== name) continue
      if (!best || def.version > best.version) best = def
    }
    return best
  }

  function freeze() {
    frozen = true
  }

  return {
    defineEvent,
    get,
    freeze,
    get frozen() {
      return frozen
    },
    list() {
      return [...types.values()]
    },
  }
}
