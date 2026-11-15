/**
 * Cordis 插件入口：把 dsh-events 的库实例挂到宿主，服务名就叫 `events`。
 *
 * 注意 Cordis 自己有个 `ctx.events`（事件总线），属性访问会被它遮住；宿主
 * 侧取这个服务一律用 `ctx.get('events')`，别写 `ctx.events`。
 *
 * 入口和库分开放：`lib/index.js` 保持零宿主依赖，谁 import 都不会顺带挂载。
 */
import { createEventBackend } from './backend-sqlite.js'
import { createEvents } from './index.js'

export const name = 'dsh-events'

/**
 * 配置只有两项：
 * - `path` 必填，sqlite 文件；
 * - `migrate` 默认 false，只做 schema 校验，不 ALTER 生产库。
 */
export const Config = {
  '~standard': {
    version: 1,
    vendor: 'dsh-events',
    validate(value) {
      if (value === null || value === undefined) value = {}
      if (typeof value !== 'object' || Array.isArray(value)) {
        return { issues: [{ message: '配置必须是对象', path: [] }] }
      }
      const issues = []
      if (typeof value.path !== 'string' || value.path.length === 0) {
        issues.push({ message: 'path 必填，且必须是非空字符串', path: ['path'] })
      }
      if (value.migrate !== undefined && typeof value.migrate !== 'boolean') {
        issues.push({ message: 'migrate 必须是布尔值', path: ['migrate'] })
      }
      // 单次投递超时：正整数毫秒，或 false / 0 关掉；缺省用库里的 30s。
      if (
        value.deliveryTimeoutMs !== undefined &&
        value.deliveryTimeoutMs !== false &&
        !(Number.isInteger(value.deliveryTimeoutMs) && value.deliveryTimeoutMs >= 0)
      ) {
        issues.push({ message: 'deliveryTimeoutMs 必须是正整数毫秒，或 false / 0 关掉', path: ['deliveryTimeoutMs'] })
      }
      for (const key of Object.keys(value)) {
        if (key !== 'path' && key !== 'migrate' && key !== 'deliveryTimeoutMs') {
          issues.push({ message: `未知配置项 ${key}`, path: [key] })
        }
      }
      if (issues.length > 0) return { issues }
      const normalized = { path: value.path, migrate: value.migrate === true }
      // 没配就不塞这个键：配置快照要跟老的一样，别凭空多一行 undefined。
      if (value.deliveryTimeoutMs !== undefined) normalized.deliveryTimeoutMs = value.deliveryTimeoutMs
      return { value: normalized }
    },
  },
}

export function apply(ctx, config) {
  // 不在这里吞异常：apply 抛错由宿主记成 fiber FAILED，宿主照常起，
  // 依赖方探测不到服务就走自己的退路；吞掉只会让人看不出库为什么没挂上。
  const backend = createEventBackend({ path: config.path, migrate: config.migrate === true })
  // 超时告警走宿主日志；没有 logger 时库自己退回 console.warn。
  const events = createEvents({
    backend,
    warn: typeof ctx?.logger?.warn === 'function' ? (message) => ctx.logger.warn(message) : undefined,
    deliveryTimeoutMs: config.deliveryTimeoutMs,
  })
  ctx.provide('events', events)
  ctx.effect(() => () => {
    // 停订阅、清定时器，并关掉 backend 的 sqlite 连接（backend.close 可重复调）。
    events.close()
  })
}
