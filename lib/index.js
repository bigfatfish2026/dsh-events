/**
 * dsh-events：宿主内的公共事件插件。
 *
 * 对外三件事：类型注册（defineEvent）、publish、subscribe。语义如下：
 * - publish 同步返回 { seq, eventId }，不等消费者；
 * - durable 走 sqlite（append → 投递 → ack / fail），可重放；
 * - volatile 只在进程内广播，不落库、不占 seq、没有游标；
 * - 幂等键作用域是「事件名 + key」，重复 publish 折叠到首次的 seq；
 * - payload 序列化后默认超 64KB 拒收，可按事件类型的 maxBytes 覆盖；抛 EV-002。
 *
 * 这一刀不挂载、不改 profile、不 import 宿主服务，纯库。
 */
import os from 'node:os'
import path from 'node:path'
import { randomUUID } from 'node:crypto'
import { CODES, evError } from './errors.js'
import { createRegistry } from './registry.js'
import { createEventBackend, MAX_PAYLOAD_BYTES } from './backend-sqlite.js'
import { describeDiskFull, isDiskFullError } from './disk-full.js'

export { CODES, EventError, evError } from './errors.js'
export { createRegistry } from './registry.js'
export { createEventBackend, MAX_PAYLOAD_BYTES } from './backend-sqlite.js'
export { describeDiskFull, isDiskFullError } from './disk-full.js'

/** 默认库文件：宿主不传 path 时落到 ~/.dsh/events/events.db；业务表要同事务就显式传 path。 */
export const DEFAULT_DB_PATH = path.join(os.homedir(), '.dsh', 'events', 'events.db')

/**
 * 默认退避：1 分钟 / 5 分钟 / 15 分钟。事件投递是分钟级的事，200ms 那档对真库太密。
 * 几何退避 baseMs/factor/capMs 保留为可选写法，显式传了才走那一套。
 */
export const DEFAULT_RETRY = Object.freeze({
  max: 3,
  backoff: Object.freeze({ delays: Object.freeze([60_000, 300_000, 900_000]) }),
})

/**
 * 单次投递默认超时：30 秒。事件 handler 都是分钟级以内的小活；挂死半小时的
 * 回调不该把整条队列钉住。显式传 0 / false 关掉。
 */
export const DEFAULT_DELIVERY_TIMEOUT_MS = 30_000

/**
 * 磁盘满退让期的探测间隔：默认 30 秒。可传 degradedProbeMs 覆盖，
 * 测试里调到几十毫秒；探针本身只写一行 meta 再回滚，不写业务事件。
 */
export const DEFAULT_DEGRADED_PROBE_MS = 30_000

/**
 * 给一次投递套超时闸。超时 reject 一条 EV-003，信息带 topic / subscriberId /
 * 毫秒数；handler 晚归的结果（resolve 或 reject）由 Promise.race 收走，不会再
 * 触发 ack、也不会变成 unhandledRejection。
 */
function deliverWithTimeout(sub, handler, event, timeoutMs) {
  if (!timeoutMs || timeoutMs <= 0) return Promise.resolve().then(() => handler(event))
  let timer
  const guard = new Promise((_, reject) => {
    timer = setTimeout(() => {
      reject(
        evError(
          CODES.TIMEOUT,
          `投递超时：topic=${event.name} subscriberId=${sub.id} 超过 ${timeoutMs}ms 未结束`,
          { topic: event.name, subscriberId: sub.id, timeoutMs, seq: event.seq },
        ),
      )
    }, timeoutMs)
    // 超时闸不该单独把进程钉住：队列里只有等待重试的定时器时，进程该退就退。
    if (typeof timer.unref === 'function') timer.unref()
  })
  return Promise.race([Promise.resolve().then(() => handler(event)), guard]).finally(() => clearTimeout(timer))
}

/** replay 缺省和空对象都当 none：空对象不该被当成「要求重放」，也不该报错。 */
function normalizeReplay(input) {
  if (input === undefined || input === null) return { mode: 'none' }
  if (typeof input !== 'object') return input
  const mode = input.mode
  if (mode === undefined || mode === null || mode === '') return { ...input, mode: 'none' }
  return input
}

function matchPattern(pattern, name) {
  if (pattern === name) return true
  const source = String(pattern)
    .split('*')
    .map((part) => part.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'))
    .join('.*')
  return new RegExp(`^${source}$`).test(name)
}

function normalizeRetry(retry) {
  if (!retry) return DEFAULT_RETRY
  const max = Number.isInteger(retry.max) ? retry.max : DEFAULT_RETRY.max
  const given = retry.backoff ?? {}
  if (given.delays !== undefined) {
    if (!Array.isArray(given.delays) || given.delays.length === 0) {
      throw evError(CODES.REGISTRY, 'retry.backoff.delays 必须是非空数组', { delays: given.delays })
    }
    return { max, backoff: { delays: given.delays.map((n) => Math.max(0, Number(n))) } }
  }
  // 显式给了几何参数就走几何，别把默认的 delays 混进去把它盖掉
  if (given.baseMs !== undefined || given.factor !== undefined || given.capMs !== undefined) {
    return {
      max,
      backoff: {
        baseMs: given.baseMs ?? 200,
        factor: given.factor ?? 2,
        capMs: given.capMs ?? 30_000,
      },
    }
  }
  return { max, backoff: DEFAULT_RETRY.backoff }
}

/**
 * 第 attempt 次失败之后等多久（attempt 从 0 起：第一次失败 = 0）。
 * 默认走 delays 数组（1 / 5 / 15 分钟）；显式传 baseMs/factor/capMs 时走几何
 * 退避 base * factor^attempt、封顶 capMs。两套都由 normalizeRetry 归一。
 */
export function computeRetryDelay(policy, attempt) {
  const { baseMs, factor, capMs, delays } = policy.backoff
  if (Array.isArray(delays) && delays.length) {
    const index = Math.min(Math.max(0, attempt), delays.length - 1)
    return delays[index]
  }
  return Math.min(capMs, baseMs * Math.pow(factor, Math.max(0, attempt)))
}

function validatePayload(def, payload) {
  if (typeof def.payloadSchema !== 'function') return
  let ok
  try {
    ok = def.payloadSchema(payload)
  } catch (error) {
    throw evError(CODES.SCHEMA, `payload 不符 ${def.name} 的 schema：${String(error?.message ?? error)}`, {
      name: def.name,
      cause: error,
    })
  }
  if (ok === false) {
    throw evError(CODES.SCHEMA, `payload 不符 ${def.name} 的 schema`, { name: def.name })
  }
}

/**
 * `publish` 的入参。
 *
 * @typedef {object} PublishInput
 * @property {string} name 事件类型名，必须已在 registry 注册
 * @property {unknown} [payload] 事件内容，序列化后的字节数受类型的 maxBytes 限制
 * @property {number} [version] 不传取最新版本；传了必须精确命中
 * @property {string} [ticketId] 可选业务键；durable 事件写进 events.ticketId，不给就写空串
 * @property {string} [idempotencyKey] 幂等键，作用域「事件名 + key」，重复发布折叠到首次
 */

export function createEvents(options = {}) {
  const registry = options.registry ?? createRegistry()
  const backend =
    options.backend ??
    createEventBackend({
      path: options.path ?? process.env.DSH_EVENTS_DB ?? DEFAULT_DB_PATH,
      // 默认不迁移：生产库打开就 ALTER 是事故源。只有测试和迁移脚本显式传 true。
      migrate: options.migrate === true,
    })
  const subscriptions = new Set()
  const timers = new Set()
  let closed = false
  // 告警口：宿主传 logger.warn；库自己单独用时退回 console.warn，别静默吞。
  const warn = typeof options.warn === 'function' ? options.warn : (message) => console.warn(String(message))
  const deliveryTimeoutMs =
    options.deliveryTimeoutMs === undefined
      ? DEFAULT_DELIVERY_TIMEOUT_MS
      : typeof options.deliveryTimeoutMs === 'boolean'
        ? (options.deliveryTimeoutMs ? DEFAULT_DELIVERY_TIMEOUT_MS : 0)
        : Math.max(0, Number(options.deliveryTimeoutMs) || 0)

  // 恢复口：退出退让是一条 info 级消息，跟 warn 分开传，宿主可以分别路由。
  const logInfo = typeof options.info === 'function' ? options.info : (message) => console.info(String(message))
  const probeMsGiven = options.degradedProbeMs === undefined ? NaN : Number(options.degradedProbeMs)
  const degradedProbeMs = Number.isFinite(probeMsGiven) && probeMsGiven > 0 ? probeMsGiven : DEFAULT_DEGRADED_PROBE_MS
  const dbPath = backend.path ?? options.path ?? ''

  /**
   * 磁盘满退让态：写不进去就停手，而不是把事件堆在内存里等。
   * - degraded=true 时 publish 对 durable 立即抛 EV-005，一次 backend 都不碰；
   * - 泵在循环入口直接返回：不 ack、不 fail、不推进位点，等恢复后从原位置续投；
   * - 探针每 degradedProbeMs 写一行 meta 再回滚，成功就自动退出退让并唤醒所有泵。
   * 进/出各只打一条日志，靠 degraded 这个布尔挡重复。
   */
  let degraded = false
  let degradedState = null
  let degradedProbeTimer = null

  function diskFullError(cause, name, fast = false) {
    const detail = describeDiskFull(cause)
    const where = fast ? '退让中，publish 立即拒绝、未尝试写盘' : '写盘失败'
    return evError(
      CODES.BACKEND,
      `磁盘满，${where}（${detail.sqliteCode}，库 ${dbPath}）${name ? `：${name}` : ''}`,
      {
        name,
        path: dbPath,
        sqliteCode: detail.sqliteCode,
        errcode: detail.errcode,
        errstr: detail.errstr,
        degraded: true,
        cause,
      },
    )
  }

  function enterDegraded(cause) {
    if (degraded) return
    const detail = describeDiskFull(cause)
    degraded = true
    degradedState = {
      since: Date.now(),
      path: dbPath,
      sqliteCode: detail.sqliteCode,
      errcode: detail.errcode,
      errstr: detail.errstr,
      message: detail.message,
      rejections: 0,
      recoveredAt: null,
    }
    warn(
      `[dsh-events] EV-005 退让：磁盘满（${detail.sqliteCode}，库 ${dbPath}），` +
        `publish 拒绝、泵暂停、位点保留；每 ${degradedProbeMs}ms 探一次可写性`,
    )
    scheduleProbe()
  }

  function exitDegraded() {
    if (!degraded) return
    degraded = false
    if (degradedProbeTimer) {
      clearInterval(degradedProbeTimer)
      degradedProbeTimer = null
    }
    const rejections = degradedState?.rejections ?? 0
    if (degradedState) degradedState.recoveredAt = Date.now()
    logInfo(
      `[dsh-events] EV-005 退让解除：库 ${dbPath} 恢复可写，泵继续、位点从原处续投` +
        `（退让期间拒收 ${rejections} 次）`,
    )
    for (const sub of subscriptions) {
      if (sub.stopped || !sub.wantsDurable) continue
      if (sub.pendingInit) {
        try {
          initCursor(sub, sub.pendingInit.replay)
          sub.pendingInit = null
        } catch (error) {
          if (isDiskFullError(error)) {
            // 探针刚过、落游标又满：退回退让，别把订阅卡死在半初始化
            enterDegraded(error)
            return
          }
          sub.errors.push({ code: error?.code ?? CODES.BACKEND, error })
          continue
        }
      }
      void sub.pump()
    }
  }

  /** 探一次。成功就退出退让；失败只等下一拍，不重复打日志（防刷屏）。 */
  function probeOnce() {
    if (closed || !degraded) return false
    let ok = false
    try {
      ok = typeof backend.probeWritable === 'function' ? backend.probeWritable() !== false : true
    } catch {
      // 刻意不在这里打日志：还在退让态，每拍都打会把日志刷满；退出退让时
      // exitDegraded 统一记一条 info，带退让时长与拒收次数。
      ok = false
    }
    if (!ok) return false
    exitDegraded()
    return true
  }

  function scheduleProbe() {
    if (degradedProbeTimer) return
    degradedProbeTimer = setInterval(probeOnce, degradedProbeMs)
    // 探测不该单独把宿主钉住：进程该退就退，恢复探测交下一轮启动
    degradedProbeTimer.unref?.()
  }

  /**
   * 退避 / 死信记账也是写库：磁盘满时同样进退让。返回 false 表示没记上，调用方
   * 该停下这一轮泵（位点没动，恢复后会重来），别继续往下 ack。
   */
  function recordFail(sub, event, error, opts) {
    try {
      backend.fail(sub.id, event.seq, error, opts)
      return true
    } catch (failError) {
      if (isDiskFullError(failError)) {
        enterDegraded(failError)
        return false
      }
      sub.errors.push({ code: failError?.code ?? CODES.BACKEND, error: failError, event })
      return false
    }
  }

  function assertOpen() {
    if (closed) throw evError(CODES.BACKEND, '事件总线已关闭', {})
  }

  function defineEvent(def) {
    return registry.defineEvent(def)
  }

  function dispatchVolatile(event) {
    for (const sub of subscriptions) {
      if (sub.stopped) continue
      // 只按 pattern 过滤、不按 sub.volatile 过滤：一个 pattern 同时匹配 durable 和
      // volatile 时两条路都要走（volatile 走这里，durable 走 pump）。
      if (!matchPattern(sub.pattern, event.name)) continue
      try {
        const out = sub.handler(event)
        if (out && typeof out.then === 'function') {
          // volatile 没有 ack / 重试可走：超时只记一条 EV-003，别让回调挂死拖住广播。
          void deliverWithTimeout(sub, () => out, event, sub.deliveryTimeoutMs).catch((error) => {
            sub.errors.push({ code: error?.code ?? CODES.BACKEND, error, event })
          })
        }
      } catch (error) {
        sub.errors.push({ code: CODES.BACKEND, error, event })
      }
    }
  }

  /**
   * @param {PublishInput} input
   */
  function publish(input = {}) {
    assertOpen()
    // 没给 version 就取最新版本；给了 version 就必须精确命中，否则算版本不匹配。
    const def = input.version === undefined ? registry.get(input.name) : registry.get(input.name, input.version)
    if (!def) {
      const hint =
        input.version === undefined
          ? '事件类型未注册'
          : `事件类型未注册或版本不匹配（${String(input.name)} v${String(input.version)}）`
      throw evError(CODES.PUBLISH, `${hint}：${String(input.name)}`, {
        name: input.name,
        version: input.version,
      })
    }
    validatePayload(def, input.payload)
    const text = JSON.stringify(input.payload ?? null)
    const bytes = Buffer.byteLength(text, 'utf8')
    // 自定义 registry 可能没带 maxBytes；退回全局默认，别让上限静默消失。
    const maxBytes = def.maxBytes ?? MAX_PAYLOAD_BYTES
    if (bytes > maxBytes) {
      if (def.oversize === 'store') {
        // 正常走不到：defineEvent 已经把 oversize: 'store' 拒了。这里是防御。
        throw evError(CODES.SCHEMA, "oversize: 'store' 本版未实现", { name: def.name, bytes })
      }
      throw evError(CODES.SCHEMA, `payload ${bytes} 字节，超过 ${def.name} 的上限 ${maxBytes} 字节，拒收`, {
        name: def.name,
        bytes,
        maxBytes,
      })
    }

    const eventId = randomUUID()
    const createdAt = Date.now()

    if (def.durability === 'volatile') {
      // 不落库、不占 seq、没有游标。seq 给 null 表示「不在事件表里」，别用 -1，
      // 那迟早被人当游标使。
      const event = {
        seq: null,
        eventId,
        name: def.name,
        version: def.version,
        durability: 'volatile',
        payload: input.payload,
        createdAt,
      }
      dispatchVolatile(event)
      return { seq: null, eventId }
    }

    let seq
    // 退让期快速失败：一次 backend 调用都不做，别让调用方以为还能排队等。
    if (degraded) {
      if (degradedState) degradedState.rejections += 1
      throw diskFullError(degradedState ?? new Error('disk is full'), def.name, true)
    }
    try {
      seq = backend.append(
        {
          eventId,
          name: def.name,
          version: def.version,
          durability: 'durable',
          payload: input.payload,
          createdAt,
          // 业务键是可选字段：给了就落 events.ticketId，不给由后端写空串。
          ticketId: input.ticketId,
          idempotencyKey: input.idempotencyKey,
        },
        { maxBytes },
      )
    } catch (error) {
      // 磁盘满单独走 EV-005 退让：不重试、不排队，先停手保位点。
      if (isDiskFullError(error)) {
        enterDegraded(error)
        throw diskFullError(error, def.name)
      }
      if (error?.code) throw error
      throw evError(CODES.BACKEND, `事件写盘失败：${String(error?.message ?? error)}`, { name: def.name, cause: error })
    }

    // 幂等命中时后端返回的是首次那条的 seq，eventId 也要回首次那个。
    let finalId = eventId
    if (input.idempotencyKey != null) {
      const [row] = backend.read({ topic: def.name, fromSeq: seq, limit: 1 })
      if (row && row.seq === seq) finalId = row.eventId
    }
    for (const sub of subscriptions) {
      if (!sub.wantsDurable || sub.stopped) continue
      if (!matchPattern(sub.pattern, def.name)) continue
      void sub.pump()
    }
    return { seq, eventId: finalId }
  }

  function initCursor(sub, replay) {
    const id = sub.id
    const existing = backend.subscriberCursor(id)
    if (existing !== undefined) return existing
    if (replay.mode === 'all') {
      backend.initSubscriberCursor(id, 0)
      return 0
    }
    if (replay.mode === 'window') {
      const since = Date.now() - Math.max(0, Number(replay.ms) || 0)
      const [first] = backend.read({ topic: sub.pattern, fromSeq: 0, limit: 1, sinceTs: since })
      const start = first ? first.seq - 1 : backend.lastSeq()
      backend.initSubscriberCursor(id, start)
      return start
    }
    backend.initSubscriberCursor(id, backend.lastSeq())
    return backend.lastSeq()
  }

  function subscribe(pattern, handler, opts = {}) {
    assertOpen()
    if (typeof pattern !== 'string' || !pattern) {
      throw evError(CODES.REGISTRY, 'subscribe 的 pattern 必须是非空字符串', { pattern })
    }
    if (typeof handler !== 'function') {
      throw evError(CODES.REGISTRY, 'subscribe 的 handler 必须是函数', { pattern })
    }
    const id = opts.subscriberId ?? `sub:${pattern}`
    const retry = normalizeRetry(opts.retry)
    const replay = normalizeReplay(opts.replay)
    if (replay.mode !== 'none' && replay.mode !== 'all' && replay.mode !== 'window') {
      throw evError(CODES.REGISTRY, `replay.mode 只能是 all / none / window，收到 ${String(replay.mode)}`, { replay })
    }

    const sub = {
      id,
      pattern,
      handler,
      retry,
      deliveryTimeoutMs:
        opts.timeoutMs === undefined || opts.timeoutMs === null
          ? deliveryTimeoutMs
          : Math.max(0, Number(opts.timeoutMs) || 0),
      deadLetter: opts.deadLetter,
      onDead: opts.onDead,
      replay,
      errors: [],
      stopped: false,
      volatile: false,
      wantsDurable: false,
      pendingTimer: null,
      running: false,
      async pump() {
        if (sub.stopped || sub.running || !sub.wantsDurable) return
        // 退让期泵直接停：不 ack、不 fail、不推位点。磁盘满时推进位点等于丢事件。
        if (degraded) return
        sub.running = true
        try {
          for (;;) {
            if (sub.stopped) return
            const cursor = backend.subscriberCursor(sub.id) ?? 0
            const rows = backend.read({ topic: sub.pattern, fromSeq: cursor + 1, limit: opts.batchSize ?? 50 })
            if (!rows.length) return
            let blocked = false
            for (const event of rows) {
              if (sub.stopped) return
              if (event.durability !== 'durable') continue
              const info = backend.attemptOf(sub.id, event.seq)
              if (info.dead) {
                // 进死信的不挡队列；人工重放走 replayDeadLetter
                backend.ack(sub.id, event.seq)
                continue
              }
              if (info.nextRetryAt && Date.parse(info.nextRetryAt) > Date.now()) {
                const wait = Date.parse(info.nextRetryAt) - Date.now()
                sub.pendingTimer = setTimeout(() => {
                  sub.pendingTimer = null
                  void sub.pump()
                }, wait)
                // 只是「到点再试一次」，不该单独把宿主钉住：宿主自己还挂着
                // QQ 连接和 agent 会话，进程该退的时候这个 timer 不拦。
                sub.pendingTimer.unref?.()
                timers.add(sub.pendingTimer)
                blocked = true
                break
              }
              try {
                await deliverWithTimeout(sub, handler, event, sub.deliveryTimeoutMs)
                try {
                  backend.ack(sub.id, event.seq)
                } catch (ackError) {
                  // 投递成功但位点写不进去：算磁盘满退让，事件下次会重投（至少一次），
                  // 但绝不能假装 ack 成功把位点推过去。
                  if (isDiskFullError(ackError)) {
                    enterDegraded(ackError)
                    return
                  }
                  // 其它 ack 写失败不当作 handler 失败重投：记进 errors 后停泵，别把
                  // attempt 记成投递失败（handler 明明成功了）。
                  sub.errors.push({ code: ackError?.code ?? CODES.BACKEND, error: ackError, event })
                  return
                }
              } catch (error) {
                // 超时也是失败，但错误码要留在订阅者的 errors 里给排障看。
                if (error?.code === CODES.TIMEOUT) sub.errors.push({ code: CODES.TIMEOUT, error, event })
                const attempt = info.attempt + 1
                if (attempt > retry.max) {
                  const deadError = evError(
                    CODES.DEAD,
                    `${sub.id} 投递 ${event.name}#${event.seq} 重试 ${retry.max} 次仍失败，转死信`,
                    { subscriberId: sub.id, seq: event.seq, name: event.name, cause: error },
                  )
                  if (!recordFail(sub, event, error, { dead: true })) return
                  sub.errors.push({ code: CODES.DEAD, error: deadError, event })
                  if (typeof sub.onDead === 'function') {
                    try {
                      sub.onDead(deadError, event)
                    } catch (onDeadError) {
                      // onDead 自己炸了不能拖垮投递循环，但不能静默吞：留一条告警，
                      // 再把原错误记进订阅者的 errors 供排障。
                      warn(
                        `[dsh-events] onDead 回调抛错（subscriberId=${sub.id} 事件=${event.name}#${event.seq}）：` +
                          `${String(onDeadError?.message ?? onDeadError)}`,
                      )
                      sub.errors.push({ code: CODES.BACKEND, error: onDeadError, event })
                    }
                  }
                  if (sub.deadLetter) {
                    try {
                      publish({
                        name: sub.deadLetter,
                        payload: {
                          subscriberId: sub.id,
                          original: event,
                          attempts: attempt,
                          error: error instanceof Error ? error.message : String(error),
                        },
                      })
                    } catch (deadLetterError) {
                      sub.errors.push({ code: CODES.BACKEND, error: deadLetterError, event })
                    }
                  }
                  backend.ack(sub.id, event.seq)
                  continue
                }
                const delay = computeRetryDelay(retry, attempt - 1)
                if (!recordFail(sub, event, error, { nextRetryAt: Date.now() + delay })) return
                sub.pendingTimer = setTimeout(() => {
                  sub.pendingTimer = null
                  void sub.pump()
                }, delay)
                // 同上：退避等待不保活宿主，重试到点由宿主还活着才跑。
                sub.pendingTimer.unref?.()
                timers.add(sub.pendingTimer)
                blocked = true
                break
              }
            }
            if (blocked) return
          }
        } catch (error) {
          sub.errors.push({ code: error?.code ?? CODES.BACKEND, error })
        } finally {
          sub.running = false
        }
      },
      stop() {
        sub.stopped = true
        if (sub.pendingTimer) {
          clearTimeout(sub.pendingTimer)
          timers.delete(sub.pendingTimer)
          sub.pendingTimer = null
        }
        subscriptions.delete(sub)
      },
    }

    const matched = registry.list().filter((def) => matchPattern(pattern, def.name))
    sub.volatile = matched.length > 0 && matched.every((def) => def.durability === 'volatile')
    sub.wantsDurable = matched.some((def) => def.durability === 'durable') || matched.length === 0
    subscriptions.add(sub)

    // volatile 不落盘，replay 要不出历史来。别抛错、别拦订阅：只提醒一句，
    // 订阅照挂（能收到的只有订阅之后发布的事件）。
    if (sub.volatile && replay.mode !== 'none') {
      warn(
        `[dsh-events] volatile 事件不落盘，subscribe(${pattern}) 的 replay=${replay.mode} 不会有历史；` +
          '这种订阅只能收到注册之后发布的事件',
      )
    }

    if (sub.wantsDurable) {
      if (degraded) {
        // 退让期游标初值也写不进去：先挂着，等退出退让时补初值再开泵。
        // 订阅本身不报错——它没丢任何东西，只是还没开始投。
        sub.pendingInit = { replay }
      } else {
        const start = initCursor(sub, replay)
        if (replay.mode === 'none' && backend.subscriberCursor(id) === undefined) {
          backend.initSubscriberCursor(id, start)
        }
        void sub.pump()
      }
    }
    return sub
  }

  /**
   * 死信人工重放：把指定订阅者的那条死信重投一次，attempt 归零；成功则 ack 并
   * 从死信里摘掉。刻意不提供「全部重放」，所以这里必须带 seq。
   */
  function replayDeadLetter(topic, seq, subscriberId) {
    assertOpen()
    const [event] = backend.read({ topic, fromSeq: Number(seq), limit: 1 })
    if (!event || event.seq !== Number(seq)) {
      throw evError(CODES.DEAD, `没有 seq=${seq} 的 ${topic} 事件`, { topic, seq })
    }
    const target = [...subscriptions].find((sub) => sub.id === subscriberId)
    if (!target) throw evError(CODES.DEAD, `订阅者 ${subscriberId} 不在线`, { subscriberId })
    backend.fail(subscriberId, seq, new Error('dead-letter replay reset'), { dead: false })
    backend.db
      .prepare('UPDATE dsh_attempt SET attempt = 0, dead = 0, nextRetryAt = NULL WHERE subscriberId = ? AND seq = ?')
      .run(String(subscriberId), Number(seq))
    void target.pump()
    return event
  }

  function close() {
    if (closed) return
    closed = true
    if (degradedProbeTimer) {
      clearInterval(degradedProbeTimer)
      degradedProbeTimer = null
    }
    for (const sub of subscriptions) sub.stop()
    subscriptions.clear()
    for (const timer of timers) clearTimeout(timer)
    timers.clear()
    backend.close()
  }

  return {
    registry,
    backend,
    defineEvent,
    publish,
    subscribe,
    replayDeadLetter,
    close,
    // 退让态：布尔给调用方 / 健康检查用，详情给日志和排障看；probeNow 手动探一次
    get degraded() {
      return degraded
    },
    get degradedInfo() {
      return degradedState
    },
    probeNow() {
      return probeOnce()
    },
    get frozen() {
      return registry.frozen
    },
    freeze() {
      registry.freeze()
    },
  }
}

// ---- 模块级默认实例：模块级函数是给宿主 import 进来直接用的 ----
let defaultInstance

function shared() {
  if (!defaultInstance) defaultInstance = createEvents({})
  return defaultInstance
}

export function defineEvent(def) {
  return shared().defineEvent(def)
}

export function publish(input) {
  return shared().publish(input)
}

export function subscribe(pattern, handler, opts) {
  return shared().subscribe(pattern, handler, opts)
}
