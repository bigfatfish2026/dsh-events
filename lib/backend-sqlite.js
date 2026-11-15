/**
 * sqlite 后端：五个原语 append / read / ack / fail / pending。
 *
 * 驱动用 Node 内置的 `node:sqlite`（DatabaseSync），不装 better-sqlite3、
 * 不引入任何要编译的原生依赖。WAL 打开，busy_timeout 5s。
 *
 * 事件表就叫 `events`（不加 dsh_ 前缀），和宿主的业务表放同一个库文件里——
 * 这样「业务写 + 事件 append」才能落在同一个事务里，分库就得出双份。表结构由
 * 本仓自管：库里已有旧形状的 events 表（seq/ticketId/type/payload/ts 五列）时，
 * 迁移用 ALTER TABLE 补齐 eventId / version / durability / idempotencyKey，
 * 老行 version 回填 0、durability 回填 durable。
 *
 * 两处实现期定的细节：
 * - 幂等键落点：events.idempotencyKey 列 + 部分唯一索引
 *   (type, idempotencyKey) WHERE idempotencyKey IS NOT NULL；
 * - dsh_attempt 带 dead 列，进死信后置 1。
 *
 * 打开库不自动迁移：默认只校验结构，缺表缺列抛 EV-005 并指向
 * scripts/migrate-events.mjs；只有显式 migrate: true 才建表/补列。
 *
 * 事务性 outbox：append 默认自己开 BEGIN IMMEDIATE，但也可以挂在调用方的
 * transaction(fn) 里跑——没有它「业务写和事件 append 同事务」就落不了地。
 */
import { mkdirSync, statSync } from 'node:fs'
import { dirname } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { CODES, evError } from './errors.js'
import { applySchema, assertSchema, BUSY_TIMEOUT_MS } from './schema.js'

const MAX_PAYLOAD_BYTES = 64 * 1024

/** WAL 超过这个大小就在 publish 路径上顺手 checkpoint 一次（默认 4MB）。 */
export const WAL_CHECKPOINT_BYTES = 4 * 1024 * 1024

/**
 * 不是每次写都 stat：攒够这么多次 append 才看一眼 -wal 文件大小。
 * 64 次在本仓的写入频率下大约几分钟到几小时一次，stat 那点开销可以忽略。
 */
export const WAL_CHECKPOINT_EVERY = 64

const CHECKPOINT_MODES = new Set(['PASSIVE', 'FULL', 'TRUNCATE'])

function likePattern(topic) {
  const escaped = String(topic).replace(/[\\%_]/g, (c) => `\\${c}`)
  return escaped.replace(/\*/g, '%')
}

function toRecord(row) {
  let payload
  try {
    payload = JSON.parse(row.payload)
  } catch {
    payload = row.payload
  }
  return {
    seq: Number(row.seq),
    eventId: row.eventId ?? `legacy:${row.seq}`,
    name: row.type,
    version: Number(row.version ?? 0),
    durability: row.durability ?? 'durable',
    payload,
    createdAt: Date.parse(row.ts) || 0,
  }
}

export function createEventBackend(config = {}) {
  const file = config.path
  if (typeof file !== 'string' || !file) {
    throw evError(CODES.BACKEND, 'createEventBackend 需要一个 sqlite 文件路径 { path }', { path: file })
  }
  if (file !== ':memory:') mkdirSync(dirname(file), { recursive: true })

  let db
  try {
    db = new DatabaseSync(file)
    if (config.migrate) applySchema(db)
    else assertSchema(db)
    // 结构化之后再定等锁窗口：applySchema 里也设了一次同值，这里按配置覆盖，
    // 保证「所有打开 backend 的连接」都落在同一档（默认 5s）。
    const busyTimeoutMs = Number.isInteger(config.busyTimeoutMs) && config.busyTimeoutMs >= 0
      ? config.busyTimeoutMs
      : BUSY_TIMEOUT_MS
    db.exec(`PRAGMA busy_timeout=${busyTimeoutMs}`)
  } catch (error) {
    throw evError(CODES.BACKEND, `打不开事件库 ${file}：${String(error?.message ?? error)}`, {
      path: file,
      cause: error,
    })
  }

  const checkpointBytes = Number.isInteger(config.walCheckpointBytes) && config.walCheckpointBytes > 0
    ? config.walCheckpointBytes
    : WAL_CHECKPOINT_BYTES
  const checkpointEvery = Number.isInteger(config.walCheckpointEvery) && config.walCheckpointEvery > 0
    ? config.walCheckpointEvery
    : WAL_CHECKPOINT_EVERY
  let writesSinceCheck = 0
  let checkpoints = 0

  /** -wal 多大；:memory: 和还没建出 wal 的都是 0。 */
  function walSize() {
    if (file === ':memory:') return 0
    try {
      return statSync(`${file}-wal`).size
    } catch {
      return 0
    }
  }

  /**
   * 手动 checkpoint。默认 PASSIVE（不挡读者），没读者时再 TRUNCATE 把 -wal 截回 0，
   * 否则文件大小只会涨不会落。TRUNCATE 万一撞上长读者由 busy_timeout 兜底。
   */
  function checkpoint(mode = 'PASSIVE') {
    if (file === ':memory:') return { busy: 0, log: 0, checkpointed: 0 }
    const safeMode = CHECKPOINT_MODES.has(String(mode).toUpperCase()) ? String(mode).toUpperCase() : 'PASSIVE'
    try {
      const row = db.prepare(`PRAGMA wal_checkpoint(${safeMode})`).get()
      checkpoints += 1
      const result = { busy: Number(row?.busy ?? 0), log: Number(row?.log ?? 0), checkpointed: Number(row?.checkpointed ?? 0) }
      if (safeMode === 'PASSIVE' && result.busy === 0) {
        db.prepare('PRAGMA wal_checkpoint(TRUNCATE)').get()
      }
      return result
    } catch (error) {
      throw evError(CODES.BACKEND, `WAL checkpoint 失败：${String(error?.message ?? error)}`, { path: file, cause: error })
    }
  }

  /** publish 路径上偶尔看一眼 -wal 大小；攒够次数才 stat，不做成每次写都查。 */
  function maybeCheckpoint() {
    if (file === ':memory:') return false
    writesSinceCheck += 1
    if (writesSinceCheck < checkpointEvery) return false
    writesSinceCheck = 0
    if (walSize() < checkpointBytes) return false
    checkpoint('PASSIVE')
    return true
  }

  let depth = 0
  const stmts = new Map()
  const stmt = (sql) => {
    let cached = stmts.get(sql)
    if (!cached) {
      cached = db.prepare(sql)
      stmts.set(sql, cached)
    }
    return cached
  }

  function transaction(work) {
    if (depth > 0) return work()
    depth += 1
    db.exec('BEGIN IMMEDIATE')
    try {
      const out = work()
      db.exec('COMMIT')
      return out
    } catch (error) {
      try {
        db.exec('ROLLBACK')
      } catch {
        // 事务可能已经被 sqlite 自己回滚了，这里再回滚一次失败不算错
      }
      throw error
    } finally {
      depth -= 1
    }
  }

  /**
   * 磁盘满退让期间的可写探针：往 meta 里写一个探针键再回滚。
   * 只写一行、不碰业务事件、不推 lastSeq，回滚后库上不留可见痕迹；真磁盘满时
   * BEGIN / INSERT 会当场抛 SQLITE_FULL / SQLITE_IOERR，交给调用方判断。
   *
   * 已经在外层事务里（depth > 0）时没法再开一个事务，直接返回 true：这种情况下
   * 能不能写由外层事务自己的提交结果说了算，探测不添乱。
   */
  function probeWritable() {
    if (depth > 0) return true
    depth += 1
    try {
      db.exec('BEGIN IMMEDIATE')
      try {
        stmt("INSERT INTO meta(key, value) VALUES('probe', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value").run(
          String(Date.now()),
        )
      } finally {
        try {
          db.exec('ROLLBACK')
        } catch {
          // 写失败时 sqlite 可能已经自己回滚，这里再回滚一次失败不算错
        }
      }
      return true
    } finally {
      depth -= 1
    }
  }

  function nextSeq() {
    stmt("UPDATE meta SET value = CAST(CAST(value AS INTEGER) + 1 AS TEXT) WHERE key = 'lastSeq'").run()
    const row = stmt("SELECT CAST(value AS INTEGER) AS seq FROM meta WHERE key = 'lastSeq'").get()
    return Number(row?.seq ?? 0)
  }

  function append(record, options = {}) {
    if (!record || typeof record.name !== 'string') {
      throw evError(CODES.BACKEND, 'append 缺 name', { record })
    }
    const durability = record.durability ?? 'durable'
    const isDurable = durability === 'durable'
    const text = typeof record.payload === 'string' ? record.payload : JSON.stringify(record.payload ?? null)
    // 直接调 append 的调用方按 64KB 兜底；publish 会把它注册的类型上限传进来。
    const maxBytes = Number.isInteger(options.maxBytes) && options.maxBytes > 0 ? options.maxBytes : MAX_PAYLOAD_BYTES
    const bytes = Buffer.byteLength(text, 'utf8')
    if (isDurable && bytes > maxBytes) {
      throw evError(CODES.SCHEMA, `payload ${bytes} 字节，超过上限 ${maxBytes} 字节，拒绝写入`, {
        name: record.name,
        bytes,
        maxBytes,
      })
    }

    const seq = transaction(() => {
      const idem = record.idempotencyKey
      if (isDurable && idem != null) {
        const hit = stmt('SELECT seq FROM events WHERE type = ? AND idempotencyKey = ?').get(record.name, idem)
        if (hit) return Number(hit.seq)
      }
      const seq = nextSeq()
      const ts = new Date(record.createdAt ?? Date.now()).toISOString()
      stmt(
        `INSERT INTO events(seq, ticketId, type, payload, ts, eventId, version, durability, idempotencyKey)
         VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?)`,
      ).run(
        seq,
        typeof record.ticketId === 'string' ? record.ticketId : '',
        record.name,
        text,
        ts,
        record.eventId ?? null,
        Number.isInteger(record.version) ? record.version : 0,
        durability,
        idem ?? null,
      )
      return seq
    })
    // 事务收尾之后再看：checkpoint 不能在写事务里跑。
    maybeCheckpoint()
    return seq
  }

  function read(q = {}) {
    const topic = q.topic
    if (typeof topic !== 'string' || !topic) {
      throw evError(CODES.BACKEND, 'read 缺 topic', { q })
    }
    const fromSeq = Number.isFinite(q.fromSeq) ? Number(q.fromSeq) : 0
    const limit = Number.isFinite(q.limit) ? Math.max(1, Number(q.limit)) : 100
    let sql =
      'SELECT seq, eventId, type, version, durability, payload, ts FROM events WHERE type LIKE ? ESCAPE \'\\\' AND seq >= ?'
    const params = [likePattern(topic), fromSeq]
    if (q.sinceTs !== undefined) {
      sql += ' AND ts >= ?'
      params.push(new Date(q.sinceTs).toISOString())
    }
    sql += ' ORDER BY seq ASC LIMIT ?'
    params.push(limit)
    return stmt(sql).all(...params).map(toRecord)
  }

  function ack(subscriberId, seq) {
    const now = new Date().toISOString()
    transaction(() => {
      stmt(
        `INSERT INTO dsh_subscriber_cursor(subscriberId, lastAckSeq, updatedAt)
         VALUES(?, ?, ?)
         ON CONFLICT(subscriberId) DO UPDATE SET
           lastAckSeq = MAX(dsh_subscriber_cursor.lastAckSeq, excluded.lastAckSeq),
           updatedAt = excluded.updatedAt`,
      ).run(String(subscriberId), Number(seq), now)
      // 只清「没投成功但也没进死信」的尝试记录；dead 行留着给运维查（dead=1
      // 的行不挡队列，pending 里已经排掉了），人工重放时才重置。
      stmt('DELETE FROM dsh_attempt WHERE subscriberId = ? AND seq = ? AND dead = 0').run(
        String(subscriberId),
        Number(seq),
      )
    })
  }

  /**
   * 记一次失败。签名是 fail(subscriberId, seq, err, opts)：退避时间点要由订阅层
   * 按 retry 策略算，后端自己不知道策略，所以 opts 里带
   * { nextRetryAt, dead }。返回累加后的 attempt，方便调用方判断是否超限。
   */
  function fail(subscriberId, seq, err, opts = {}) {
    const message = err instanceof Error ? err.message : String(err ?? '')
    const nextRetryAt = opts.nextRetryAt === undefined || opts.nextRetryAt === null
      ? null
      : new Date(opts.nextRetryAt).toISOString()
    const dead = opts.dead ? 1 : 0
    return transaction(() => {
      stmt(
        `INSERT INTO dsh_attempt(subscriberId, seq, attempt, lastError, nextRetryAt, dead)
         VALUES(?, ?, 1, ?, ?, ?)
         ON CONFLICT(subscriberId, seq) DO UPDATE SET
           attempt = dsh_attempt.attempt + 1,
           lastError = excluded.lastError,
           nextRetryAt = excluded.nextRetryAt,
           dead = excluded.dead`,
      ).run(String(subscriberId), Number(seq), message, nextRetryAt, dead)
      const row = stmt('SELECT attempt FROM dsh_attempt WHERE subscriberId = ? AND seq = ?').get(
        String(subscriberId),
        Number(seq),
      )
      return Number(row?.attempt ?? 1)
    })
  }

  /**
   * 该订阅者还没 ack、且没进死信的 durable 事件 seq：由事件表左连 dsh_attempt
   * 得出；可选第二参数按 pattern 过滤（订阅层要用）。
   */
  function pending(subscriberId, options = {}) {
    const id = String(subscriberId)
    let sql = `
      SELECT e.seq AS seq
      FROM events e
      LEFT JOIN dsh_attempt a ON a.subscriberId = ? AND a.seq = e.seq
      LEFT JOIN dsh_subscriber_cursor c ON c.subscriberId = ?
      WHERE e.durability = 'durable'
        AND e.seq > COALESCE(c.lastAckSeq, 0)
        AND (a.dead IS NULL OR a.dead = 0)`
    const params = [id, id]
    if (typeof options.topic === 'string' && options.topic) {
      sql += " AND e.type LIKE ? ESCAPE '\\'"
      params.push(likePattern(options.topic))
    }
    sql += ' ORDER BY e.seq ASC'
    return stmt(sql).all(...params).map((row) => Number(row.seq))
  }

  // ---- 以下是订阅层要的基础设施，不属于五个原语（报告里单独列出） ----

  /** 读游标；没有这行返回 undefined，订阅层据此区分「首次订阅」和「重启续投」。 */
  function subscriberCursor(subscriberId) {
    const row = stmt('SELECT lastAckSeq FROM dsh_subscriber_cursor WHERE subscriberId = ?').get(String(subscriberId))
    return row === undefined ? undefined : Number(row.lastAckSeq)
  }

  /** 只在没有游标时写初值：replay=none 的首次订阅要落在「当前末尾」，只接新事件。 */
  function initSubscriberCursor(subscriberId, seq) {
    stmt(
      `INSERT INTO dsh_subscriber_cursor(subscriberId, lastAckSeq, updatedAt)
       VALUES(?, ?, ?)
       ON CONFLICT(subscriberId) DO NOTHING`,
    ).run(String(subscriberId), Number(seq), new Date().toISOString())
  }

  function lastSeq() {
    const row = stmt("SELECT CAST(value AS INTEGER) AS seq FROM meta WHERE key = 'lastSeq'").get()
    return Number(row?.seq ?? 0)
  }

  function attemptOf(subscriberId, seq) {
    const row = stmt('SELECT attempt, nextRetryAt, dead FROM dsh_attempt WHERE subscriberId = ? AND seq = ?').get(
      String(subscriberId),
      Number(seq),
    )
    if (!row) return { attempt: 0, nextRetryAt: null, dead: false }
    return { attempt: Number(row.attempt ?? 0), nextRetryAt: row.nextRetryAt ?? null, dead: Boolean(row.dead) }
  }

  function close() {
    stmts.clear()
    try {
      db.close()
    } catch {
      // 已经关过的库再关一次不算错
    }
  }

  return {
    // 五个原语
    append,
    read,
    ack,
    fail,
    pending,
    // 契约与基础设施
    transaction,
    // 磁盘满退让期间的极小写探针：能写返回 true，写不进去就把原错误抛出来
    probeWritable,
    subscriberCursor,
    initSubscriberCursor,
    lastSeq,
    attemptOf,
    // 运行期维护：WAL 大小与按大小 checkpoint（排障也看这两项）
    walSize,
    checkpoint,
    maybeCheckpoint,
    get checkpoints() {
      return checkpoints
    },
    close,
    get db() {
      return db
    },
    get path() {
      return file
    },
  }
}

export { MAX_PAYLOAD_BYTES }
