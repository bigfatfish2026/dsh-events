#!/usr/bin/env node
/**
 * 一次性回填：把事件交给 dsh-events 管理之前直写进 `events` 表的老行，补成
 * 插件认的字段形状，并留一份旧表副本、在 `meta` 里记一笔。
 *
 * 要做的事：
 * - `events` 表补 `eventId` / `version` / `durability` 三列，老行回填；
 * - 旧表副本 `events_backup_<日期>` 只读保留，回滚时把门面切回去；
 * - 回填只跑一次，跑没跑过记在 `meta` 里。
 *
 * 这里说的「老行」= `eventId IS NULL` 的行，不是 `type='legacy'` 的行。
 * legacy 只是老行里最早那批（payload 里没有 `kind`，接管前落库时 type 写成
 * legacy），此后的裸 kind 行（delivered/reported/…）同样没有 eventId。
 * 插件自己 publish 的行 eventId 非空。
 *
 * 语义边界：只补「字段形状」，不动 payload / type / seq / ts / ticketId，不造
 * 幂等键，不碰业务侧投影。所以宿主的投影重建结果在回填前后必须逐条一致——
 * 演练就是拿这个当验收。
 *
 * 可重复执行：第二次读到 marker、且没有待回填行，直接 no-op 退出 0。
 * 失败整体回滚：建副本表、UPDATE、写 marker 全在一个 BEGIN IMMEDIATE 里，
 * 事务内校验不过就 ROLLBACK，库上不留半截。
 *
 *   node scripts/backfill-legacy.mjs /tmp/x.db --dry-run
 *   node scripts/backfill-legacy.mjs /tmp/x.db
 *   node scripts/backfill-legacy.mjs ~/.dsh/events/events.db --force   # 真实目录
 *
 * 写真实 DSH 目录（~/.dsh 或 $DSH_HOME）下的库必须显式 --force。
 *
 * 上生产前的三条通用要求（不针对任何具体部署）：
 * ① 先停掉所有写这张表的服务。脚本持写锁那零点几秒会让别的写入撞上
 *    busy_timeout（默认 5s），报 EV-005。
 * ② 先给整库做一份快照并确认是当天的，出事才有完整退路；快照任务不在本仓，
 *    由使用方自己安排。
 * ③ 先 `--dry-run` 看一眼行数 / 断口 / lastSeq（只读，不需要 --force），
 *    再真跑。
 *
 * 回滚两条路（代价从低到高）：
 * - 只撤回填（先停写方，跑完再起）：
 *   `UPDATE events SET eventId = NULL WHERE eventId LIKE 'legacy:%'`，改前先
 *   `SELECT COUNT(*)` 对一眼，再 `DELETE FROM meta WHERE key = 'backfill.events.v1'`。
 *   副本表 `events_backup_<日期>` 原样留着当证据；清掉 marker 后下次真跑会重新
 *   回填一遍，回填本身幂等，不是问题。
 * - 整库回滚：停写方，从当天的整库快照恢复（库文件连同 -wal/-shm 一起挪走），
 *   副本表随快照一起回来。
 */
import { createHash } from 'node:crypto'
import { homedir } from 'node:os'
import { join, resolve, sep } from 'node:path'
import { DatabaseSync } from 'node:sqlite'
import { inspectSchema } from '../lib/schema.js'

/** 脚本版本；改回填逻辑就 +1，marker 里会写，对不上就当没跑过。 */
const SCRIPT_VERSION = 'backfill-legacy/v1'
/** marker 的幂等键；同值重复跑 = no-op。 */
const IDEMPOTENCY_KEY = 'dsh-events:backfill-legacy:v1'
const MARKER_KEY = 'backfill.events.v1'
const EVENT_ID_PREFIX = 'legacy:'

const args = process.argv.slice(2)
const dryRun = args.includes('--dry-run')
const force = args.includes('--force')
const noSnapshot = args.includes('--no-snapshot')
const file = args.find((arg) => !arg.startsWith('--'))

if (!file) {
  console.error('用法：node scripts/backfill-legacy.mjs <db 路径> [--dry-run] [--no-snapshot] [--force]')
  process.exit(2)
}

/** 真实 DSH 目录：写要 --force；--dry-run 只读，放行但喊一声。 */
function assertSafeTarget(target) {
  const out = resolve(target)
  const roots = [join(homedir(), '.dsh')]
  if (process.env.DSH_HOME) roots.push(process.env.DSH_HOME)
  for (const root of roots.map((item) => resolve(item))) {
    if (out === root || out.startsWith(root + sep)) {
      if (dryRun) {
        console.warn(`注意：--dry-run 只读预览真实 DSH 目录：${out}`)
        continue
      }
      if (!force) {
        console.error(`拒绝写入 ${out}：这是真实 DSH 目录（${root}）。确认已在副本上演练过，再加 --force。`)
        process.exit(2)
      }
      console.warn(`注意：目标是真实 DSH 目录，--force 已确认：${out}`)
    }
  }
  return out
}

assertSafeTarget(file)

/** 本地日期，副本表名用；和 03:30 快照的日期口径一致（北京时间）。 */
function localDate(now = new Date()) {
  const parts = new Intl.DateTimeFormat('en-CA', {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
  }).format(now)
  return parts.replaceAll('-', '')
}

const backupTable = `events_backup_${localDate()}`

/** 表里现有的行形状：老行、legacy 行、seq 断口、幂等键重复、lastSeq。 */
function inspect(db) {
  const one = (sql) => db.prepare(sql).get()
  const total = Number(one('SELECT COUNT(*) AS c FROM events').c)
  const pending = Number(one('SELECT COUNT(*) AS c FROM events WHERE eventId IS NULL').c)
  const legacy = Number(one("SELECT COUNT(*) AS c FROM events WHERE type = 'legacy'").c)
  const minSeq = Number(one('SELECT COALESCE(MIN(seq), 0) AS m FROM events').m)
  const maxSeq = Number(one('SELECT COALESCE(MAX(seq), 0) AS m FROM events').m)
  const gaps = Number(
    one(
      'SELECT COUNT(*) AS c FROM (SELECT seq, LAG(seq) OVER (ORDER BY seq) AS p FROM events) ' +
        'WHERE p IS NOT NULL AND seq <> p + 1',
    ).c,
  )
  const badVersion = Number(
    one("SELECT COUNT(*) AS c FROM events WHERE version IS NULL OR typeof(version) <> 'integer'").c,
  )
  const badDurability = Number(
    one("SELECT COUNT(*) AS c FROM events WHERE durability IS NULL OR durability NOT IN ('durable','volatile')").c,
  )
  const idemDup = db
    .prepare(
      'SELECT type, idempotencyKey, COUNT(*) AS c FROM events WHERE idempotencyKey IS NOT NULL ' +
        'GROUP BY type, idempotencyKey HAVING c > 1',
    )
    .all()
  const lastSeq = Number(one("SELECT CAST(value AS INTEGER) AS v FROM meta WHERE key = 'lastSeq'")?.v ?? 0)
  return { total, pending, legacy, minSeq, maxSeq, gaps, badVersion, badDurability, idemDup, lastSeq }
}

/** legacy 行的指纹：回填只补列，这一坨（seq/type/payload/ts）一个字节都不许变。 */
function legacyFingerprint(db) {
  const hash = createHash('sha256')
  const rows = db.prepare("SELECT seq, type, payload, ts FROM events WHERE type = 'legacy' ORDER BY seq").all()
  for (const row of rows) hash.update(`${row.seq}\u0000${row.type}\u0000${row.ts}\u0000${row.payload}\u0001`)
  return { rows: rows.length, digest: hash.digest('hex') }
}

function readMarker(db) {
  const row = db.prepare('SELECT value FROM meta WHERE key = ?').get(MARKER_KEY)
  if (!row) return undefined
  try {
    return JSON.parse(row.value)
  } catch {
    return { broken: String(row.value) }
  }
}

function tableRowCount(db, name) {
  try {
    return Number(db.prepare(`SELECT COUNT(*) AS c FROM "${name.replaceAll('"', '""')}"`).get().c)
  } catch {
    return undefined
  }
}

const db = new DatabaseSync(file)
let exitCode = 0
try {
  const schema = inspectSchema(db)
  if (schema.missingTables.length || schema.missingColumns.length) {
    console.error(
      `结构不齐：缺表 [${schema.missingTables.join(', ') || '无'}] 缺列 [${schema.missingColumns.join(', ') || '无'}]`,
    )
    console.error('先跑 scripts/migrate-events.mjs 补结构，回填脚本不自己 ALTER。')
    process.exit(1)
  }

  const before = inspect(db)
  const beforeLegacy = legacyFingerprint(db)
  const marker = readMarker(db)

  console.log(`库：${resolve(file)}`)
  console.log(
    `现状：${before.total} 行，其中待回填（eventId IS NULL）${before.pending} 行，legacy ${before.legacy} 行；` +
      `seq ${before.minSeq}..${before.maxSeq}，断口 ${before.gaps} 处；meta.lastSeq=${before.lastSeq}`,
  )

  if (before.gaps || before.badVersion || before.badDurability) {
    console.error(
      `前置检查不过：断口 ${before.gaps} 处、version 异常 ${before.badVersion} 行、durability 异常 ${before.badDurability} 行`,
    )
    process.exit(1)
  }
  if (before.idemDup.length) {
    console.error(`前置检查不过：幂等键已有重复 ${before.idemDup.length} 组，先查清楚再回填`)
    process.exit(1)
  }
  if (before.lastSeq < before.maxSeq) {
    console.error(`前置检查不过：meta.lastSeq=${before.lastSeq} 小于 max(seq)=${before.maxSeq}，接着写会撞 seq`)
    process.exit(1)
  }

  // ---- 已经跑过：只有确认没有新的老行才算 no-op ----
  if (marker && marker.idempotencyKey === IDEMPOTENCY_KEY) {
    if (before.pending > 0) {
      console.error(
        `marker 说 ${marker.doneAt} 已回填 ${marker.targetRows} 行，但现在又冒出 ${before.pending} 行 eventId IS NULL。` +
          '说明还有绕开 dsh-events 的直写路径，先把门面收口，别用这个脚本盖住。',
      )
      process.exit(1)
    }
    const backupRows = marker.backupTable ? tableRowCount(db, marker.backupTable) : undefined
    console.log(
      `已回填过（${marker.doneAt}，${marker.sourceRows} 行，脚本 ${marker.scriptVersion}）；` +
        `副本表 ${marker.backupTable ?? '无'}${backupRows === undefined ? '（不存在）' : `（${backupRows} 行）`}。` +
        '本次 no-op。',
    )
    if (marker.scriptVersion !== SCRIPT_VERSION) {
      console.warn(`注意：marker 里是 ${marker.scriptVersion}，当前脚本 ${SCRIPT_VERSION}，口径不同但没新行就不动。`)
    }
    process.exit(0)
  }
  if (marker) {
    console.error(`meta 里已有 ${MARKER_KEY}，但幂等键对不上（${JSON.stringify(marker)}）。人看一眼再跑。`)
    process.exit(1)
  }

  // ---- 待回填计划 ----
  const plan = {
    scriptVersion: SCRIPT_VERSION,
    idempotencyKey: IDEMPOTENCY_KEY,
    sourceRows: before.total,
    targetRows: before.pending,
    legacyRows: before.legacy,
    backupTable: noSnapshot ? null : backupTable,
    doneAt: new Date().toISOString(),
  }
  console.log(
    `计划：把 ${before.pending} 行 eventId 补成 '${EVENT_ID_PREFIX}<seq>'；` +
      `version/durability 保持 ${before.total} 行全为 0/durable；` +
      `${noSnapshot ? '不建副本表（--no-snapshot）' : `副本表 ${backupTable}`}；` +
      `marker ${MARKER_KEY}`,
  )
  if (before.pending === 0) {
    console.log('没有待回填行，只写 marker 记账。')
  }
  if (dryRun) {
    console.log('--dry-run：什么都没动')
    process.exit(0)
  }

  // ---- 一个事务干完：建副本 → 回填 → 记账 → 事务内校验 ----
  db.exec('BEGIN IMMEDIATE')
  try {
    if (!noSnapshot) {
      const existing = tableRowCount(db, backupTable)
      if (existing !== undefined) {
        if (existing !== before.total) {
          throw new Error(`副本表 ${backupTable} 已存在但行数 ${existing} ≠ 当前 ${before.total}，别覆盖，换个日期或人工清`)
        }
        console.log(`副本表 ${backupTable} 已存在且行数一致（${existing} 行），复用`)
      } else {
        db.exec(`CREATE TABLE "${backupTable}" AS SELECT * FROM events`)
        const copied = tableRowCount(db, backupTable)
        if (copied !== before.total) throw new Error(`副本表行数 ${copied} ≠ 源 ${before.total}`)
        console.log(`副本表 ${backupTable} 建好：${copied} 行`)
      }
      plan.backupTable = backupTable
    }

    const updated = db
      .prepare(`UPDATE events SET eventId = '${EVENT_ID_PREFIX}' || seq WHERE eventId IS NULL`)
      .run()
    console.log(`回填 ${Number(updated.changes)} 行 eventId`)

    // 事务内校验：过不了就整体回滚，库上不留半截
    const mid = inspect(db)
    const midLegacy = legacyFingerprint(db)
    const problems = []
    if (mid.total !== before.total) problems.push(`行数 ${mid.total} ≠ ${before.total}`)
    if (mid.pending !== 0) problems.push(`还剩 ${mid.pending} 行没 eventId`)
    if (mid.gaps !== 0) problems.push(`seq 断口 ${mid.gaps} 处`)
    if (midLegacy.rows !== beforeLegacy.rows) problems.push(`legacy 行数 ${midLegacy.rows} ≠ ${beforeLegacy.rows}`)
    if (midLegacy.digest !== beforeLegacy.digest) problems.push('legacy 行内容变了')
    if (mid.idemDup.length) problems.push(`幂等键重复 ${mid.idemDup.length} 组`)
    if (mid.lastSeq < mid.maxSeq) problems.push(`meta.lastSeq=${mid.lastSeq} < max(seq)=${mid.maxSeq}`)
    if (problems.length) throw new Error(`事务内校验不过：${problems.join('；')}`)

    db.prepare('INSERT INTO meta(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value').run(
      MARKER_KEY,
      JSON.stringify({
        ...plan,
        doneAt: new Date().toISOString(),
        verified: {
          rows: mid.total,
          seqMin: mid.minSeq,
          seqMax: mid.maxSeq,
          legacyRows: midLegacy.rows,
          legacyDigest: midLegacy.digest,
        },
      }),
    )
    db.exec('COMMIT')
  } catch (error) {
    try {
      db.exec('ROLLBACK')
    } catch {
      // sqlite 可能已经自己回滚，这里再回滚一次失败不算错
    }
    console.error(`回填失败，已整体回滚：${String(error?.message ?? error)}`)
    process.exit(1)
  }

  // ---- 提交后只读复核 ----
  const after = inspect(db)
  const afterLegacy = legacyFingerprint(db)
  const marker2 = readMarker(db)
  console.log(
    `完成：${after.total} 行（回填前 ${before.total}），eventId 缺 ${after.pending} 行，` +
      `seq ${after.minSeq}..${after.maxSeq}，断口 ${after.gaps} 处，legacy ${afterLegacy.rows} 行指纹一致 ${afterLegacy.digest === beforeLegacy.digest}`,
  )
  console.log(
    `marker：${marker2.doneAt}，幂等键 ${marker2.idempotencyKey}，源 ${marker2.sourceRows} 行 → 目标 ${marker2.targetRows} 行，` +
      `副本 ${marker2.backupTable ?? '无'}`,
  )
  console.log('再跑一次应当是 no-op；回滚就把门面切回直写、删回填列（或从副本表还原）。')
} catch (error) {
  console.error(`回填脚本出错：${String(error?.message ?? error)}`)
  exitCode = 1
} finally {
  db.close()
}
process.exit(exitCode)
