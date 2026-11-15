/**
 * 库结构：建表 / 补列 / 校验，三件事分开写。
 *
 * 铁律：**打开库不许自动 ALTER**。线上库上 auto-migrate 是事故源，所以
 * createEventBackend 默认只做只读校验，缺表缺列就抛 EV-005 并
 * 指向迁移脚本；只有显式传 migrate: true（测试、或迁移脚本自己）才动结构。
 */
import { CODES, evError } from './errors.js'

/** 老 events 表缺的列；补的时候要看 PRAGMA table_info 免得重复 ALTER。 */
export const EVENT_COLUMNS = [
  ['eventId', 'TEXT'],
  ['version', 'INTEGER NOT NULL DEFAULT 0'],
  ['durability', "TEXT NOT NULL DEFAULT 'durable'"],
  ['idempotencyKey', 'TEXT'],
]

export const CORE_TABLES = ['events', 'meta', 'dsh_subscriber_cursor', 'dsh_attempt']

export const MIGRATE_HINT = 'node scripts/migrate-events.mjs <db 路径>'

/**
 * 等锁窗口：迁移路径和运行路径必须同值，否则迁移能等、跑起来一撞锁就 EV-005。
 * backend-sqlite.js 打开连接时无条件设这一档（schema 管结构，不管运行期 pragma）。
 */
export const BUSY_TIMEOUT_MS = 5000

export function columnsOf(db, table) {
  return new Set(
    db
      .prepare(`PRAGMA table_info(${table})`)
      .all()
      .map((row) => row.name),
  )
}

/** 只读：不建表、不补列、不改 pragma，只看缺什么。 */
export function inspectSchema(db) {
  const tables = new Set(
    db
      .prepare("SELECT name FROM sqlite_master WHERE type = 'table'")
      .all()
      .map((row) => row.name),
  )
  const missingTables = CORE_TABLES.filter((name) => !tables.has(name))
  const missingColumns = tables.has('events')
    ? EVENT_COLUMNS.map(([name]) => name).filter((name) => !columnsOf(db, 'events').has(name))
    : EVENT_COLUMNS.map(([name]) => name)
  let journalMode = 'unknown'
  try {
    journalMode = String(db.prepare('PRAGMA journal_mode').get()?.journal_mode ?? 'unknown')
  } catch {
    // 读不到就当不是 wal，交给 assertSchema 报
  }
  return { missingTables, missingColumns, journalMode }
}

export function assertSchema(db) {
  const { missingTables, missingColumns, journalMode } = inspectSchema(db)
  if (missingTables.length || missingColumns.length) {
    throw evError(
      CODES.BACKEND,
      `事件库结构不齐：缺表 [${missingTables.join(', ')}] 缺列 [${missingColumns.join(', ')}]。` +
        `打开库不自动迁移，先跑 ${MIGRATE_HINT}`,
      { missingTables, missingColumns },
    )
  }
  if (journalMode !== 'wal') {
    throw evError(CODES.BACKEND, `事件库 journal_mode=${journalMode}，不是 wal；先跑 ${MIGRATE_HINT}`, {
      journalMode,
    })
  }
}

/** 会改结构：只在迁移脚本或测试里显式调用。 */
export function applySchema(db) {
  db.exec('PRAGMA journal_mode=WAL')
  db.exec(`PRAGMA busy_timeout=${BUSY_TIMEOUT_MS}`)
  db.exec('PRAGMA foreign_keys=ON')

  db.exec(`
    CREATE TABLE IF NOT EXISTS events (
      seq            INTEGER PRIMARY KEY,
      ticketId       TEXT NOT NULL DEFAULT '',
      type           TEXT NOT NULL,
      payload        TEXT NOT NULL,
      ts             TEXT NOT NULL,
      eventId        TEXT,
      version        INTEGER NOT NULL DEFAULT 0,
      durability     TEXT NOT NULL DEFAULT 'durable',
      idempotencyKey TEXT
    );
  `)

  // 老库的这张表没有后四列，补上；新库走上面的 CREATE 就齐了。
  const have = columnsOf(db, 'events')
  for (const [name, ddl] of EVENT_COLUMNS) {
    if (!have.has(name)) db.exec(`ALTER TABLE events ADD COLUMN ${name} ${ddl}`)
  }

  db.exec(`
    CREATE INDEX IF NOT EXISTS idx_events_type_seq ON events(type, seq);
    CREATE UNIQUE INDEX IF NOT EXISTS idx_events_idem
      ON events(type, idempotencyKey) WHERE idempotencyKey IS NOT NULL;

    CREATE TABLE IF NOT EXISTS meta (
      key   TEXT PRIMARY KEY,
      value TEXT NOT NULL
    );
    INSERT OR IGNORE INTO meta(key, value) VALUES ('lastSeq', '0');

    CREATE TABLE IF NOT EXISTS dsh_subscriber_cursor (
      subscriberId TEXT PRIMARY KEY,
      lastAckSeq   INTEGER NOT NULL DEFAULT 0,
      updatedAt    TEXT NOT NULL
    );

    CREATE TABLE IF NOT EXISTS dsh_attempt (
      subscriberId TEXT NOT NULL,
      seq          INTEGER NOT NULL,
      attempt      INTEGER NOT NULL DEFAULT 0,
      lastError    TEXT,
      nextRetryAt  TEXT,
      dead         INTEGER NOT NULL DEFAULT 0,
      PRIMARY KEY (subscriberId, seq)
    );
    CREATE INDEX IF NOT EXISTS idx_dsh_attempt_next ON dsh_attempt(subscriberId, dead, nextRetryAt);
  `)
}
