#!/usr/bin/env node
/**
 * 事件库迁移：给已有的库补 events 表结构（建表 / 补列）。
 *
 * 单独一个脚本、必须人手动跑，是因为打开库就自动 ALTER 是事故源。跑之前自己
 * 备份一份，先用 --dry-run 看将要执行的语句。
 *
 *   node scripts/migrate-events.mjs ./events.db --dry-run
 *   node scripts/migrate-events.mjs ./events.db
 */
import { DatabaseSync } from 'node:sqlite'
import { applySchema, inspectSchema, EVENT_COLUMNS } from '../lib/schema.js'

const args = process.argv.slice(2)
const dryRun = args.includes('--dry-run')
const file = args.find((arg) => !arg.startsWith('--'))

if (!file) {
  console.error('用法：node scripts/migrate-events.mjs <db 路径> [--dry-run]')
  process.exit(2)
}

const db = new DatabaseSync(file)
try {
  const before = inspectSchema(db)
  if (!before.missingTables.length && !before.missingColumns.length) {
    console.log(`结构已齐，不用动：${file}`)
    process.exit(0)
  }
  console.log(`库：${file}`)
  console.log(`缺表：${before.missingTables.join(', ') || '无'}`)
  console.log(`缺列：${before.missingColumns.join(', ') || '无'}`)
  if (before.missingColumns.length) {
    for (const [name, ddl] of EVENT_COLUMNS) {
      if (before.missingColumns.includes(name)) console.log(`  ALTER TABLE events ADD COLUMN ${name} ${ddl};`)
    }
  }
  if (dryRun) {
    console.log('--dry-run：什么都没动')
    process.exit(0)
  }
  applySchema(db)
  const after = inspectSchema(db)
  if (after.missingTables.length || after.missingColumns.length) {
    console.error(`迁移后仍不齐：缺表 [${after.missingTables}] 缺列 [${after.missingColumns}]`)
    process.exit(1)
  }
  console.log('迁移完成')
} finally {
  db.close()
}
