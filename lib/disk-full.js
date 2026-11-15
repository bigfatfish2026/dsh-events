/**
 * 磁盘满识别：把 sqlite / 系统层的「写不进去」错误从普通 EV-005 里分出来。
 *
 * 退让（degraded）只有一条触发条件：写盘失败是因为磁盘满。
 * 这里只做判断和描述，状态机在 index.js，探针在 backend-sqlite.js。
 *
 * 认这些：
 * - node:sqlite 的 errcode：SQLITE_FULL(13) 和 SQLITE_IOERR(10) 及其子码
 *   （如 SQLITE_IOERR_WRITE=778，低八位仍是 10）；
 * - 字符串码 SQLITE_FULL / SQLITE_IOERR / ENOSPC（fs 层 no space left on device）；
 * - 错误信息里的 "disk is full" / "database or disk is full" / "no space left on device"。
 *
 * 刻意不认 SQLITE_BUSY / SQLITE_LOCKED：那是等锁，退让解决不了，照旧走原路径。
 */

export const SQLITE_FULL = 13
export const SQLITE_IOERR = 10

/** sqlite 错误码的低八位是主码，高位是扩展子码（如 SQLITE_IOERR_WRITE）。 */
export function sqlitePrimaryCode(error) {
  if (!error) return null
  if (Number.isInteger(error.errcode)) return error.errcode & 0xff
  if (typeof error.code === 'number' && Number.isInteger(error.code)) return error.code & 0xff
  return null
}

export function isEnospcCode(code) {
  return code === 'ENOSPC' || code === 'SQLITE_FULL' || code === 'SQLITE_IOERR'
}

export function isDiskFullError(error) {
  if (!error) return false
  if (isEnospcCode(error.code)) return true
  const primary = sqlitePrimaryCode(error)
  if (primary === SQLITE_FULL || primary === SQLITE_IOERR) return true
  const message = String(error.message ?? '')
  return /disk is full|database or disk is full|no space left on device/i.test(message)
}

/**
 * 报告里要带「原始 sqlite code + 库路径」，code 拼成 SQLITE_FULL(13) 这种既有名字
 * 又有数字的样子；系统层 ENOSPC 原样返回。拿不到码就退回错误自身的 code / 未知。
 */
export function describeDiskFull(error) {
  const primary = sqlitePrimaryCode(error)
  let sqliteCode
  if (primary === SQLITE_FULL) sqliteCode = 'SQLITE_FULL(13)'
  else if (primary === SQLITE_IOERR) sqliteCode = 'SQLITE_IOERR(10)'
  else if (Number.isInteger(error?.errcode)) sqliteCode = `SQLITE_ERRCODE(${error.errcode})`
  else if (typeof error?.code === 'string' && error.code) sqliteCode = error.code
  else sqliteCode = 'UNKNOWN'
  return {
    sqliteCode,
    errcode: Number.isInteger(error?.errcode) ? error.errcode : null,
    errstr: error?.errstr ?? null,
    message: String(error?.message ?? error ?? ''),
  }
}
