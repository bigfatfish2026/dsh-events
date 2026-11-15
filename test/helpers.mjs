// 测试公用：每个用例一个临时库，互不串味。绝不碰 ~/.dsh 的真库。
import fs from 'node:fs'
import os from 'node:os'
import path from 'node:path'

export function tempDb() {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'dsh-events-test-'))
  return path.join(dir, 'events.db')
}

export function cleanup(dbPath) {
  const dir = path.dirname(dbPath)
  try {
    fs.rmSync(dir, { recursive: true, force: true })
  } catch {
    // 临时目录删不掉不影响测试结论
  }
}

export async function waitFor(predicate, { timeout = 2000, step = 5 } = {}) {
  const deadline = Date.now() + timeout
  for (;;) {
    const value = await predicate()
    if (value) return value
    if (Date.now() > deadline) throw new Error('waitFor 超时')
    await new Promise((resolve) => setTimeout(resolve, step))
  }
}

export const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms))
