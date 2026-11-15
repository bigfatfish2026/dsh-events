// 退避/重试用的定时器必须 unref：宿主该退时不能被一条等待重试的拍子拽住。
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { createEvents } from '../lib/index.js'
import { tempDb, cleanup, waitFor } from './helpers.mjs'

test('重试的 pendingTimer 已 unref（hasRef() 为 false）', async () => {
  const dbPath = tempDb()
  const events = createEvents({ path: dbPath, migrate: true, warn: () => {} })
  try {
    events.defineEvent({ name: 'app.hourly.tick', version: 1, durability: 'durable' })
    events.publish({ name: 'app.hourly.tick', payload: { boom: true } })
    const sub = events.subscribe('app.hourly.tick', () => {
      throw new Error('先失败一次，排个一分钟后的重试')
    }, {
      subscriberId: 'unref-sub',
      replay: { mode: 'all' },
      retry: { max: 3, backoff: { delays: [60_000] } },
    })

    await waitFor(() => sub.pendingTimer !== null)
    assert.equal(typeof sub.pendingTimer.hasRef, 'function')
    assert.equal(sub.pendingTimer.hasRef(), false, '退避定时器不该 ref 住事件循环')
  } finally {
    events.close()
    cleanup(dbPath)
  }
})
