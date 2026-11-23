# dsh-events

一个宿主无关的事件注册表加投递队列，后端是 sqlite（WAL）。

durable 事件落库，可 ack、可重放、失败走退避重试、耗尽进死信；volatile 事件只在
进程内广播，不落库、不占 seq、没有游标。没有构建步骤、没有原生依赖（用 Node 内置
的 `node:sqlite`），`lib/index.js` 是纯 ESM，测试直接 `node --test test/`。

它不关心宿主是谁：库文件路径由调用方给，事件名用你自己的命名空间。宿主可以是任何
一个 Node 进程，也可以挂在 Cordis 上跑（见下）。

## 能干什么

- 按「事件名 + 版本」注册类型，裸名、重复注册、发布未注册的类型当场报错；
- `publish` 同步返回并落库，消费者的 ack / 失败 / 退避 / 死信由库自己管；
- 幂等键去重，同一条事件重复 publish 折叠到首次的 seq；
- 单次投递超时、重试退避、死信人工重放；
- 磁盘满时退让：`publish` 快速失败、投递泵暂停但保住位点，盘一好自动恢复续投。

## 安装

需要 Node.js >= 22.5（用内置的 `node:sqlite`，没有原生依赖，也没有构建步骤）。

```bash
npm install dsh-events
# 没发包时直接链目录也行（宿主在 package.json 里写 "dsh-events": "link:../dsh-events"）
```

## 最小用法

```js
import { createEvents } from 'dsh-events'

const events = createEvents({ path: './events.db' })

events.defineEvent({ name: 'order.created', version: 1, durability: 'durable' })
events.publish({ name: 'order.created', payload: { orderId: 'o-1' } })
events.subscribe('order.*', (event) => {
  // 处理事件；抛错即这次投递失败，照 retry 策略重试
}, { subscriberId: 'order-worker', replay: { mode: 'all' } })
```

## 接口

```js
import { createEvents } from 'dsh-events'

const events = createEvents({ path: './events.db' })

// 事件名必须带命名空间（至少一个点）。order.* / app.* 只是示例，换成你自己的。
events.defineEvent({ name: 'order.created', version: 1, durability: 'durable' })
events.defineEvent({ name: 'app.hourly.tick', version: 1, durability: 'volatile' })

const { seq, eventId } = events.publish({
  name: 'order.created',
  payload: { orderId: 'o-1', rev: 1 },
  // 可选业务键：durable 事件写进 events.ticketId；不给就写空串
  ticketId: 'o-1',
  idempotencyKey: 'order.created:o-1:1',
})
// volatile 没有事件表游标，seq 是 null

const sub = events.subscribe('order.*', (event) => {
  // 处理事件
}, {
  subscriberId: 'order-worker',
  replay: { mode: 'all' },
  // 不传就是默认的 1 / 5 / 15 分钟
  deadLetter: 'dsh.dead',
  onDead: (error, event) => {},
})
```

模块级也导出 `defineEvent` / `publish` / `subscribe`，它们绑在一个懒创建的默认实例上
（库路径取 `DSH_EVENTS_DB`，没有就用 `~/.dsh/events/events.db`）。宿主里建议显式
`createEvents({ path })`，别靠默认实例。

要在 Cordis 宿主里挂：import `dsh-events/plugin`（`lib/plugin.js`），它导出
`name` / `Config` / `apply`，`path` 必填、`migrate` 默认 false，apply 里把实例
`provide` 成 `events` 服务，dispose 时关连接。挂载行由宿主的配置写，这个仓库不碰。
注意 Cordis 自己有个 `ctx.events`，取服务要用 `ctx.get('events')`。

## 边界

- `publish` 同步返回，不是 Promise。
- `publish` 的 `ticketId` 是可选字段：durable 事件落库时写进 `events.ticketId`，
  不给仍写空串；volatile 不落库，带不带都一样。
- 不做 RPC、不做跨进程、不做优先级车道、不做定时器。
- durable 走 `append → 投递 → ack`，volatile 走 `emit 后同步分发`，两条路不共用队列。
- payload 序列化后默认 64KB 上限，可按事件类型用 `maxBytes` 覆盖；超限拒收（`EV-002`）。
- 错误码：`EV-001` 注册冲突、`EV-002` schema/超限、`EV-003` 投递超时、`EV-004` 死信、
  `EV-005` 后端不可用（磁盘满会进退让，见下）、
  `EV-006` 定时注册引用了未注册的 topic（保留码位）、
  `EV-007` 发布时类型未注册或版本不匹配。

## 重试与退避

默认 `{ max: 3, backoff: { delays: [60_000, 300_000, 900_000] } }`，即 1 / 5 / 15 分钟。
几何退避 `{ baseMs, factor, capMs }` 也认，显式传了才走那一套。第 4 次失败进死信，
抛 `EV-004`，不自动复活；人工重放走 `replayDeadLetter(topic, seq, subscriberId)`。

## 投递超时

单次投递默认 30 秒上限（`DEFAULT_DELIVERY_TIMEOUT_MS`）。`createEvents({ deliveryTimeoutMs })`
设全局，传 `false` / `0` 关掉；`subscribe(..., { timeoutMs })` 按订阅覆盖（同样 `0` 关）。
超时算一次失败，抛 `EV-003`（信息带 topic、subscriberId、毫秒数），照常走重试/死信；
handler 晚归的 resolve/reject 被丢弃，不会补 ack、也不会二次写结果。

## 磁盘满退让

写盘碰到 `SQLITE_FULL(13)` / `SQLITE_IOERR(10)`（含子码，如 `SQLITE_IOERR_WRITE`）/ `ENOSPC`，
或错误信息含 `database or disk is full` 时，`publish` 抛 `EV-005`，`details` 带原始 sqlite code
和库路径，总线同时进入退让态：

- durable 的 `publish` 立即失败（`EV-005`，`details.degraded=true`），不再尝试写盘、不排队；
- 已有订阅的投递泵暂停：不 ack、不写尝试记录、位点停在原处，恢复后从原位续投；
- volatile 不落盘，照常广播，不受退让影响；
- 每 `degradedProbeMs`（默认 30s）用 `backend.probeWritable()` 往 `meta` 写一行探针再回滚，
  能写就自动退出退让、唤醒所有泵，并补上退让期订阅的游标初值；
- 进/出退让各一条日志（进 `warn`、出 `info`），探针失败不刷屏；退让态可看
  `events.degraded` / `events.degradedInfo`，也可手动 `events.probeNow()`。

## 建表与迁移

**打开库不自动迁移**：`createEventBackend({ path })` 只做只读结构校验，缺表缺列直接抛
`EV-005`，不会 ALTER 线上库。补结构必须手动跑：

```bash
node scripts/migrate-events.mjs ./events.db --dry-run  # 先看要执行什么
node scripts/migrate-events.mjs ./events.db            # 真跑，先自己备份
```

测试里传 `migrate: true` 才会自动建结构。

迁移只补列，不回填值。老库里 `eventId IS NULL` 的行要用回填脚本补（可重复执行，
marker 记在 `meta` 的 `backfill.events.v1`，跑过且没新行就 no-op）：

```bash
node scripts/backfill-legacy.mjs ./events.db --dry-run  # 只读，看行数/断口/lastSeq
node scripts/backfill-legacy.mjs ./events.db --force    # 真跑；写 ~/.dsh 或 $DSH_HOME 下必须加 --force
```

真跑前停掉写库的服务（停服期间不会有新事件进来，行数才对得上），跑完核三条：
`PRAGMA integrity_check` 为 ok、`eventId IS NULL` 为 0、marker 在。要回滚就
`UPDATE events SET eventId = NULL WHERE eventId LIKE 'legacy:%'` 再删 marker。
副本表 `events_backup_<日期>` 会留着当证据。

表：

- `events`：主表，列有 `seq` / `ticketId` / `type` / `payload` / `ts` /
  `eventId` / `version` / `durability` / `idempotencyKey`；老库缺的后四列由迁移补。
- `dsh_subscriber_cursor(subscriberId, lastAckSeq, updatedAt)`
- `dsh_attempt(subscriberId, seq, attempt, lastError, nextRetryAt, dead)`

## payloadSchema：以后怎么接 schemastery / zod

这一版只认**函数**校验器：返回 `false` 或抛错即 `EV-002`。

```js
events.defineEvent({
  name: 'order.created',
  version: 1,
  durability: 'durable',
  payloadSchema: (payload) => typeof payload?.orderId === 'string',
})
```

要接 schemastery / zod 时不改注册表结构，只加一个适配层，把 schema 对象包成函数：

```js
// schemastery
payloadSchema: (payload) => { z.object({...})(payload); return true }

// zod
payloadSchema: (payload) => schema.safeParse(payload).success
```

`lib/registry.js` 的 `normalize()` 里现在只放行 `typeof === 'function'`；接库的时候在那里
加一个「有 `parse` 或 `safeParse` 就当校验器」的分支即可，调用点不用动。

## 没做的

- `oversize: 'store'`：内容寻址存储。注册成 `store` 会在 `defineEvent` 直接抛 `EV-002`，
  不留运行期地雷。
- `concurrency > 1`：现在同一订阅串行投递，调大不生效。

## License

MIT，见 [LICENSE](./LICENSE)。
