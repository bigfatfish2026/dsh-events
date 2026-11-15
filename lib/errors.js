/**
 * 错误码。publish 和投递侧共用一套前缀，日志和告警按码聚合，所以这里不给每种
 * 错误起新类，只给一个 EventError + code 字段。
 *
 * EV-001 类型注册冲突：同名同版本重复注册、裸名注册、注册表冻结后再注册
 * EV-002 schema 校验失败：payload 不符 schema、超出该类型的 maxBytes（默认 64KB）且策略为 reject、
 *        注册期用了本版未实现的 oversize: 'store'
 * EV-003 投递超时：单次投递在超时窗口内没等到 handler 结束（默认 30s，可关）；
 *        超时按一次失败走重试/死信，错误信息带 topic + subscriberId + 超时毫秒
 * EV-004 进死信：重试次数用尽，事件转入死信 topic
 * EV-005 后端不可用：写盘失败、磁盘满、连接断、库结构缺列；磁盘满（SQLITE_FULL /
 *        SQLITE_IOERR / ENOSPC）会触发退让：publish 快速失败、泵暂停保位点、定期探针恢复
 * EV-006 定时注册引用了未注册的 topic（定时器不在本库职责内，保留码位）
 * EV-007 发布时事件类型未注册或版本不匹配
 */

export const CODES = Object.freeze({
  REGISTRY: 'EV-001',
  SCHEMA: 'EV-002',
  TIMEOUT: 'EV-003',
  DEAD: 'EV-004',
  BACKEND: 'EV-005',
  SCHEDULE: 'EV-006',
  PUBLISH: 'EV-007',
})

export class EventError extends Error {
  constructor(code, message, details) {
    super(`[${code}] ${message}`)
    this.name = 'EventError'
    this.code = code
    this.details = details
  }
}

export function evError(code, message, details) {
  return new EventError(code, message, details)
}
