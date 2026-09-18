// 与 internal/model/message.go 一一对应。改后端协议时这里要同步。

export const TypeDanmaku = 101
export const TypeStats = 102
export const ActionLike = 103

/** 所有 WebSocket 通信的外层信封。 */
export interface WsPacket {
  type: number
  room_id?: string
  data: unknown
}

/**
 * 弹幕消息。
 *
 * 客户端只发 content，room_id / user_id / send_time 都由服务端补齐——
 * 服务端不信任客户端自报的身份。
 */
export interface DanmakuMessage {
  id: number
  room_id: string
  user_id: number
  content: string
  /** RFC3339，服务端接受消息时打的时间戳。 */
  send_time: string
}

/** 房间统计，服务端每 3 秒推一次。 */
export interface StatsData {
  online: number
  likes: number
}

export function isDanmaku(value: unknown): value is DanmakuMessage {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as DanmakuMessage).content === 'string' &&
    typeof (value as DanmakuMessage).user_id === 'number'
  )
}

export function isStats(value: unknown): value is StatsData {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as StatsData).online === 'number' &&
    typeof (value as StatsData).likes === 'number'
  )
}
