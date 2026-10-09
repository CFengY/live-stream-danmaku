import {
  ActionLike,
  TypeDanmaku,
  TypeStats,
  isDanmaku,
  isStats,
  type DanmakuMessage,
  type StatsData,
  type WsPacket,
} from '../lib/protocol'
import { ApiError, me } from './rest'

export type RoomStatus = 'connecting' | 'live' | 'reconnecting' | 'unauthorized' | 'closed'

export interface RoomEvents {
  onDanmaku: (message: DanmakuMessage) => void
  onStats: (stats: StatsData) => void
  onStatus: (status: RoomStatus, detail?: string) => void
  /** 成功把一条消息交给了 socket，用于"发出"计数。 */
  onSent: () => void
}

const BACKOFF_MS = [500, 1000, 2000, 4000, 8000]

/** 连续失败这么多次后，去问一次 /users/me，区分"服务端挂了"和"这张 token 已经失效"。 */
const PROBE_AFTER_ATTEMPTS = 3

/**
 * 一个房间的 WebSocket 连接，自带重连。
 *
 * 鉴权走 Sec-WebSocket-Protocol：浏览器原生 WebSocket 无法设置 Authorization
 * 请求头，因此用 new WebSocket(url, ['bearer', token]) 把 JWT 带上去。
 * 服务端读同一个头并在握手响应里回显 'bearer'，不回显浏览器会直接断开。
 */
export class RoomConnection {
  private socket: WebSocket | null = null
  private attempt = 0
  private timer: number | null = null
  private stopped = false

  constructor(
    private readonly room: string,
    private readonly token: string,
    private readonly events: RoomEvents,
  ) {}

  start(): void {
    if (this.socket || this.timer !== null) return
    this.stopped = false
    this.open()
  }

  /** 主动断开，不再重连。重复调用无副作用。 */
  close(): void {
    this.stopped = true
    if (this.timer !== null) {
      window.clearTimeout(this.timer)
      this.timer = null
    }
    const socket = this.socket
    this.socket = null
    socket?.close()
  }

  /** 返回是否真的发出去了。连接未就绪时返回 false，由界面提示。 */
  say(content: string): boolean {
    return this.post({ type: TypeDanmaku, room_id: this.room, data: { content } })
  }

  like(count = 1): boolean {
    return this.post({ type: ActionLike, room_id: this.room, data: { count } })
  }

  private post(packet: WsPacket): boolean {
    if (this.socket?.readyState !== WebSocket.OPEN) {
      return false
    }
    this.socket.send(JSON.stringify(packet))
    this.events.onSent()
    return true
  }

  private open(): void {
    if (this.stopped) return
    this.events.onStatus(this.attempt === 0 ? 'connecting' : 'reconnecting')

    const scheme = location.protocol === 'https:' ? 'wss' : 'ws'
    // BASE_URL 由 Vite 按部署的 base 注入：根路径时是 '/'，子路径时是 '/danmaku/'。
    const url = `${scheme}://${location.host}${import.meta.env.BASE_URL}ws?room=${encodeURIComponent(this.room)}`

    let socket: WebSocket
    try {
      socket = new WebSocket(url, ['bearer', this.token])
    } catch {
      this.scheduleRetry()
      return
    }
    this.socket = socket

    socket.onopen = () => {
      this.attempt = 0
      this.events.onStatus('live')
    }
    socket.onmessage = (event) => this.handleFrame(event.data)
    // onerror 之后一定会跟一个 onclose，重连逻辑统一放在 onclose 里，避免触发两次。
    socket.onerror = () => {}
    socket.onclose = () => {
      if (this.socket !== socket) return
      this.socket = null
      this.scheduleRetry()
    }
  }

  /**
   * 处理收到的帧。
   *
   * 服务端会把多条弹幕合并进同一帧来省系统调用（见 internal/ws/client.go
   * 的写合并），帧内用换行分隔。只有一条时就是普通 JSON——两种情况都走这里，
   * 所以不必区分。编码 JSON 时字符串里的换行会被转义，裸换行不会出现在正文里。
   */
  private handleFrame(raw: unknown): void {
    if (typeof raw !== 'string') return
    for (const line of raw.split('\n')) {
      if (line) this.dispatch(line)
    }
  }

  private dispatch(raw: string): void {
    let packet: WsPacket
    try {
      packet = JSON.parse(raw) as WsPacket
    } catch {
      return // 服务端不该发非 JSON；忽略比让界面崩掉好
    }
    switch (packet.type) {
      case TypeDanmaku:
        if (isDanmaku(packet.data)) this.events.onDanmaku(packet.data)
        break
      case TypeStats:
        if (isStats(packet.data)) this.events.onStats(packet.data)
        break
      default:
        break
    }
  }

  private scheduleRetry(): void {
    if (this.stopped) return
    const delay = BACKOFF_MS[Math.min(this.attempt, BACKOFF_MS.length - 1)] ?? 8000
    this.attempt += 1
    this.events.onStatus('reconnecting', `第 ${this.attempt} 次重连`)
    if (this.attempt === PROBE_AFTER_ATTEMPTS) {
      void this.probeSession()
    }
    this.timer = window.setTimeout(() => {
      this.timer = null
      this.open()
    }, delay)
  }

  /**
   * 重连反复失败时，用一次普通请求判断 token 是否还有效。
   *
   * WebSocket 握手被拒时，浏览器不把 HTTP 状态码交给脚本，只有 1006；
   * 靠这个探测才能把"服务端没起"和"登录已失效"分开，给出不同的提示。
   */
  private async probeSession(): Promise<void> {
    try {
      await me(this.token)
    } catch (error) {
      if (error instanceof ApiError && error.status === 401) {
        this.close()
        this.events.onStatus('unauthorized', '登录已失效，重新登录后再进入房间')
      }
    }
  }
}
