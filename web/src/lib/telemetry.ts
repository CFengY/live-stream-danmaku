export interface Telemetry {
  /** 收到并渲染的弹幕总数。 */
  received: number
  /** 自己发出的条数（含点赞之外的动作）。 */
  sent: number
  /** 因为轨道占满或达到上限，本机主动丢掉的条数。 */
  dropped: number
  /** 重连次数。 */
  reconnects: number
  /** 平滑后的到达速率，条/秒。 */
  rate: number
  /** 速率条的采样历史，最新的在最后。 */
  history: readonly number[]
  /** 自己那条弹幕的广播延迟（毫秒）；没有样本时为 null。 */
  latency: number | null
}

const FLUSH_MS = 100

/** 速率条保留的采样数，配合 FLUSH_MS 即 6 秒窗口。 */
export const HISTORY_LEN = 60

/** 速率用指数平滑，避免 100ms 采样窗口造成柱子剧烈跳动。 */
const SMOOTHING = 0.65

const EMPTY: Telemetry = {
  received: 0,
  sent: 0,
  dropped: 0,
  reconnects: 0,
  rate: 0,
  history: [],
  latency: null,
}

/**
 * 房间遥测的外部 store。
 *
 * 计数如果直接进 React 状态，每条弹幕都会重渲染整棵树——弹幕速率高时
 * 渲染会成为瓶颈。这里把累积写进 store，通知按固定 100ms 节流，
 * 渲染频率因此与消息速率解耦：无论每秒来 1 条还是 1000 条，界面最多 10Hz 更新。
 *
 * 做成模块级单例是因为这个应用同时只维持一个房间连接；换房间时 reset()。
 */
class TelemetryStore {
  private state: Telemetry = EMPTY
  private readonly listeners = new Set<() => void>()
  private pending = { received: 0, sent: 0, dropped: 0, reconnects: 0 }
  private timer: number | null = null

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener)
    this.ensureTicking()
    return () => {
      this.listeners.delete(listener)
    }
  }

  getSnapshot = (): Telemetry => this.state

  /** 累加计数。同步、廉价，可以每条弹幕调用。 */
  bump(key: 'received' | 'sent' | 'dropped' | 'reconnects', amount = 1): void {
    this.pending[key] += amount
    this.ensureTicking()
  }

  /** 记录一条自己弹幕的广播延迟。 */
  recordLatency(ms: number): void {
    this.state = { ...this.state, latency: Math.round(ms) }
  }

  reset(): void {
    this.pending = { received: 0, sent: 0, dropped: 0, reconnects: 0 }
    this.state = EMPTY
    this.emit()
  }

  private ensureTicking(): void {
    if (this.timer !== null) return
    this.timer = window.setInterval(() => this.flush(), FLUSH_MS)
  }

  private flush(): void {
    const delta = this.pending
    this.pending = { received: 0, sent: 0, dropped: 0, reconnects: 0 }

    const instantaneous = delta.received * (1000 / FLUSH_MS)
    const rate = this.state.rate * SMOOTHING + instantaneous * (1 - SMOOTHING)
    const history = [...this.state.history, rate].slice(-HISTORY_LEN)

    const quiet =
      delta.received === 0 &&
      delta.sent === 0 &&
      delta.dropped === 0 &&
      delta.reconnects === 0 &&
      rate < 0.01

    if (quiet) {
      // 没有流量也没有计数变化时停止心跳，省掉空转的定时器。
      if (this.timer !== null) {
        window.clearInterval(this.timer)
        this.timer = null
      }
      return
    }

    this.state = {
      ...this.state,
      received: this.state.received + delta.received,
      sent: this.state.sent + delta.sent,
      dropped: this.state.dropped + delta.dropped,
      reconnects: this.state.reconnects + delta.reconnects,
      rate,
      history,
    }
    this.emit()
  }

  private emit(): void {
    for (const listener of this.listeners) listener()
  }
}

export const telemetry = new TelemetryStore()
