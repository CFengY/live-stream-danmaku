import { useMemo, useSyncExternalStore } from 'react'
import { HISTORY_LEN, telemetry } from '../lib/telemetry'

/**
 * 房间的速率表。
 *
 * 借用 VU 表的读法：柱子是最近的到达速率，最新的在右边。它是这个房间里
 * 唯一一处"系统状态"的直接呈现——安静时它几乎贴地，人多时整条亮起来。
 */
export function RateStrip() {
  const state = useSyncExternalStore(telemetry.subscribe, telemetry.getSnapshot)

  const bars = useMemo(() => {
    const missing = Math.max(0, HISTORY_LEN - state.history.length)
    return [...new Array<number>(missing).fill(0), ...state.history]
  }, [state.history])

  // 量程自适应：柱子最高顶到当前窗口的峰值，并给一个下限，
  // 否则安静时一点点噪声就会画满整条。
  const ceiling = useMemo(() => Math.max(8, ...bars), [bars])

  return (
    <div className="rate">
      <div className="rate__bars" aria-hidden="true">
        {bars.map((value, index) => (
          <span
            key={index}
            className="rate__bar"
            style={{ transform: `scaleY(${Math.min(1, value / ceiling)})` }}
          />
        ))}
      </div>
      <div className="rate__readout">
        <span className="label">到达速率</span>
        <span className="mono rate__value">{state.rate.toFixed(0)}</span>
        <span className="rate__unit">条/秒</span>
      </div>
    </div>
  )
}
