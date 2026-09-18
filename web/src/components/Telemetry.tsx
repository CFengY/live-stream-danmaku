import { useSyncExternalStore } from 'react'
import { telemetry } from '../lib/telemetry'

interface StatProps {
  label: string
  value: string
  unit?: string
}

function Stat({ label, value, unit }: StatProps) {
  return (
    <span className="stat">
      <span className="label">{label}</span>
      <span className="stat__value mono">{value}</span>
      {unit ? <span className="stat__unit">{unit}</span> : null}
    </span>
  )
}

interface Props {
  onLeave: () => void
  notice: string | null
}

/**
 * 机身上的一行读数。
 *
 * 「广播延迟」量的是服务端盖戳到本机收到的间隔，也就是消息经过 Redis
 * 扇出回到这条连接的时间——不含浏览器到服务端的那一段。它只在收到
 * 自己发的弹幕时更新，所以是"我这条消息绕了多久回来"。
 */
export function Telemetry({ onLeave, notice }: Props) {
  const state = useSyncExternalStore(telemetry.subscribe, telemetry.getSnapshot)

  return (
    <div className="telemetry">
      <div className="telemetry__stats">
        <Stat
          label="广播"
          value={state.latency === null ? '—' : String(state.latency)}
          unit={state.latency === null ? undefined : 'ms'}
        />
        <Stat label="收到" value={String(state.received)} unit="条" />
        <Stat label="发出" value={String(state.sent)} unit="条" />
        {/* 只在真的丢过时才出现，否则这行会有个永远为 0 的噪声读数。 */}
        {state.dropped > 0 && <Stat label="本机丢弃" value={String(state.dropped)} unit="条" />}
      </div>

      <div className="telemetry__tail">
        {notice ? (
          <span className="telemetry__notice" role="status">
            {notice}
          </span>
        ) : null}
        <button className="telemetry__leave" type="button" onClick={onLeave}>
          离开房间
        </button>
      </div>
    </div>
  )
}
