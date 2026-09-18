import type { RoomStatus } from '../api/room'
import type { StatsData } from '../lib/protocol'

const STATUS_TEXT: Record<RoomStatus, string> = {
  connecting: '连接中',
  live: '上播中',
  reconnecting: '重连中',
  unauthorized: '登录已失效',
  closed: '未连接',
}

// 中文习惯的万/亿进位，比 1,234,567 更好读。
const compact = new Intl.NumberFormat('zh-CN', {
  notation: 'compact',
  maximumFractionDigits: 1,
})
const plain = new Intl.NumberFormat('zh-CN')

function formatCount(value: number): string {
  return value >= 10000 ? compact.format(value) : plain.format(value)
}

interface ReadoutProps {
  label: string
  value: number
}

/** OSD 读数的固定形制：上面极小宽字距的标签，下面等宽的数值。 */
function Readout({ label, value }: ReadoutProps) {
  return (
    <div className="readout">
      <span className="label">{label}</span>
      <span className="readout__value mono">{formatCount(value)}</span>
    </div>
  )
}

interface Props {
  room: string
  username: string
  status: RoomStatus
  detail?: string
  stats: StatsData
}

export function Osd({ room, username, status, detail, stats }: Props) {
  return (
    <>
      <div className="osd osd--tl">
        <span className="lamp" data-state={status}>
          <span className="lamp__dot" aria-hidden="true" />
          <span className="lamp__text">{STATUS_TEXT[status]}</span>
        </span>
        <span className="osd__meta">
          <span className="label">房间</span>
          <span className="mono osd__room">{room}</span>
        </span>
        <span className="osd__meta osd__meta--user">
          <span className="label">用户</span>
          <span className="osd__user">{username}</span>
        </span>
        {detail ? <span className="osd__detail">{detail}</span> : null}
      </div>

      <div className="osd osd--tr">
        <Readout label="在线" value={stats.online} />
        <Readout label="点赞" value={stats.likes} />
      </div>
    </>
  )
}
