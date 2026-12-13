import { useEffect, useRef, useState } from 'react'
import type { RoomStatus } from '../api/room'
import type { StatsData } from '../lib/protocol'
import { Brand, Icon } from './Icon'

const STATUS_TEXT: Record<RoomStatus, string> = {
  connecting: '连接中',
  live: '已连接',
  reconnecting: '重连中',
  unauthorized: '登录已失效',
  closed: '未连接',
}

const compact = new Intl.NumberFormat('zh-CN', { notation: 'compact', maximumFractionDigits: 1 })
const plain = new Intl.NumberFormat('zh-CN')

function formatCount(value: number): string {
  return value >= 10000 ? compact.format(value) : plain.format(value)
}

function RoomNumber({ room }: { room: string }) {
  const [feedback, setFeedback] = useState('')
  const timer = useRef<number | undefined>(undefined)
  const number = useRef<HTMLSpanElement>(null)
  useEffect(() => () => window.clearTimeout(timer.current), [])

  async function copy() {
    try {
      await navigator.clipboard.writeText(room)
      setFeedback('已复制房间号')
    } catch {
      if (!number.current) return
      const range = document.createRange()
      range.selectNodeContents(number.current)
      const selection = window.getSelection()
      selection?.removeAllRanges()
      selection?.addRange(range)
      setFeedback('请手动复制房间号')
    }
    window.clearTimeout(timer.current)
    timer.current = window.setTimeout(() => setFeedback(''), 2000)
  }

  return (
    <div className="room-number">
      <span>房间</span>
      <span ref={number} className="room-number__value" title={room}>{room}</span>
      <button type="button" onClick={copy} title="复制房间号" aria-label="复制房间号">
        <Icon name="copy" />
      </button>
      {feedback && <span className="copy-status" role="status">{feedback}</span>}
    </div>
  )
}

interface Props {
  room: string
  username: string
  status: RoomStatus
  detail?: string
  stats: StatsData
  onLeave: () => void
  showMessages: boolean
  onToggleMessages: () => void
}

export function Osd({ room, username, status, detail, stats, onLeave, showMessages, onToggleMessages }: Props) {
  const action = showMessages ? '隐藏弹幕' : '显示弹幕'
  return (
    <header className="osd">
      <div className="room-bar">
        <Brand />
        <RoomNumber room={room} />
        <div className="viewer">
          <Icon name="user" />
          <span title={username}>{username}</span>
        </div>
        <button className="leave" type="button" onClick={onLeave} aria-label="离开房间">
          <Icon name="leave" /><span>离开房间</span>
        </button>
      </div>
      <div className="room-overlay">
        <div className="readout">
          <span className="lamp" data-state={status} role="status">{detail || STATUS_TEXT[status]}</span>
          <span aria-label={stats.online + ' 人在线'}><Icon name="people" />{formatCount(stats.online)} 在线</span>
          <span aria-label={stats.likes + ' 次点赞'}><Icon name="like" />{formatCount(stats.likes)}</span>
        </div>
        <button className="visibility" type="button" title={action} onClick={onToggleMessages} aria-label={action}>
          <Icon name={showMessages ? 'show' : 'hide'} /><span>{action}</span>
        </button>
      </div>
    </header>
  )
}
