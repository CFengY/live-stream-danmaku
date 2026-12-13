import { useEffect, useRef, useState, type FormEvent } from 'react'
import type { RoomConnection } from '../api/room'
import { Icon } from './Icon'

interface Props {
  connection: RoomConnection | null
  /** 连接未就绪时，把消息交给上层提示。 */
  onBlocked: (reason: string) => void
}

const MAX_LEN = 200

/** 输入栏。形制取自电视的 lower third：贴底、横贯、不遮挡画面主体。 */
export function Composer({ connection, onBlocked }: Props) {
  const [draft, setDraft] = useState('')
  const [liked, setLiked] = useState(false)

  const likeTimer = useRef<number | undefined>(undefined)
  useEffect(() => () => window.clearTimeout(likeTimer.current), [])

  const send = (event: FormEvent) => {
    event.preventDefault()
    const content = draft.trim()
    if (!content) return
    if (!connection) {
      onBlocked('还没连上房间，稍等一下再发')
      return
    }
    // 服务端补齐 room_id / user_id / send_time，这里只送 content。
    if (connection.say(content.slice(0, MAX_LEN))) {
      setDraft('')
    } else {
      onBlocked('连接断了，消息没发出去')
    }
  }

  const like = () => {
    if (!connection) {
      onBlocked('还没连上房间，稍等一下再点赞')
      return
    }
    if (connection.like(1)) {
      setLiked(true)
      window.clearTimeout(likeTimer.current)
      likeTimer.current = window.setTimeout(() => setLiked(false), 550)
    } else {
      onBlocked('连接断了，请稍后再点赞')
    }
  }

  return (
    <form className="composer" onSubmit={send}>
      <div className="control composer__input">
        <Icon name="message" />
        <input value={draft} onChange={event => setDraft(event.target.value.slice(0, MAX_LEN))}
          placeholder="发一条弹幕…" aria-label="弹幕内容" autoComplete="off" maxLength={MAX_LEN} />
        {draft.length > 0 && (
          <span className="composer__count" aria-hidden="true">{draft.length}/{MAX_LEN}</span>
        )}
      </div>
      <button className="primary composer__send" type="submit" disabled={!draft.trim()} aria-label="发送">
        <Icon name="send" /><span>发送</span>
      </button>
      <button className="composer__like" type="button" onClick={like} data-liked={liked} aria-label="点赞">
        <Icon name="like" /><span>点赞</span>
      </button>
    </form>
  )
}
