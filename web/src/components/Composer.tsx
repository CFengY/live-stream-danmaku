import { useState, type FormEvent } from 'react'
import type { RoomConnection } from '../api/room'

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
      window.setTimeout(() => setLiked(false), 240)
    }
  }

  return (
    <form className="composer" onSubmit={send}>
      <input
        className="composer__input"
        value={draft}
        onChange={(event) => setDraft(event.target.value.slice(0, MAX_LEN))}
        placeholder="说点什么…"
        aria-label="弹幕内容"
        autoComplete="off"
        maxLength={MAX_LEN}
      />
      <span className="composer__count mono" aria-hidden="true">
        {draft.length > 0 ? `${draft.length}/${MAX_LEN}` : ''}
      </span>
      <button className="composer__send" type="submit" disabled={!draft.trim()}>
        发送
      </button>
      <button
        className="composer__like"
        type="button"
        onClick={like}
        data-liked={liked ? 'true' : 'false'}
        aria-label="点赞"
      >
        ♥
      </button>
    </form>
  )
}
