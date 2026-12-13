import { useRef } from 'react'
import { Brand, Icon } from './Icon'

export function EntryHeader() {
  const guide = useRef<HTMLDialogElement>(null)

  return (
    <header className="entry-header">
      <Brand />
      <button className="guide" type="button" aria-haspopup="dialog" onClick={() => guide.current?.showModal()}>
        <Icon name="help" /> 使用说明
      </button>
      <a className="home" href="https://yfengc.me/me/">作者主页 <Icon name="external" /></a>
      <dialog className="panel guide-dialog" ref={guide} aria-labelledby="guide-title"
        onClick={event => { if (event.target === event.currentTarget) guide.current?.close() }}>
        <div>
          <button className="close" aria-label="关闭" type="button" onClick={() => guide.current?.close()}>
            <Icon name="close" />
          </button>
          <h2 id="guide-title">怎么一起发弹幕？</h2>
          <h3>选一个房间号</h3>
          <p>登录或注册时输入房间号。房间号可以用文字或数字，最多 50 个字符。</p>
          <h3>邀请朋友</h3>
          <p>在房间顶部复制房间号，分享给朋友。知道这个房间号的用户都能进入，请勿发送隐私信息。</p>
          <h3>发送弹幕</h3>
          <p>输入消息后按回车或点「发送」，在线的朋友就能看到。点击爱心给房间点赞，点击眼睛可以暂时隐藏弹幕。</p>
        </div>
      </dialog>
    </header>
  )
}
