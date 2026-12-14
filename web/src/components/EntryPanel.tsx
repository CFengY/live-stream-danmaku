import { useState, type FormEvent } from 'react'
import { describeAuthError, login, register } from '../api/rest'
import type { Session } from '../hooks/useSession'
import { Icon } from './Icon'
import { EntryHeader } from './EntryHeader'
import { DemoNotice } from './DemoNotice'

interface Props {
  session: Session | null
  /** 来自上层的提示，例如"登录已失效"。表单自身的错误优先于它。 */
  notice?: string | null
  onEnter: (session: Session, room: string) => void
  onSignOut: () => void
}

type Mode = 'login' | 'register'

/** 房间号规则与服务端一致：去掉首尾空格后 1–50 个字符。 */
function roomProblem(room: string): string | null {
  const trimmed = room.trim()
  if (trimmed.length === 0) return '填一个房间号，进同一个房间的人才能互相看见'
  if ([...trimmed].length > 50) return '房间号最多 50 个字符'
  return null
}

export function EntryPanel({ session, notice, onEnter, onSignOut }: Props) {
  const [mode, setMode] = useState<Mode>('login')
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [room, setRoom] = useState('1001')
  const [visible, setVisible] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState<string | null>(null)

  const enter = async (event: FormEvent) => {
    event.preventDefault()
    if (busy) return

    const problem = roomProblem(room)
    if (problem) {
      setError(problem)
      return
    }
    const target = room.trim()

    // 已经有 session 时不需要再走账号，直接进房间。
    if (session) {
      onEnter(session, target)
      return
    }

    setBusy(true)
    setError(null)
    try {
      if (mode === 'register') {
        await register(username, password)
        // 注册只返回用户信息，不发 token，所以紧接着登录一次，
        // 省掉"注册成功请再登录"这一步。
      }
      const result = await login(username, password)
      onEnter({ token: result.access_token, user: result.user }, target)
    } catch (failure) {
      setError(describeAuthError(failure, mode))
    } finally {
      setBusy(false)
    }
  }

  const switchMode = () => {
    setVisible(false)
    setMode((current) => (current === 'login' ? 'register' : 'login'))
    setError(null)
  }

  return (
    <main className="entry">
      <EntryHeader />
      <div className="entry__body">
        <div className="welcome">
          <h1>一起发弹幕
            <svg viewBox="0 0 64 54" aria-hidden="true">
              <path fill="#ffd887" d="M28 1c0 14 6 22 19 24-13 2-19 10-19 24-1-14-6-22-19-24C22 23 27 15 28 1Z" />
              <path fill="#fff5dc" d="m53 2 2 8 7 2-7 3-2 7-2-7-7-3 7-2Zm-3 33 2 6 6 2-6 2-2 7-2-7-6-2 6-2Z" />
            </svg>
          </h1>
          <p>和朋友进入同一个房间，看见彼此的弹幕。</p>
        </div>
        <form className="panel entry__form" onSubmit={enter} aria-label={session ? '选择房间' : mode === 'login' ? '登录' : '注册'}>
          {session ? (
            <>
              <h2>选择房间</h2>
              <DemoNotice />
              <div className="account">
                <Icon name="user" />
                <span className="account__name" title={session.user.username}>{session.user.username}</span>
                <button type="button" onClick={onSignOut}>退出登录</button>
              </div>
            </>
          ) : (
            <>
              <div className="mode">
                <h2>{mode === 'login' ? '登录' : '注册'}</h2>
                <span>{mode === 'login' ? '没有账号？' : '已有账号？'}</span>
                <button type="button" disabled={busy} onClick={switchMode}>
                  {mode === 'login' ? '注册' : '登录'}
                </button>
              </div>
              <DemoNotice />
              <div className="field">
                <label htmlFor="username">用户名</label>
                <div className="control">
                  <Icon name="user" />
                  <input id="username" value={username} onChange={event => setUsername(event.target.value)}
                    placeholder={mode === 'register' ? '3–50 位字母、数字或下划线' : '请输入用户名'}
                    autoComplete="username" autoCapitalize="none" spellCheck={false} required />
                </div>
              </div>
              <div className="field">
                <label htmlFor="password">密码</label>
                <div className="control">
                  <Icon name="password" />
                  <input id="password" type={visible ? 'text' : 'password'} value={password}
                    onChange={event => setPassword(event.target.value)}
                    placeholder={mode === 'register' ? '8–72 字节' : '请输入密码'}
                    autoComplete={mode === 'register' ? 'new-password' : 'current-password'}
                    autoCapitalize="none" spellCheck={false} required />
                  <button type="button" className="visibility" aria-label={visible ? '隐藏密码' : '显示密码'}
                    onClick={() => setVisible(!visible)}>
                    <Icon name={visible ? 'hide' : 'show'} />
                  </button>
                </div>
              </div>
            </>
          )}
          <div className="field">
            <label htmlFor="room">房间号</label>
            <div className="control">
              <Icon name="room" />
              <input id="room" value={room} onChange={event => setRoom(event.target.value)}
                autoComplete="off" autoCapitalize="none" placeholder="输入约定好的房间号" required />
            </div>
          </div>
          {error || notice ? <p className="entry__error" role="alert">{error || notice}</p> : null}
          <button className="primary enter" type="submit" disabled={busy}>
            {busy ? '处理中…' : mode === 'register' && !session ? '注册并进入房间' : '进入房间'}
            <Icon name="enter" />
          </button>
        </form>
      </div>
    </main>
  )
}
