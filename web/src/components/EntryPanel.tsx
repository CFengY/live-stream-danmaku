import { useState, type FormEvent } from 'react'
import { describeAuthError, login, register } from '../api/rest'
import type { Session } from '../hooks/useSession'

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
    setMode((current) => (current === 'login' ? 'register' : 'login'))
    setError(null)
  }

  return (
    <div className="entry">
      <header className="entry__head">
        <p className="label entry__eyebrow">LIVESTREAM DANMAKU</p>
        <h1 className="entry__title">直播弹幕</h1>
        <p className="entry__lede">
          {session
            ? `已登录为 ${session.user.username}。填个房间号进去。`
            : '进房间后，你发的每一句都会由服务端广播给房间里的所有连接。'}
        </p>
      </header>

      <form className="entry__form" onSubmit={enter}>
        {session ? (
          <div className="entry__account">
            <span className="label">当前账号</span>
            <span className="entry__account-name">
              {session.user.username}
              <button className="entry__link" type="button" onClick={onSignOut}>
                退出登录
              </button>
            </span>
          </div>
        ) : (
          <>
            <label className="field">
              <span className="label">用户名</span>
              <input
                className="field__input mono"
                value={username}
                onChange={(event) => setUsername(event.target.value)}
                placeholder="3–50 位字母、数字或下划线"
                autoComplete="username"
                autoCapitalize="none"
                spellCheck={false}
                required
              />
            </label>
            <label className="field">
              <span className="label">密码</span>
              <input
                className="field__input mono"
                type="password"
                value={password}
                onChange={(event) => setPassword(event.target.value)}
                placeholder="8–72 字节"
                autoComplete={mode === 'register' ? 'new-password' : 'current-password'}
                required
              />
            </label>
          </>
        )}

        <label className="field">
          <span className="label">房间</span>
          <input
            className="field__input mono"
            value={room}
            onChange={(event) => setRoom(event.target.value)}
            placeholder="1001"
            inputMode="numeric"
            required
          />
        </label>

        <div className="entry__actions">
          <button className="entry__submit" type="submit" disabled={busy}>
            {busy ? '处理中…' : mode === 'register' && !session ? '注册并进入' : '进入房间'}
          </button>
          {!session && (
            <button className="entry__link" type="button" onClick={switchMode}>
              {mode === 'login' ? '还没有账号？注册' : '已有账号？登录'}
            </button>
          )}
        </div>

        {/* 错误放在操作下方，紧挨着需要修改的地方。role=alert 让读屏器也能听到。 */}
        <p className="entry__error" role="alert">
          {error ?? notice ?? ''}
        </p>
      </form>
    </div>
  )
}
