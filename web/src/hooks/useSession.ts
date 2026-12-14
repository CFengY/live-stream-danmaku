import { useCallback, useEffect, useState } from 'react'
import { isPastReset, watchDemoReset } from '../lib/demoReset'
import type { User } from '../api/rest'

export interface Session {
  token: string
  user: User
}

// sessionStorage 而不是 localStorage：关掉标签页即失效，也不会跨标签页共享。
// 这挡不住 XSS（脚本照样读得到），只是把凭据的存在时间缩到一次会话。
const STORAGE_KEY = 'danmaku.session'

export function loadSession(): Session | null {
  try {
    const raw = sessionStorage.getItem(STORAGE_KEY)
    if (!raw) return null
    const parsed = JSON.parse(raw) as Session
    if (typeof parsed?.token !== 'string' || typeof parsed?.user?.username !== 'string') {
      return null
    }
    const segment = parsed.token.split('.')[1]
    if (segment) {
      const payload = JSON.parse(atob(segment.replace(/-/g, '+').replace(/_/g, '/')))
      if (isPastReset(payload.iat)) {
        sessionStorage.removeItem(STORAGE_KEY)
        return null
      }
    }
    return parsed
  } catch {
    return null
  }
}

export function useSession() {
  const [session, setSession] = useState<Session | null>(loadSession)

  const signIn = useCallback((next: Session) => {
    try {
      sessionStorage.setItem(STORAGE_KEY, JSON.stringify(next))
    } catch {
      // 隐私模式下可能写不进去，此时仅保留在内存里，不影响本次使用。
    }
    setSession(next)
  }, [])

  const signOut = useCallback(() => {
    try {
      sessionStorage.removeItem(STORAGE_KEY)
    } catch {
      /* 同上 */
    }
    setSession(null)
  }, [])

  useEffect(() => {
    if (session) return watchDemoReset(signOut)
  }, [session, signOut])

  return { session, signIn, signOut }
}
