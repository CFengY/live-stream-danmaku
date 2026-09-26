// 认证接口。路径与 cmd/server/main.go 注册的路由一致。

export interface User {
  id: number
  username: string
}

export interface LoginResult {
  access_token: string
  token_type: string
  expires_in: number
  user: User
}

/** 带 HTTP 状态码的接口错误，供界面区分"该改输入"还是"该重试"。 */
export class ApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message)
    this.name = 'ApiError'
  }
}

/** status 为 0 表示请求根本没发出去（后端没起、代理不通）。 */
export const NETWORK_STATUS = 0

// 部署在子路径下时（如 /danmaku/），请求也要带同样的前缀。
// 由 Vite 按 base 在构建时注入，根路径部署时就是 '/'。
const BASE = import.meta.env.BASE_URL

async function request<T>(path: string, init: RequestInit): Promise<T> {
  let response: Response
  try {
    response = await fetch(`${BASE}${path}`, init)
  } catch {
    throw new ApiError('连不上服务器', NETWORK_STATUS)
  }
  if (response.status === 204) {
    return undefined as T
  }
  const text = await response.text()
  if (!response.ok) {
    throw new ApiError(text.trim() || response.statusText, response.status)
  }
  return text ? (JSON.parse(text) as T) : (undefined as T)
}

const jsonInit = (body: unknown): RequestInit => ({
  method: 'POST',
  headers: { 'Content-Type': 'application/json' },
  body: JSON.stringify(body),
})

export function register(username: string, password: string): Promise<{ user: User }> {
  return request('api/v1/auth/register', jsonInit({ username, password }))
}

export function login(username: string, password: string): Promise<LoginResult> {
  return request('api/v1/auth/login', jsonInit({ username, password }))
}

export function logout(token: string): Promise<void> {
  return request('api/v1/auth/logout', {
    method: 'POST',
    headers: { Authorization: `Bearer ${token}` },
  })
}

/** 用来判断一张 token 是否还有效；失效返回 401。 */
export function me(token: string): Promise<{ user: User }> {
  return request('api/v1/users/me', { headers: { Authorization: `Bearer ${token}` } })
}

/**
 * 把接口错误翻译成界面的说法。
 *
 * 后端返回的是英文错误码描述，直接透给使用者没有意义；这里按状态码和
 * 当前所处的操作重新表述，并且说清楚下一步该做什么。
 */
export function describeAuthError(error: unknown, action: 'login' | 'register'): string {
  if (!(error instanceof ApiError)) {
    return '出了点问题，再试一次'
  }
  if (error.status === NETWORK_STATUS) {
    return '连不上服务器，确认后端已经启动（go run ./cmd/server）'
  }
  switch (error.status) {
    case 400:
      return action === 'register'
        ? '用户名需 3–50 位字母、数字或下划线，密码需 8–72 字节'
        : '请求格式不对，重试一次'
    case 401:
      return '用户名或密码不对'
    case 409:
      return '这个用户名已经被占用，换一个'
    case 503:
      return '服务暂时不可用（Redis 连接异常），稍后再试'
    default:
      return `服务器返回 ${error.status}`
  }
}

/** 非表单场景的错误描述，例如重连前的 token 校验。 */
export function describeRequestError(error: unknown): string {
  if (error instanceof ApiError) {
    if (error.status === NETWORK_STATUS) return '连不上服务器'
    return `服务器返回 ${error.status}`
  }
  return '出了点问题'
}
