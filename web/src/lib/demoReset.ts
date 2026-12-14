// 北京时间每周一 04:00 是 UTC 周日 20:00，时间计算不依赖访客时区。
const firstReset = Date.UTC(1970, 0, 4, 20)
const week = 7 * 24 * 60 * 60 * 1000
export const demoSchedule = '每周一 04:00（北京时间）'

function nextReset(from: number) {
  return firstReset + (Math.floor((from - firstReset) / week) + 1) * week
}

// 服务端仍负责校验令牌。这里只控制浏览器里旧会话的显示和清理。
export function isPastReset(issuedAt: number | undefined) {
  return typeof issuedAt === 'number' && nextReset(issuedAt * 1000) <= Date.now()
}

export function watchDemoReset(expire: () => void) {
  const deadline = nextReset(Date.now())
  let timer: number
  function stop() {
    window.clearTimeout(timer)
    window.removeEventListener('pageshow', check)
    document.removeEventListener('visibilitychange', check)
  }
  function check() {
    window.clearTimeout(timer)
    const remaining = deadline - Date.now()
    if (remaining > 0) timer = window.setTimeout(check, remaining)
    else {
      stop()
      expire()
    }
  }
  // 后台标签页的定时器可能暂停，返回页面时再次核对。
  window.addEventListener('pageshow', check)
  document.addEventListener('visibilitychange', check)
  check()
  return stop
}
