import { demoSchedule } from '../lib/demoReset'

export function DemoNotice({ inRoom = false }: { inRoom?: boolean }) {
  return (
    <div className={inRoom ? 'demo-note demo-note--room' : 'demo-note'} role="note">
      <svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor"
        strokeWidth="1.9" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
        <circle cx="12" cy="12" r="9.5" />
        <path d="M12 6v6l4 2.5" />
      </svg>
      <div>
        <strong>仅供演示</strong>
        <span>{demoSchedule}</span>
        <p>清空账号和弹幕。{inRoom ? '勿发隐私信息。' : '请勿复用密码或发送隐私信息。'}</p>
      </div>
    </div>
  )
}
