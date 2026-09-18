import { useEffect, useRef } from 'react'
import { DanmakuStage } from '../lib/danmakuStage'

interface Props {
  /** 弹幕层就绪时回传实例，卸载时回传 null。必须用 useCallback 固定身份。 */
  onStage: (stage: DanmakuStage | null) => void
  /** 本机因为轨道占满或达到上限而丢弃了一条弹幕。 */
  onDrop: () => void
}

/**
 * 弹幕层的 React 外壳。
 *
 * 这里只负责挂载容器并把 DanmakuStage 交出去；弹幕本身不经过 React，
 * 由 DanmakuStage 直接增删 DOM。见 lib/danmakuStage.ts 的说明。
 */
export function DanmakuLayer({ onStage, onDrop }: Props) {
  const hostRef = useRef<HTMLDivElement>(null)
  const onDropRef = useRef(onDrop)
  onDropRef.current = onDrop

  useEffect(() => {
    const host = hostRef.current
    if (!host) return

    const stage = new DanmakuStage(host, { onDrop: () => onDropRef.current() })
    onStage(stage)

    return () => {
      stage.destroy()
      onStage(null)
    }
  }, [onStage])

  return <div className="danmaku-layer" ref={hostRef} aria-hidden="true" />
}
