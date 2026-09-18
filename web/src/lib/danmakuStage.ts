/** 单条弹幕占的纵向高度。 */
const LANE_HEIGHT = 38

/** 同一条轨道上，相邻两条弹幕之间的最小水平间距。 */
const LANE_GAP = 28

/** 从右边缘横穿到左边缘的基准时长，速度由它和舞台宽度推出。 */
const CROSS_SECONDS = 7

/** 同时存在的弹幕上限。超出后丢弃——浏览器排版不过来时，硬塞只会让整屏卡住。 */
const MAX_LIVE = 180

/**
 * 弹幕轨道区与舞台顶边的距离。
 *
 * 取 54px 是为了给顶部的 OSD 读数让出安全区——和电视一样，画面上的
 * 字幕不该跑到台标和时码那一条上去。顶部以下则整块都归弹幕。
 */
const LANE_TOP_INSET = 54

export interface DanmakuStageOptions {
  /** 因为轨道占满或达到上限而丢弃一条弹幕时调用。 */
  onDrop?: () => void
}

/**
 * 弹幕层。
 *
 * 直接操作 DOM 而不是走 React 状态：弹幕是高频、单向、用完即弃的元素，
 * 每条都触发一次组件重渲染会让整棵树跟着抖。这里的做法是容器交给 React，
 * 里面的弹幕由这个类自己增删。
 *
 * 轨道分配沿用经典算法：每条轨道记录"下一次可用的时刻"，等于上一条弹幕的
 * 尾部完全越过入场边的时刻，即 textWidth / speed。这样同轨不会追尾，
 * 而不同长度的弹幕各占各的时间，不需要为每条弹幕预留整段穿越时间。
 */
export class DanmakuStage {
  private laneFreeAt: number[] = []
  private live = 0
  private width = 0
  private speed = 200
  private font = ''
  private readonly painter: CanvasRenderingContext2D
  private readonly observer: ResizeObserver

  constructor(
    private readonly host: HTMLElement,
    private readonly options: DanmakuStageOptions = {},
  ) {
    const canvas = document.createElement('canvas')
    const painter = canvas.getContext('2d')
    if (!painter) {
      throw new Error('无法创建 2D 上下文，弹幕层不可用')
    }
    this.painter = painter
    this.syncFont()
    this.observer = new ResizeObserver(() => this.syncLanes())
    this.observer.observe(host)
    this.syncLanes()
  }

  /**
   * 量文字宽度用 canvas 而不是先插入 DOM 再 getBoundingClientRect：
   * 后者每条弹幕都要触发一次强制回流，量大了会明显掉帧。
   * 为了量得准，字体直接从真实弹幕元素的计算样式里读，不另写一份。
   */
  private syncFont(): void {
    const probe = document.createElement('span')
    probe.className = 'danmaku'
    probe.textContent = '测量'
    probe.style.cssText = 'position:absolute;visibility:hidden;pointer-events:none'
    this.host.appendChild(probe)
    const style = getComputedStyle(probe)
    this.font = `${style.fontWeight} ${style.fontSize} ${style.fontFamily}`
    this.painter.font = this.font
    probe.remove()
  }

  /** 按当前尺寸重算轨道数与速度。窗口尺寸变化时由 ResizeObserver 调用。 */
  syncLanes(): void {
    const height = this.host.clientHeight
    const width = this.host.clientWidth
    if (width === 0 || height === 0) return

    const lanes = Math.max(1, Math.floor((height - LANE_TOP_INSET) / LANE_HEIGHT))
    if (lanes !== this.laneFreeAt.length) {
      this.laneFreeAt = new Array<number>(lanes).fill(0)
    }
    this.width = width
    this.speed = width / CROSS_SECONDS
  }

  /**
   * 推送一条弹幕。
   *
   * 参数：content：弹幕正文；own：是否为当前用户自己发的，用于视觉区分。
   * 返回：无；无可用轨道或已达上限时丢弃并回调 onDrop。
   */
  push(content: string, own: boolean): void {
    if (this.live >= MAX_LIVE) {
      this.options.onDrop?.()
      return
    }
    const textWidth = this.painter.measureText(content).width
    const lane = this.pickLane()
    if (lane < 0) {
      this.options.onDrop?.()
      return
    }

    const now = performance.now()
    const startX = this.width
    const endX = -textWidth
    const duration = ((startX - endX) / this.speed) * 1000

    const element = document.createElement('div')
    element.className = own ? 'danmaku danmaku--own' : 'danmaku'
    element.textContent = content
    element.style.top = `${LANE_TOP_INSET + lane * LANE_HEIGHT}px`
    element.style.transform = `translate3d(${startX}px, 0, 0)`
    this.host.appendChild(element)
    this.live += 1

    // Web Animations API 而不是 CSS keyframes：时长依赖文字宽度，每条都不同，
    // 而且它跑在合成器上，不会因为主线程忙而卡顿。
    const animation = element.animate(
      [
        { transform: `translate3d(${startX}px, 0, 0)` },
        { transform: `translate3d(${endX}px, 0, 0)` },
      ],
      { duration, easing: 'linear', fill: 'forwards' },
    )
    const release = () => {
      element.remove()
      this.live -= 1
    }
    animation.onfinish = release
    animation.oncancel = release

    // 本条弹幕的尾部越过右边缘后，这条轨道才允许下一条进入。
    this.laneFreeAt[lane] = now + ((textWidth + LANE_GAP) / this.speed) * 1000
  }

  /** 清空所有在飞的弹幕，用于退出房间。 */
  clear(): void {
    this.host.replaceChildren()
    this.live = 0
    this.laneFreeAt = this.laneFreeAt.map(() => 0)
  }

  destroy(): void {
    this.observer.disconnect()
    this.clear()
  }

  /** 在所有空闲轨道里随机取一条；顺序取第一条会让弹幕永远堆在顶部。 */
  private pickLane(): number {
    const now = performance.now()
    const count = this.laneFreeAt.length
    if (count === 0) return -1

    const free: number[] = []
    for (let i = 0; i < count; i += 1) {
      if ((this.laneFreeAt[i] ?? 0) <= now) free.push(i)
    }
    if (free.length === 0) return -1
    return free[Math.floor(Math.random() * free.length)] ?? -1
  }
}
