const paths = {
  help: 'M22 12a10 10 0 1 1-20 0 10 10 0 0 1 20 0ZM9 9a3 3 0 0 1 6 0c0 2.5-3 2.5-3 5m0 3v.1',
  external: 'M5 19 19 5M6 5h13v13',
  close: 'M5 5l14 14M19 5 5 19',
  enter: 'M3 12h17m-7-7 7 7-7 7',
  leave: 'M10 4H5a2 2 0 0 0-2 2v12a2 2 0 0 0 2 2h5m-1-8h12m-5-5 5 5-5 5',
  user: 'M16 7.5a4 4 0 1 1-8 0 4 4 0 0 1 8 0ZM4 21a8 7 0 0 1 16 0',
  password: 'M6 10h12a2 2 0 0 1 2 2v7a2 2 0 0 1-2 2H6a2 2 0 0 1-2-2v-7a2 2 0 0 1 2-2ZM7 10V7a5 5 0 1 1 10 0v3m-5 4v3',
  room: 'M5 9h16M3 15h16M11 3 7 21M17 3l-4 18',
  show: 'M2 12q10-15 20 0-10 15-20 0ZM15 12a3 3 0 1 1-6 0 3 3 0 0 1 6 0Z',
  hide: 'M3 3l18 18M5 8a14 14 0 0 0-3 4q5 9 14 6M9 5q8-2 13 7l-2 3M10 10a3 3 0 0 0 4 4',
  copy: 'M9 8h10q2 0 2 2v9q0 2-2 2H9q-2 0-2-2v-9q0-2 2-2ZM4 16q-2 0-2-2V5q0-2 2-2h10q2 0 2 2',
  people: 'M13 8a4 4 0 1 1-8 0 4 4 0 0 1 8 0ZM2 20a7 6 0 0 1 14 0M16 4a4 4 0 0 1 0 8m1 2a6 6 0 0 1 5 6',
  like: 'M12 21C9 18 2 13.5 2 8.5 2 3 9 1 12 6c3-5 10-3 10 2.5 0 5-7 9.5-10 12.5Z',
  message: 'M8 20H5q-2 0-2-2V6q0-2 2-2h14q2 0 2 2v12q0 2-2 2h-6l-5 3ZM7 9h10M7 14h6',
  send: 'M22 2 2 10l8 4 4 8 8-20ZM10 14 22 2',
} as const

export function Icon({ name }: { name: keyof typeof paths }) {
  return (
    <svg className="icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.85"
      strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
      <path d={paths[name]} />
    </svg>
  )
}

export function Brand() {
  return (
    <div className="brand">
      <img alt="" width="42" height="39" src={import.meta.env.BASE_URL + 'favicon.svg'} />
      <span>直播弹幕</span>
    </div>
  )
}
