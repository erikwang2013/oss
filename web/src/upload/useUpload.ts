import { useCallback, useRef } from 'react'

/** aetherupload-all.js 暴露的全局工厂实例（无类型定义，按契约声明）。 */
export type AetherInstance = {
  setGroup(g: string): AetherInstance
  setSavedPathField(sel: string): AetherInstance
  setPreprocessRoute(r: string): AetherInstance
  setUploadingRoute(r: string): AetherInstance
  setLaxMode(b: boolean): AetherInstance
  success(cb: () => void): AetherInstance
  upload(): void
}
declare global {
  interface Window {
    aetherupload?: (el: Element) => AetherInstance
  }
}

/**
 * 统计上传期间对 `/aetherupload/uploading` 的 POST 次数，并在任意上传请求
 * 非 2xx / 网络失败时回调 `onFailure`（脚本对硬失败不回调 success）。
 * zepto 的 $.ajax 底层走 window.XMLHttpRequest，所以包一层即可。
 * ponytail: 包全局 XHR 而非改脚本；若上游以后加 onProgress/onInstant 回调，删掉它。
 */
export function countingUploadingPosts(opts: { onFailure?: () => void } = {}) {
  const Orig = window.XMLHttpRequest
  let count = 0
  let failed = false
  const reqs: XMLHttpRequest[] = []
  class Counting extends Orig {
    open(method: string, url: string | URL, ...rest: unknown[]) {
      const u = String(url)
      if (String(method).toUpperCase() === 'POST' && u.includes('/aetherupload/')) {
        if (u.includes('/aetherupload/uploading')) count++
        reqs.push(this)
        this.addEventListener('loadend', () => {
          // 只有 2xx 算成功；非 2xx / 网络错误（status 0）触发一次失败回调
          if (!failed && (this.status === 0 || this.status >= 400)) {
            failed = true
            opts.onFailure?.()
          }
        })
      }
      return (super.open as (...a: unknown[]) => void)(method, url, ...rest)
    }
  }
  window.XMLHttpRequest = Counting as unknown as typeof XMLHttpRequest
  return {
    count: () => count,
    abort: () => {
      for (const r of reqs) {
        try {
          r.abort()
        } catch {
          // 已完成的请求 abort 无副作用
        }
      }
    },
    restore: () => {
      // 只在顶层还是自己时才还原：后装先还原会踩掉更晚的包装
      if ((window.XMLHttpRequest as unknown) === Counting) window.XMLHttpRequest = Orig
    },
  }
}

export interface UploadOutcome {
  savedPath: string
  instant: boolean
}

/**
 * 驱动 aetherupload-all.js。调用前 `#aetherupload-wrapper` 下的四个 id 必须已在 DOM 里
 * （Task 9 的 UploadPanel 渲染），fileInput 内必须已有用户选好的文件。
 * savedPath 不调 setSavedPathField：库默认就在 wrapper 内找 `#aetherupload-savedpath`。
 */
export function useUpload(opts: { onFinished?: (outcome: UploadOutcome) => void; onFailed?: () => void }) {
  const genRef = useRef(0)
  const restoreRef = useRef<(() => void) | null>(null)
  const abortRef = useRef<(() => void) | null>(null)

  const start = useCallback(
    (fileInput: HTMLInputElement, group: string) => {
      const factory = window.aetherupload
      if (!factory)
        throw new Error('aetherupload-all.js 未加载：检查 index.html 的 /aetherupload-assets/aetherupload-all.js')
      // 脚本成功后会给 input 置 disabled，React 不会复位——同面板二次上传必须先清掉
      fileInput.removeAttribute('disabled')
      // 上一轮残留的追踪层先还原（失败路径曾经不还原，避免层层叠加）
      restoreRef.current?.()
      const gen = ++genRef.current
      const counter = countingUploadingPosts({
        onFailure: () => {
          if (gen !== genRef.current) return
          restoreRef.current?.()
          restoreRef.current = null
          abortRef.current = null
          opts.onFailed?.()
        },
      })
      restoreRef.current = counter.restore
      abortRef.current = counter.abort
      factory(fileInput)
        .setGroup(group)
        .setPreprocessRoute('/aetherupload/preprocess')
        .setUploadingRoute('/aetherupload/uploading')
        .setLaxMode(false)
        .success(() => {
          if (gen !== genRef.current) return // 关闭/重开后旧上传的回调作废
          counter.restore()
          restoreRef.current = null
          abortRef.current = null
          // 库在 callback 之前已把 savedPath 写进该节点（aetherupload-all.js 225/325 行）
          const savedPath =
            (
              fileInput.closest('#aetherupload-wrapper')?.querySelector('#aetherupload-savedpath') as
                | HTMLInputElement
                | null
            )?.value ?? ''
          opts.onFinished?.({ savedPath, instant: counter.count() === 0 })
        })
        .upload()
    },
    [opts],
  )

  const cancel = useCallback(() => {
    genRef.current++ // 丢弃旧回调
    abortRef.current?.()
    abortRef.current = null
    restoreRef.current?.()
    restoreRef.current = null
  }, [])

  return { start, cancel }
}
