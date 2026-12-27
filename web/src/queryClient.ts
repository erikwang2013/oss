import { QueryCache, QueryClient } from '@tanstack/react-query'
import { ApiError } from './api'

// QueryCache.onError 在 React 树外拿不到 antd 的 message 实例：由 main.tsx 的
// GlobalNotifier 把 message.error 注册到模块单例做桥接。
let notifyError: (msg: string) => void = () => {}
export function setQueryErrorNotifier(fn: (msg: string) => void): void {
  notifyError = fn
}

// 模块级单例：登出/登录时由 App/Login 显式 clear()，避免上一用户缓存残留。
export const queryClient = new QueryClient({
  defaultOptions: { queries: { retry: false, refetchOnWindowFocus: false } },
  queryCache: new QueryCache({
    onError: (err) => {
      // 401 已由 api 层清 token + 跳登录，静默；其余查询错误要可见——否则查询失败与「暂无数据」在页面上无从区分
      if (err instanceof ApiError && err.status === 401) return
      notifyError(err.message || '请求失败')
    },
  }),
})
