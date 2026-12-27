import '@ant-design/v5-patch-for-react-19' // antd v5 的 React 19 兼容层，须在任何 antd 调用前 import
import React from 'react'
import ReactDOM from 'react-dom/client'
import { RouterProvider } from 'react-router-dom'
import { QueryClientProvider } from '@tanstack/react-query'
import { App as AntApp, ConfigProvider } from 'antd'
// 走 antd/es 的 ESM 源：`antd/locale/zh_CN`（CJS 包）经 Vite 8 预打包后默认导出是 { default: locale } 双层，
// ConfigProvider 取不到 Modal.okText 等字段，Modal 会退回英文 OK/Cancel
import zhCN from 'antd/es/locale/zh_CN'
import 'antd/dist/reset.css'
import { router } from './App'
import Mascot from './Mascot'
import { queryClient, setQueryErrorNotifier } from './queryClient'

// QueryCache.onError 在 React 树外拿不到 antd 的 message 实例：挂载一个空组件把
// message.error 注册到模块单例做桥接（全局仅挂一次，StrictMode 下重复赋值也无副作用）。
// 不用 antd 的静态 message.*：静态 API 不消费 ConfigProvider/App 上下文（主题、locale 全丢），
// 且与各页面 App.useApp() 的用法割裂；桥接值多 11 行换来同一条 message 通道。
// 入口文件无导出、不涉及 Fast Refresh；此组件只为把 message 注册进桥接单例
// oxlint-disable-next-line react/only-export-components
function GlobalNotifier() {
  const { message } = AntApp.useApp()
  React.useEffect(() => {
    // key 固定：多 query 同时失败时收敛为一条，不再叠 toast
    setQueryErrorNotifier((msg) => {
      message.error({ content: msg, key: 'query-error', icon: <Mascot mood="cry" size={22} alt="" /> })
    })
    return () => setQueryErrorNotifier(() => {})
  }, [message])
  return null
}

ReactDOM.createRoot(document.getElementById('root')!).render(
  <React.StrictMode>
    <ConfigProvider
      locale={zhCN}
      // 主题 token：主色对齐吉祥物的蓝色盒子（#3b82f6）；外壳白底、内容区浅灰底、
      // 标注 8px 圆角——全站观感由此一处控制，避免每页散装内联色值
      theme={{
        token: { colorPrimary: '#3b82f6', borderRadius: 8 },
        components: {
          Layout: { headerBg: '#ffffff', siderBg: '#ffffff', headerHeight: 56, bodyBg: '#f5f7fa' },
          Menu: { itemBorderRadius: 8, itemMarginInline: 12 },
        },
      }}
      // 所有空状态（各表格、列表）统一换成吉祥物：桶里空空的，它就沮丧
      renderEmpty={() => (
        <div style={{ textAlign: 'center', padding: '24px 0' }}>
          <Mascot mood="dejected" size={88} alt="暂无数据" />
          <div style={{ color: '#64748b', marginTop: 4 }}>暂无数据</div>
        </div>
      )}
    >
      <AntApp>
        <GlobalNotifier />
        <QueryClientProvider client={queryClient}>
          <RouterProvider router={router} />
        </QueryClientProvider>
      </AntApp>
    </ConfigProvider>
  </React.StrictMode>,
)
