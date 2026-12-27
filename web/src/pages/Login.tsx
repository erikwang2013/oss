import { useState } from 'react'
import { useLocation, useNavigate, useSearchParams } from 'react-router-dom'
import { App, Button, Card, Form, Input } from 'antd'
import { api, setToken } from '../api'
import { queryClient } from '../queryClient'
import Mascot from '../Mascot'

export default function Login() {
  const nav = useNavigate()
  const loc = useLocation()
  const [sp] = useSearchParams()
  const { message } = App.useApp()
  const [loading, setLoading] = useState(false)

  // 登录后回到原深链（RequireAuth 的 state.from 或 401 重定向的 ?next=）；只接受站内路径
  const nextPath = (() => {
    const fromState = (loc.state as { from?: { pathname?: string; search?: string } } | null)?.from
    const fromQuery = sp.get('next') ?? ''
    const raw =
      fromQuery.startsWith('/') && !fromQuery.startsWith('//')
        ? fromQuery
        : fromState?.pathname && fromState.pathname.startsWith('/') && fromState.pathname !== '/login'
          ? fromState.pathname + (fromState.search ?? '')
          : '/buckets'
    return raw
  })()

  const onFinish = async (v: { username: string; password: string }) => {
    setLoading(true)
    try {
      const { token } = await api<{ token: string }>('/api/v1/login', {
        method: 'POST',
        body: JSON.stringify(v),
      })
      setToken(token)
      queryClient.clear() // 不把上一用户的缓存带入新会话
      nav(nextPath, { replace: true })
    } catch (e) {
      message.error({
        content: e instanceof Error && e.message ? e.message : '登录失败',
        icon: <Mascot mood="terrified" size={22} alt="" />,
      })
    } finally {
      setLoading(false)
    }
  }

  return (
    <div
      style={{
        minHeight: '100vh',
        display: 'flex',
        flexDirection: 'column',
        alignItems: 'center',
        justifyContent: 'center',
        paddingBottom: 64,
        // 与主题同源的浅钢蓝渐变，登录页独立于控制台外壳
        background: 'linear-gradient(180deg, #eef4fb 0%, #f8fafc 55%, #f1f5f9 100%)',
      }}
    >
      <Mascot mood="joy" size={112} alt="OSS 控制台吉祥物" />
      <Card
        title="OSS 控制台"
        style={{ width: 'min(360px, 100%)', marginTop: 8, boxShadow: '0 8px 28px rgba(15, 23, 42, 0.08)' }}
      >
        <Form onFinish={onFinish} layout="vertical">
          <Form.Item name="username" label="用户名" rules={[{ required: true }]}>
            <Input autoFocus />
          </Form.Item>
          <Form.Item name="password" label="口令" rules={[{ required: true }]}>
            <Input.Password />
          </Form.Item>
          <Button type="primary" htmlType="submit" block loading={loading}>
            登录
          </Button>
        </Form>
      </Card>
    </div>
  )
}
