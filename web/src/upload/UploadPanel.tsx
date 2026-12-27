import { useRef, useState } from 'react'
import { App, Button, Modal, Select, Space, Table, Tag, Typography } from 'antd'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { api, type GroupInfo, type UploadRecord } from '../api'
import Mascot from '../Mascot'
import { humanSize } from '../format'
import { useUpload, type UploadOutcome } from './useUpload'

export default function UploadPanel({
  open,
  bucket,
  onClose,
}: {
  open: boolean
  bucket: string
  onClose: () => void
}) {
  const { message } = App.useApp()
  const qc = useQueryClient()
  // null = 未手选：优先选映射到当前浏览桶的分组，避免「上传到 images 却落到 files」
  const [group, setGroup] = useState<string | null>(null)
  const [last, setLast] = useState<UploadOutcome | null>(null)
  // 上传中禁用再选。复位点：onFinished（成功）、start 同步抛错、面板关闭；
  // 库对硬失败（如 preprocess 报错）不回调也不回调错误，只往 #aetherupload-output 写文案，
  // 那种情况靠关闭面板复位（不解析中文文案）。
  const [busy, setBusy] = useState(false)
  const fileRef = useRef<HTMLInputElement>(null)
  // onFilePicked 会清空 input.value（让同一文件再选也触发 onChange），清空后 files 为空——
  // 原始文件名必须选文件当刻留档，onFinished（异步）里再读就已经是 '' 了
  const originalNameRef = useRef('')

  const { data: groups = [] } = useQuery({
    queryKey: ['groups'],
    queryFn: () => api<GroupInfo[]>('/api/v1/groups'),
    enabled: open,
  })

  const { data: history = [] } = useQuery({
    queryKey: ['uploads'],
    queryFn: () => api<UploadRecord[]>('/api/v1/uploads'),
    enabled: open,
    refetchInterval: 3000,
  })

  // 目标分组/桶由选择推导：上传实际按「分组 → 桶」路由，不是当前浏览桶
  const targetGroup =
    group ?? groups.find((g) => g.bucket === bucket)?.group ?? groups[0]?.group ?? 'file'
  const targetBucket = groups.find((g) => g.group === targetGroup)?.bucket

  const { start, cancel } = useUpload({
    onFinished: async (outcome) => {
      setBusy(false) // 先复位：后面的 register 上报失败也不影响
      // 脚本成功后会给 input 置 disabled（aetherupload-all.js 227/327 行）；不清掉的话
      // 「选择文件」按钮的 click 落在 disabled input 上无任何反应——真人没法在同面板再选（秒传演示就断了）。
      // useUpload.start 里那处清理只在 change 事件能触发时才轮得到，救不了这一手。
      fileRef.current?.removeAttribute('disabled')
      setLast(outcome)
      message.success({
        content: outcome.instant ? '上传成功（秒传）' : '上传成功',
        icon: <Mascot mood={outcome.instant ? 'cute' : 'smile'} size={22} alt="" />,
      })
      if (outcome.savedPath) {
        await api('/api/v1/uploads/register', {
          method: 'POST',
          body: JSON.stringify({ saved_path: outcome.savedPath, original_name: originalNameRef.current }),
        }).catch((e) => {
          console.error(e)
          message.warning('上传记录登记失败（对象本身已入库）')
        })
      }
      // 失效真正落点的桶（分组映射的桶），另外当前桶有变化也顺便刷新
      if (targetBucket) qc.invalidateQueries({ queryKey: ['objects', targetBucket] })
      if (targetBucket !== bucket) qc.invalidateQueries({ queryKey: ['objects', bucket] })
      qc.invalidateQueries({ queryKey: ['uploads'] })
    },
    onFailed: () => {
      // 脚本对硬失败（超大/403/网络）不回调 success：复位按钮并归还 XHR 包装
      setBusy(false)
      fileRef.current?.removeAttribute('disabled')
      setLast(null)
      message.error('上传失败，请查看下方提示')
    },
  })

  // 让「同一文件再选一次」也能触发 onChange（秒传验证要用）
  const onFilePicked = (e: React.ChangeEvent<HTMLInputElement>) => {
    const input = e.target
    if (!input.files?.[0]) return
    originalNameRef.current = input.files[0].name
    setLast(null)
    setBusy(true)
    try {
      start(input, targetGroup)
    } catch (err) {
      setBusy(false) // 同步抛错（如脚本未加载）不能让按钮永久禁用
      throw err
    }
    input.value = ''
  }

  const close = () => {
    cancel() // 丢弃在途上传回调并中止请求
    setBusy(false)
    onClose()
  }

  return (
    <Modal
      title={`上传到 ${targetBucket ?? bucket}`}
      open={open}
      onCancel={close}
      footer={null}
      width={640}
      destroyOnHidden
    >
      <Space direction="vertical" style={{ width: '100%' }} size="middle">
        <Space>
          <Select
            value={targetGroup}
            onChange={setGroup}
            aria-label="上传分组"
            style={{ width: 280 }}
            options={groups.map((g) => ({
              value: g.group,
              label: `${g.group} → ${g.bucket}${g.max_size ? `（≤ ${humanSize(g.max_size)}）` : ''}`,
            }))}
          />
          <Button
            onClick={() => fileRef.current?.click()}
            disabled={busy || !window.aetherupload}
            title={!window.aetherupload ? 'aetherupload-all.js 未加载' : undefined}
          >
            选择文件并开始上传
          </Button>
        </Space>

        {/*
          aetherupload-all.js 的固定 DOM 契约：wrapper 下这四个 id 必须存在，
          内容（输出文案、进度条宽度、savedPath）全部由脚本直接改。
          React 只渲染一次空节点，此后不再碰它们 —— 不要在这里放受控内容。
        */}
        <div id="aetherupload-wrapper">
          <input
            ref={fileRef}
            id="aetherupload-resource"
            type="file"
            style={{ display: 'none' }}
            onChange={onFilePicked}
          />
          {/* 进度条底色/前景色对齐主题（main.tsx 的 colorPrimary #3b82f6；脚本只写 width，颜色归我们） */}
          <div style={{ height: 8, background: '#eef2f7', borderRadius: 4, overflow: 'hidden' }}>
            <div
              id="aetherupload-progressbar"
              style={{ height: '100%', width: '0%', background: '#3b82f6', transition: 'width .2s' }}
            />
          </div>
          <div id="aetherupload-output" role="status" aria-live="polite" style={{ minHeight: 22, color: '#666', marginTop: 8 }} />
          <input id="aetherupload-savedpath" type="hidden" />
        </div>

        {last && (
          <Space align="center">
            <Mascot
              mood={last.instant ? 'cute' : 'smile'}
              size={56}
              alt={last.instant ? '秒传命中' : '分块上传完成'}
            />
            <Tag color={last.instant ? 'gold' : 'green'}>
              {last.instant ? '秒传命中（0 分块传输）' : '分块上传完成'}
            </Tag>
          </Space>
        )}
        <Typography.Text type="secondary">
          断网/弱网时脚本会自动重试当前分块（服务端对重发分块幂等），进度条会继续推进——这就是断线续传。
          续传限于同一页面会话：刷新页面后需重新上传。
        </Typography.Text>

        <Table
          size="small"
          rowKey="saved_path"
          dataSource={history}
          pagination={{ pageSize: 5 }}
          columns={[
            { title: '文件', dataIndex: 'original_name', render: (v: string | null, r) => v ?? r.key.split('/').pop() },
            { title: '桶/键', render: (_, r) => `${r.bucket}/${r.key}` },
            { title: '大小', dataIndex: 'size', render: humanSize },
            { title: '时间', dataIndex: 'created_at', render: (t: number) => new Date(t * 1000).toLocaleString() },
          ]}
        />
      </Space>
    </Modal>
  )
}
