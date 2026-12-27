import { mkdtempSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import { defineConfig } from '@playwright/test'

// 端口可经环境变量覆盖：本机 9000/5173 被开发服务占用时改 OSS_E2E_API_PORT / OSS_E2E_WEB_PORT
const apiPort = Number(process.env.OSS_E2E_API_PORT ?? 9000)
const webPort = Number(process.env.OSS_E2E_WEB_PORT ?? 5173)

// 独立临时数据目录：不读写开发者的 ./data。后端只接受配置文件，
// 故生成一份临时 oss.toml（分组映射 file→files / image→images 与控制台用例一致）。
const e2eRoot = mkdtempSync(join(tmpdir(), 'oss-web-e2e-'))
const e2eConfig = join(e2eRoot, 'oss.toml')
const q = JSON.stringify
writeFileSync(
  e2eConfig,
  `
listen = "127.0.0.1:${apiPort}"
data_dir = ${q(join(e2eRoot, 'data'))}
staging_dir = ${q(join(e2eRoot, 'staging'))}
jwt_secret = "web-e2e-only-jwt-secret-0123456789abcdef"
max_put_bytes = 268435456

[[groups]]
group = "image"
bucket = "images"
max_size = 10485760
extensions = ["jpg", "jpeg", "png", "gif", "webp", "svg"]

[[groups]]
group = "video"
bucket = "videos"
max_size = 0
extensions = ["mp4", "mov", "mkv", "webm"]

[[groups]]
group = "file"
bucket = "files"
max_size = 0
extensions = []
`,
)

export default defineConfig({
  testDir: './e2e',
  timeout: 60_000,
  // 串行执行：多 worker 共享同一后端时，建桶/翻页会把彼此的分页位置挤走
  workers: 1,
  // locale 必须显式 zh-CN：aetherupload-all.js 按 navigator.language 选文案表
  // （getLocalizedMessages），Playwright 默认 en-US 时 #aetherupload-output 写的是
  // 「upload succeed」，中文断言必然超时。控制台本身也是 zh-CN（index.html + antd locale）。
  use: { baseURL: `http://127.0.0.1:${webPort}`, locale: 'zh-CN' },
  // 两个 webServer：后端（cargo）与前端（vite）。后端跑在临时目录/DB 上（见上），
  // 用例用「时间戳 + UUID 的桶名 / 文件内容」保证同一轮内可重复。
  // 不复用已在运行的服务：否则会连到开发者的 ./data 或错误端口的进程。
  webServer: [
    {
      command: `cargo run -p oss-server -- --config ${q(e2eConfig)} serve`,
      cwd: '..',
      url: `http://127.0.0.1:${apiPort}/health/live`,
      reuseExistingServer: false,
      timeout: 180_000,
      env: { OSS_ADMIN_USER: 'erik', OSS_ADMIN_PASSWORD: 'pw' },
    },
    {
      command: `npm run dev -- --port ${webPort} --strictPort`,
      url: `http://127.0.0.1:${webPort}`,
      reuseExistingServer: false,
      timeout: 60_000,
      env: { OSS_API_PORT: String(apiPort) },
    },
  ],
})
