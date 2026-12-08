# TokenDos Worker (`tokendos-worker`)

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](./LICENSE)
[![GitHub](https://img.shields.io/badge/GitHub-codefarmer4GDP%2Ftokendos--worker-24292f)](https://github.com/codefarmer4GDP/tokendos-worker)
[![TokenDos](https://img.shields.io/badge/Powered%20by-TokenDos%20API-6366f1)](https://www.tokendos.com)

`tokendos-worker` 是一个独立运行、与任何平台解耦的单二进制 Go 守护进程：将本机安装的官方 CLI 订阅账号（Codex / Claude Code / Antigravity）或本地模型封装为**标准 OpenAI / Anthropic 兼容 HTTP 推理端点**，通过本地签发的 API Key（`tdw_sk_*`）进行细粒度权限与防封调度后，即可直接接入 Claude Code、Codex CLI、Cherry Studio、任意第三方 SDK，或接入 **[TokenDos 企业级 AI 网关平台](https://www.tokendos.com)** 对外提供服务。

> **寻找开箱即用的企业级 AI API 中转或闲置算力变现？**
> 欢迎体验 **[TokenDos 官方平台 (tokendos.com)](https://www.tokendos.com)** —— 一站式提供 Claude / Codex / Gemini 多协议聚合网关、高可用账号池调度与 C2C 算力共享分发。

---

## 核心特性

1. **完全解耦的独立 HTTP 中转端点**：
   - 对外暴露标准 `/v1/messages`（Anthropic）、`/v1/chat/completions`（OpenAI Chat）、`/v1/responses`（OpenAI Responses）、`/v1/models` 与 `/healthz`，无需绑定任何外部平台即可独立运行；
   - 管理面板（默认 `127.0.0.1:9528`，支持 `--admin-token` / `TOKENDOS_ADMIN_TOKEN` 访问口令）与推理端点（默认 `0.0.0.0:9530`）双端口隔离；内置 API Key 权限体系（单 Key 限流 RPM / 并发 / IP 白名单 / 模型与槽位白名单 / 过期时间），且未启用至少 1 把 API Key 时拒绝开放推理端口监听。
2. **零 FUSE、零工作区文件同步、消费端 100% 原生工具体验**：
   - 工具执行归消费端（OpenCode、Pi、Claude Code、Codex CLI、Antigravity、Cursor、Cline、标准 SDK），模型推理归供应端官方进程；
   - 本地 `SlotPool` 自动执行会话亲和（30 分钟 TTL）、并发排队等待与 `429` 速率退避；常驻进程热复用开销 `0~1ms`，Prompt Cache 命中率 90%+。
3. **不碰中心 OAuth 反代，防封优先（Anti-Ban First）**：
   - 凭据始终保留在本机或容器的 `/data/accounts/<slot>` 官方 CLI 目录内，仅通过未修改官方 CLI 登录与刷新；
   - 每个槽位强制绑定独立 `HOME`（Claude 额外隔离 `CLAUDE_CONFIG_DIR`）、空只读沙箱 `cwd`、独立静态住宅代理（`HTTPS_PROXY` / `ALL_PROXY`）、单并发锁（`max_concurrency = 1`）、`75%` 5h 滑动窗口额度软上限休眠与活跃作息时间窗；
   - 自动探测出口 IP 哈希（`egress_ip_hash`）与 ASN 类型，实时检测同 IP 多账号冲突并告警。
4. **四引擎统一内核**：
   - `CODEX_APP_SERVER`：常驻 `codex app-server --stdio`，通过 `dynamicTools` 与 `item/tool/call` 拦截挂起客户端工具，强制拒绝内置工具审批，出站自动脱敏沙箱路径；
   - `CLAUDE_CLI`：常驻 `claude -p --input-format stream-json --output-format stream-json` + 内嵌本地 Streamable HTTP 虚拟 MCP Server（`MCP_TOOL_TIMEOUT=300000`），支持 `notifications/tools/list_changed` 零重启热刷新工具集、`_meta["claudecode/toolUseId"]` 精确关联以及跨多跳工具调用的终态 Usage 核销；
   - `ANTIGRAVITY_CLI`：纯文本会话常驻 `agy --input-format stream-json --output-format stream-json`，多模态图片会话自动切换为常驻 `agy acp`（支持 Base64 / Data URI / 公网 URL 图片、物理拒绝内置工具、思考流增量与精确用量核销），并配合内嵌本地 Streamable HTTP 虚拟 MCP Server；
   - `HTTP_PASSTHROUGH`：面向本地 Ollama / vLLM / 私有 API Key 的 `L0` 高并发直通引擎。

---

## 一、一键安装（推荐，无需 Go 环境）

安装包从 [GitHub Releases](https://github.com/codefarmer4GDP/tokendos-worker/releases) 拉取并自动校验 SHA-256。

### Linux / macOS

```bash
curl -fsSL https://raw.githubusercontent.com/codefarmer4GDP/tokendos-worker/main/scripts/install.sh | sh
```

常用参数与环境变量（支持代理、指定版本、安装目录或自定义镜像源）：

```bash
# 指定版本 / 代理 / 自定义安装目录
curl -fsSL https://raw.githubusercontent.com/codefarmer4GDP/tokendos-worker/main/scripts/install.sh | sh -s -- \
  --version 3.0.11 \
  --dir ~/.local/bin \
  --proxy http://127.0.0.1:7890

# 使用私有静态分发源
TOKENDOS_WORKER_BASE_URL="https://cdn.example.com/tokendos/worker" \
  curl -fsSL https://cdn.example.com/tokendos/worker/install.sh | sh
```

### Windows (PowerShell)

```powershell
irm https://raw.githubusercontent.com/codefarmer4GDP/tokendos-worker/main/scripts/install.ps1 | iex
```

如需指定代理或版本，可先设置环境变量再执行：

```powershell
$env:TOKENDOS_WORKER_PROXY = "http://127.0.0.1:7890"
$env:TOKENDOS_WORKER_VERSION = "3.0.11"
irm https://raw.githubusercontent.com/codefarmer4GDP/tokendos-worker/main/scripts/install.ps1 | iex
```

### Linux `systemd` 后台常驻示例

```ini
# /etc/systemd/system/tokendos-worker.service
[Unit]
Description=TokenDos Worker
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=tokendos
WorkingDirectory=/etc/tokendos
# 若需非回环地址监听，务必设置 TOKENDOS_ADMIN_TOKEN
# Environment=TOKENDOS_ADMIN_TOKEN=replace-with-strong-secret
ExecStart=/usr/local/bin/tokendos-worker run --config /etc/tokendos/accounts.yaml --admin 127.0.0.1:9528
Restart=always
RestartSec=5
LimitNOFILE=65535
# 与网关同机混布时建议开启 cgroup v2 硬上限保护与 OOM 隔离：
# 不要把 MemoryHigh 设得明显低于 MemoryMax，避免 mem_cgroup_handle_over_high 回收抖动
MemoryAccounting=true
MemoryMax=950M
MemorySwapMax=256M
OOMPolicy=continue
OOMScoreAdjust=300
TasksMax=256

[Install]
WantedBy=multi-user.target
```

---

## 二、快速开始

### 1. 源码编译与验证（开发/自编译场景）

```bash
git clone https://github.com/codefarmer4GDP/tokendos-worker.git
cd tokendos-worker
go mod tidy
go test -race -v ./...
go build -o tokendos-worker ./cmd/tokendos-worker
./tokendos-worker version
```

### 2. 一键检测与安装终端运行时 (`codex` / `claude` / `antigravity`)

```bash
# 检测本机已安装的终端运行时与便携 Node 状态
./tokendos-worker runtimes

# 安装 Codex CLI 与 Claude Code CLI（无系统 npm 时自动下载便携版 Node 22 LTS；国内可加 --mirror npmmirror）
./tokendos-worker install codex --mirror npmmirror
./tokendos-worker install claude --mirror npmmirror

# 安装 Google Antigravity CLI (agy)
./tokendos-worker install antigravity --proxy http://127.0.0.1:7890
```

### 3. 本地登录与隔离槽位凭据写入

所有订阅登录均通过未修改的官方 CLI 在隔离 `HOME` 目录内完成：

```bash
# Codex：设备码登录（无头服务器推荐）或导入官方 auth.json / API Key
./tokendos-worker login codex --slot codex-acc-01 --method device_auth --proxy http://user:pass@198.51.100.11:8080
./tokendos-worker login codex --slot codex-acc-01 --method session --file ./auth.json
./tokendos-worker login codex --slot codex-acc-01 --method api_key --api-key "sk-..."

# Claude Code：官方 CLI 登录或 Anthropic API Key
./tokendos-worker login claude --slot claude-acc-01 --method cli_login --proxy http://user:pass@198.51.100.12:8080
./tokendos-worker login claude --slot claude-acc-01 --method api_key --api-key "sk-ant-..."

# Antigravity：agy 远程登录 / 离线 Refresh Token / Gemini API Key / Google Cloud ADC
./tokendos-worker login antigravity --slot agy-acc-01 --method cli_login
./tokendos-worker login antigravity --slot agy-acc-01 --method refresh_token --rt "1//0g..."
./tokendos-worker login antigravity --slot agy-acc-01 --method api_key --api-key "AIzaSy..."
./tokendos-worker login antigravity --slot agy-acc-01 --method adc --project "my-gcp-project"
```

### 4. 一键健康与防封诊断

```bash
cp accounts.example.yaml accounts.yaml
./tokendos-worker doctor --config accounts.yaml
```

### 5. 启动与无损热重载

```bash
# 启动守护进程（默认开启 http://127.0.0.1:9528 中文管理面板与 /metrics）
./tokendos-worker run --config accounts.yaml

# 如需暴露管理面板到局域网/公网，请启用访问口令：
TOKENDOS_ADMIN_TOKEN="your-strong-secret" ./tokendos-worker run --config accounts.yaml --admin 0.0.0.0:9528

# 修改 accounts.yaml 后热重载（仅变更差异槽位，不中断在途推理）
./tokendos-worker reload --admin http://127.0.0.1:9528
```

### 6. Docker Compose 部署

```bash
cp accounts.example.yaml accounts.yaml
cp docker-compose.example.yml docker-compose.yml
docker compose up -d --build
```

> **安全提示**：`accounts.yaml` 中包含本地推理 API Key、代理账密与上游密钥，已被列入 `.gitignore`，切勿提交到公开仓库。

---

## 三、多平台打包与发布

项目内置 [`.goreleaser.yaml`](./.goreleaser.yaml)、[GitHub Actions Release 工作流](./.github/workflows/release.yml) 与离线打包脚本 [`scripts/release.sh`](./scripts/release.sh)：

```bash
# 本地产出 linux/darwin/windows × amd64/arm64 共 6 个平台包（无 goreleaser 时自动走纯 Go 交叉编译）
./scripts/release.sh --version 3.0.11

# 仅打包指定平台（适合快速验证）
./scripts/release.sh --version 3.0.11 --platforms darwin/arm64,linux/amd64
```

---

## 关联服务：TokenDos 官方平台

如果你不想自行维护多节点与上游账号池，或希望将闲置订阅算力快速接入统一计费与调度网络，欢迎使用 **[TokenDos (https://www.tokendos.com)](https://www.tokendos.com)**：

- **统一多协议网关**：一套 Key 无缝使用 Claude / OpenAI / Codex / Gemini / Grok 等主流模型；
- **稳定高并发调度**：多节点边缘分发、自动故障转移与 90%+ Prompt Cache 命中优化；
- **Worker 一键接入**：在管理台「中转站 / Key」页签即可直接复制 `protocol_urls` 配置接入 TokenDos 平台。

---

## 开源协议

本项目基于 [MIT License](./LICENSE) 开源。
