# ==============================================================================
# TokenDos Edge Worker 官方多账号隔离镜像
# - 单二进制 Go 内核 tokendos-worker
# - 预装锁定版本官方 @openai/codex、@anthropic-ai/claude-code 与 Antigravity CLI (agy)
# - 零 FUSE 依赖、1 账号 = 1 独立 HOME + 1 独立静态住宅代理
# ==============================================================================

FROM golang:1.26-bookworm AS builder

WORKDIR /src
ARG GOPROXY=https://proxy.golang.org,direct
ENV GOPROXY=${GOPROXY}

COPY go.mod go.sum* ./
RUN go mod download

ARG WORKER_VERSION=3.0.11
ARG WORKER_COMMIT=docker
ARG WORKER_BUILD_DATE=unknown

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
    -ldflags="-s -w -X github.com/codefarmer4GDP/tokendos-worker/internal/dispatch.WorkerVersion=${WORKER_VERSION} -X github.com/codefarmer4GDP/tokendos-worker/internal/dispatch.WorkerCommit=${WORKER_COMMIT} -X github.com/codefarmer4GDP/tokendos-worker/internal/dispatch.WorkerBuildDate=${WORKER_BUILD_DATE}" \
    -o /out/tokendos-worker ./cmd/tokendos-worker

# ------------------------------------------------------------------------------
# Runtime Stage
# ------------------------------------------------------------------------------
FROM node:22-bookworm-slim

ARG CODEX_CLI_VERSION=0.161.0
ARG CLAUDE_CLI_VERSION=2.1.299
ARG INSTALL_AGY=true

RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates \
    curl \
    git \
    ripgrep \
    tini \
  && rm -rf /var/lib/apt/lists/*

# 预装经过协议回归验证的官方 CLI（锁定版本防止自动升级破坏协议）
RUN npm install -g \
    "@openai/codex@${CODEX_CLI_VERSION}" \
    "@anthropic-ai/claude-code@${CLAUDE_CLI_VERSION}" \
  && npm cache clean --force

# 可选预装 Google Antigravity CLI (agy)
RUN if [ "${INSTALL_AGY}" = "true" ]; then \
      HOME=/home/node curl -fsSL https://antigravity.google/cli/install.sh | HOME=/home/node bash -s -- --dir /home/node/.local/bin || true; \
      if [ -f /home/node/.local/bin/agy ]; then ln -sf /home/node/.local/bin/agy /usr/local/bin/agy; fi; \
    fi

ENV PATH="/home/node/.local/bin:/home/node/.tokendos/runtimes/node/current/bin:${PATH}"

COPY --from=builder /out/tokendos-worker /usr/local/bin/tokendos-worker
COPY accounts.example.yaml /etc/tokendos/accounts.example.yaml

RUN mkdir -p /data/accounts /tmp/tokendos-sandbox /tmp/tokendos-claude-sandbox /tmp/tokendos-agy-sandbox /home/node/.local/bin \
  && chown -R node:node /data /tmp/tokendos-sandbox /tmp/tokendos-claude-sandbox /tmp/tokendos-agy-sandbox /etc/tokendos /home/node

USER node
WORKDIR /data

EXPOSE 9528 9530

ENTRYPOINT ["/usr/bin/tini", "--", "/usr/local/bin/tokendos-worker"]
CMD ["run", "--config", "/etc/tokendos/accounts.yaml", "--admin", "0.0.0.0:9528"]
