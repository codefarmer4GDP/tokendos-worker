#!/bin/sh
set -eu

# TokenDos Edge Worker (tokendos-worker) Linux / macOS 一键安装脚本
# 兼容严格 POSIX sh（支持 curl ... | sh 与 curl ... | sh -s -- ...）

DEFAULT_GITHUB_REPO="codefarmer4GDP/tokendos-worker"

GITHUB_REPO="${TOKENDOS_WORKER_REPO:-$DEFAULT_GITHUB_REPO}"
BASE_URL="${TOKENDOS_WORKER_BASE_URL:-}"
VERSION="${TOKENDOS_WORKER_VERSION:-}"
INSTALL_DIR="${TOKENDOS_WORKER_INSTALL_DIR:-}"
PROXY_URL="${TOKENDOS_WORKER_PROXY:-}"
NO_VERIFY="${TOKENDOS_WORKER_NO_VERIFY:-0}"

print_help() {
  cat <<'EOF'
TokenDos Worker (tokendos-worker) 一键安装脚本

用法:
  curl -fsSL https://raw.githubusercontent.com/codefarmer4GDP/tokendos-worker/main/scripts/install.sh | sh
  curl -fsSL https://raw.githubusercontent.com/codefarmer4GDP/tokendos-worker/main/scripts/install.sh | sh -s -- [选项]

选项:
  --version <ver>     指定安装版本 (例如 3.0.11 或 v3.0.11，默认自动获取 GitHub 最新 Release)
  --dir <path>        指定二进制安装目录 (root 默认 /usr/local/bin，普通用户默认 ~/.local/bin)
  --base-url <url>    覆盖静态分发源根地址 (设置后将从 <base-url>/latest 与 <base-url>/releases/v<ver> 下载)
  --proxy <url>       下载使用的代理地址 (例如 http://127.0.0.1:7890)
  --no-verify         跳过 SHA256 校验
  -h, --help          显示帮助信息

环境变量:
  TOKENDOS_WORKER_REPO
  TOKENDOS_WORKER_VERSION
  TOKENDOS_WORKER_INSTALL_DIR
  TOKENDOS_WORKER_BASE_URL
  TOKENDOS_WORKER_PROXY
EOF
}

log_info() {
  printf '%s\n' "[tokendos-worker] $*"
}

log_err() {
  printf '%s\n' "[tokendos-worker] 错误: $*" >&2
}

while [ "$#" -gt 0 ]; do
  case "$1" in
    --version)
      [ "$#" -ge 2 ] || { log_err "--version 缺少参数值"; exit 1; }
      VERSION="$2"
      shift 2
      ;;
    --version=*)
      VERSION="${1#*=}"
      shift
      ;;
    --dir)
      [ "$#" -ge 2 ] || { log_err "--dir 缺少参数值"; exit 1; }
      INSTALL_DIR="$2"
      shift 2
      ;;
    --dir=*)
      INSTALL_DIR="${1#*=}"
      shift
      ;;
    --base-url)
      [ "$#" -ge 2 ] || { log_err "--base-url 缺少参数值"; exit 1; }
      BASE_URL="$2"
      shift 2
      ;;
    --base-url=*)
      BASE_URL="${1#*=}"
      shift
      ;;
    --proxy)
      [ "$#" -ge 2 ] || { log_err "--proxy 缺少参数值"; exit 1; }
      PROXY_URL="$2"
      shift 2
      ;;
    --proxy=*)
      PROXY_URL="${1#*=}"
      shift
      ;;
    --no-verify)
      NO_VERIFY=1
      shift
      ;;
    -h|--help)
      print_help
      exit 0
      ;;
    *)
      log_err "未知参数: $1 (使用 --help 查看帮助)"
      exit 1
      ;;
  esac
done

# 去掉 BASE_URL 尾部斜杠
while :; do
  case "$BASE_URL" in
    */) BASE_URL="${BASE_URL%/}" ;;
    *) break ;;
  esac
done

if [ -z "$BASE_URL" ]; then
  log_err "base-url 不能为空"
  exit 1
fi

if [ -n "$PROXY_URL" ]; then
  export HTTP_PROXY="$PROXY_URL"
  export HTTPS_PROXY="$PROXY_URL"
  export ALL_PROXY="$PROXY_URL"
  export http_proxy="$PROXY_URL"
  export https_proxy="$PROXY_URL"
  export all_proxy="$PROXY_URL"
fi

# 识别操作系统
RAW_OS="$(uname -s 2>/dev/null || echo unknown)"
case "$RAW_OS" in
  Linux|linux)
    OS="linux"
    ;;
  Darwin|darwin)
    OS="darwin"
    ;;
  *)
    log_err "不支持的操作系统: $RAW_OS (Windows 请使用 install.ps1)"
    exit 1
    ;;
esac

# 识别 CPU 架构（macOS 若终端运行在 Rosetta x86_64 下，通过 sysctl 检测原生 Apple Silicon arm64）
RAW_ARCH="$(uname -m 2>/dev/null || echo unknown)"
case "$RAW_ARCH" in
  x86_64|amd64|x64)
    ARCH="amd64"
    if [ "$OS" = "darwin" ] && [ "$(sysctl -n hw.optional.arm64 2>/dev/null || echo 0)" = "1" ]; then
      ARCH="arm64"
    fi
    ;;
  aarch64|arm64)
    ARCH="arm64"
    ;;
  *)
    log_err "不支持的 CPU 架构: $RAW_ARCH (仅支持 amd64 / arm64)"
    exit 1
    ;;
esac

# 选择下载工具
DOWNLOADER=""
if command -v curl >/dev/null 2>&1; then
  DOWNLOADER="curl"
elif command -v wget >/dev/null 2>&1; then
  DOWNLOADER="wget"
else
  log_err "未找到 curl 或 wget，请先安装其中之一后重试"
  exit 1
fi

download_stdout() {
  if [ "$DOWNLOADER" = "curl" ]; then
    curl -fsSL "$1"
  else
    wget -qO- "$1"
  fi
}

download_file() {
  if [ "$DOWNLOADER" = "curl" ]; then
    curl -fsSL "$1" -o "$2"
  else
    wget -q -O "$2" "$1"
  fi
}

# 默认安装目录
if [ -z "$INSTALL_DIR" ]; then
  if [ "$(id -u)" -eq 0 ]; then
    INSTALL_DIR="/usr/local/bin"
  else
    if [ -z "${HOME:-}" ]; then
      log_err "无法确定 HOME 目录，请通过 --dir 显式指定安装路径"
      exit 1
    fi
    INSTALL_DIR="${HOME}/.local/bin"
  fi
fi

# 创建临时目录并自动清理
TMP_DIR="$(mktemp -d 2>/dev/null || mktemp -d -t tokendos-worker)"
cleanup() {
  if [ -n "${TMP_DIR:-}" ] && [ -d "$TMP_DIR" ]; then
    rm -rf "$TMP_DIR"
  fi
}
trap cleanup EXIT INT TERM

# 解析版本号
if [ -z "$VERSION" ]; then
  if [ -n "$BASE_URL" ]; then
    LATEST_URL="${BASE_URL%/}/latest"
    log_info "正在从 ${LATEST_URL} 获取最新版本号..."
    VERSION="$(download_stdout "$LATEST_URL" | tr -d '\r\n' | sed 's/^[[:space:]]*//;s/[[:space:]]*$//')" || {
      log_err "获取最新版本号失败，请检查网络或通过 --version 手动指定版本"
      exit 1
    }
  else
    GH_API_URL="https://api.github.com/repos/${GITHUB_REPO}/releases/latest"
    log_info "正在从 GitHub Releases (${GITHUB_REPO}) 获取最新版本..."
    VERSION="$(download_stdout "$GH_API_URL" | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)" || {
      log_err "获取 GitHub 最新 Release 失败，请检查网络或通过 --version / --proxy 手动指定"
      exit 1
    }
  fi
fi

# 统一去除前导 v
VERSION="${VERSION#v}"
VERSION="${VERSION#V}"
if [ -z "$VERSION" ]; then
  log_err "解析到的版本号为空"
  exit 1
fi

ARCHIVE_NAME="tokendos-worker_${VERSION}_${OS}_${ARCH}.tar.gz"
if [ -n "$BASE_URL" ]; then
  RELEASE_BASE="${BASE_URL%/}/releases/v${VERSION}"
else
  RELEASE_BASE="https://github.com/${GITHUB_REPO}/releases/download/v${VERSION}"
fi
ARCHIVE_URL="${RELEASE_BASE}/${ARCHIVE_NAME}"
CHECKSUMS_URL="${RELEASE_BASE}/checksums.txt"

ARCHIVE_PATH="${TMP_DIR}/${ARCHIVE_NAME}"
CHECKSUMS_PATH="${TMP_DIR}/checksums.txt"

log_info "目标平台: ${OS}/${ARCH} | 版本: v${VERSION}"
log_info "正在下载 ${ARCHIVE_URL}..."
if ! download_file "$ARCHIVE_URL" "$ARCHIVE_PATH"; then
  log_err "下载安装包失败: ${ARCHIVE_URL}"
  exit 1
fi

# SHA256 校验
compute_sha256() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print tolower($1)}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print tolower($1)}'
  elif command -v openssl >/dev/null 2>&1; then
    openssl dgst -sha256 "$1" | awk '{print tolower($NF)}'
  else
    return 1
  fi
}

if [ "$NO_VERIFY" != "1" ]; then
  log_info "正在校验 SHA256..."
  if ! download_file "$CHECKSUMS_URL" "$CHECKSUMS_PATH"; then
    log_err "下载 checksums.txt 失败: ${CHECKSUMS_URL} (如内部源无校验文件可加 --no-verify)"
    exit 1
  fi

  EXPECTED_HASH="$(awk -v target="$ARCHIVE_NAME" '$2 == target || $2 == ("*" target) {print tolower($1); exit}' "$CHECKSUMS_PATH")"
  if [ -z "$EXPECTED_HASH" ]; then
    log_err "checksums.txt 中未找到 ${ARCHIVE_NAME} 的校验记录"
    exit 1
  fi

  ACTUAL_HASH="$(compute_sha256 "$ARCHIVE_PATH")" || {
    log_err "未找到 sha256sum / shasum / openssl，无法校验文件完整性 (可加 --no-verify 跳过)"
    exit 1
  }

  if [ "$ACTUAL_HASH" != "$EXPECTED_HASH" ]; then
    log_err "SHA256 校验失败! 期望=${EXPECTED_HASH} 实际=${ACTUAL_HASH}"
    exit 1
  fi
  log_info "SHA256 校验通过 (${ACTUAL_HASH})"
else
  log_info "已按要求跳过 SHA256 校验 (--no-verify)"
fi

# 解压安装包
EXTRACT_DIR="${TMP_DIR}/extract"
mkdir -p "$EXTRACT_DIR"
if ! tar -xzf "$ARCHIVE_PATH" -C "$EXTRACT_DIR"; then
  log_err "解压 ${ARCHIVE_NAME} 失败"
  exit 1
fi

BIN_SRC="$(find "$EXTRACT_DIR" -type f -name 'tokendos-worker' | head -n 1)"
if [ -z "$BIN_SRC" ] || [ ! -f "$BIN_SRC" ]; then
  log_err "压缩包内未找到 tokendos-worker 可执行文件"
  exit 1
fi

# 创建安装目录并原子替换二进制（避免 Text file busy）
if ! mkdir -p "$INSTALL_DIR" 2>/dev/null; then
  if command -v sudo >/dev/null 2>&1; then
    sudo mkdir -p "$INSTALL_DIR"
  else
    log_err "无法创建安装目录: ${INSTALL_DIR}"
    exit 1
  fi
fi

TARGET_BIN="${INSTALL_DIR}/tokendos-worker"
if [ -w "$INSTALL_DIR" ]; then
  STAGED_BIN="${INSTALL_DIR}/.tokendos-worker.tmp.$$"
  cp "$BIN_SRC" "$STAGED_BIN"
  chmod 0755 "$STAGED_BIN"
  mv -f "$STAGED_BIN" "$TARGET_BIN"
elif command -v sudo >/dev/null 2>&1; then
  log_info "安装目录 ${INSTALL_DIR} 需要管理员权限，尝试使用 sudo 安装..."
  STAGED_BIN="${INSTALL_DIR}/.tokendos-worker.tmp.$$"
  sudo cp "$BIN_SRC" "$STAGED_BIN"
  sudo chmod 0755 "$STAGED_BIN"
  sudo mv -f "$STAGED_BIN" "$TARGET_BIN"
else
  log_err "对目录 ${INSTALL_DIR} 无写权限且无 sudo，请改用 --dir ~/.local/bin"
  exit 1
fi

# 保存样例配置（不覆盖已有 accounts.yaml）
if [ -n "${HOME:-}" ]; then
  CFG_DIR="${HOME}/.tokendos"
  EXAMPLE_SRC="$(find "$EXTRACT_DIR" -type f -name 'accounts.example.yaml' | head -n 1)"
  if [ -n "$EXAMPLE_SRC" ] && [ -f "$EXAMPLE_SRC" ]; then
    if mkdir -p "$CFG_DIR" 2>/dev/null; then
      cp "$EXAMPLE_SRC" "${CFG_DIR}/accounts.example.yaml"
    fi
  fi
fi

log_info "安装完成: ${TARGET_BIN}"
"${TARGET_BIN}" version

# 检查 PATH
case ":${PATH:-}:" in
  *":${INSTALL_DIR}:"*)
    CMD_PREFIX="tokendos-worker"
    ;;
  *)
    CMD_PREFIX="${TARGET_BIN}"
    printf '\n'
    log_info "提示: ${INSTALL_DIR} 尚未加入当前 PATH，可执行以下命令使其生效:"
    printf '  export PATH="%s:$PATH"\n' "$INSTALL_DIR"
    printf '  # 持久化到 shell 配置: echo '\''export PATH="%s:$PATH"'\'' >> ~/.zshrc  # 或 ~/.bashrc\n' "$INSTALL_DIR"
    ;;
esac

cat <<EOF

下一步快速上手:
  1. 检测本机终端运行时:
     ${CMD_PREFIX} runtimes
  2. 一键安装所需官方 CLI (国内推荐 npmmirror):
     ${CMD_PREFIX} install codex --mirror npmmirror
     ${CMD_PREFIX} install claude --mirror npmmirror
  3. 隔离槽位登录 (凭据仅留在本地隔离目录):
     ${CMD_PREFIX} login codex --slot codex-acc-01 --method device_auth
  4. 参考 ~/.tokendos/accounts.example.yaml 编写 accounts.yaml 后启动:
     ${CMD_PREFIX} run --config ~/.tokendos/accounts.yaml
  5. 通过管理面板 http://127.0.0.1:9528 生成 API Key 并启用 HTTP 推理端点 (默认 :9530)
EOF
