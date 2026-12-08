#!/usr/bin/env bash
set -euo pipefail

# TokenDos Worker 多平台打包与分发整理脚本
# 输出标准结构: dist/publish/{latest,latest.json,install.sh,install.ps1,releases/v<ver>/*}

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
WORKER_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

DEFAULT_PLATFORMS="linux/amd64,linux/arm64,darwin/amd64,darwin/arm64,windows/amd64,windows/arm64"
DEFAULT_BASE_URL="https://github.com/codefarmer4GDP/tokendos-worker/releases"

VERSION=""
PLATFORMS=""
BASE_URL="${DEFAULT_BASE_URL}"
MODE="auto" # auto | goreleaser | fallback

print_help() {
  cat <<'EOF'
TokenDos Edge Worker 打包与分发整理脚本

用法:
  ./scripts/release.sh [选项]

选项:
  --version <ver>     发布版本号 (例如 3.0.11 或 v3.0.11，默认读取 git tag 或源码 WorkerVersion)
  --platforms <list>  逗号分隔的目标平台列表 (默认全部 6 平台: linux/darwin/windows × amd64/arm64)
                      传入子集时自动走纯 Go 交叉编译模式加速测试
  --base-url <url>    写入 latest.json 的分发源根 URL (默认 https://github.com/codefarmer4GDP/tokendos-worker/releases)
  --use-goreleaser    强制使用 GoReleaser 打包
  --fallback          强制使用纯 Go 交叉编译打包 (不依赖 GoReleaser)
  -h, --help          显示帮助
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --version)
      VERSION="${2:?--version 缺少参数值}"
      shift 2
      ;;
    --version=*)
      VERSION="${1#*=}"
      shift
      ;;
    --platforms)
      PLATFORMS="${2:?--platforms 缺少参数值}"
      shift 2
      ;;
    --platforms=*)
      PLATFORMS="${1#*=}"
      shift
      ;;
    --base-url)
      BASE_URL="${2:?--base-url 缺少参数值}"
      shift 2
      ;;
    --base-url=*)
      BASE_URL="${1#*=}"
      shift
      ;;
    --use-goreleaser)
      MODE="goreleaser"
      shift
      ;;
    --fallback)
      MODE="fallback"
      shift
      ;;
    -h|--help)
      print_help
      exit 0
      ;;
    *)
      echo "❌ 未知参数: $1" >&2
      exit 1
      ;;
  esac
done

BASE_URL="${BASE_URL%/}"

cd "${WORKER_DIR}"

if [[ -z "${VERSION}" ]]; then
  if git describe --tags --exact-match >/dev/null 2>&1; then
    VERSION="$(git describe --tags --exact-match)"
  elif git describe --tags --abbrev=0 >/dev/null 2>&1; then
    VERSION="$(git describe --tags --abbrev=0)"
  else
    VERSION="$(sed -n 's/.*WorkerVersion[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' "${WORKER_DIR}/internal/dispatch/pool.go" | head -n 1)"
    VERSION="${VERSION:-3.0.11}"
  fi
fi

VERSION="${VERSION#v}"
VERSION="${VERSION#V}"

SHORT_COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo dev)"
BUILD_DATE="$(date -u +"%Y-%m-%dT%H:%M:%SZ")"

DIST_DIR="${WORKER_DIR}/dist"
PUBLISH_DIR="${DIST_DIR}/publish"
RELEASE_DIR="${PUBLISH_DIR}/releases/v${VERSION}"

rm -rf "${DIST_DIR}"
mkdir -p "${RELEASE_DIR}"

compute_sha256() {
  local f="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$f" | awk '{print tolower($1)}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$f" | awk '{print tolower($1)}'
  elif command -v openssl >/dev/null 2>&1; then
    openssl dgst -sha256 "$f" | awk '{print tolower($NF)}'
  else
    echo "❌ 未找到 sha256sum / shasum / openssl" >&2
    exit 1
  fi
}

pack_zip() {
  local src_dir="$1"
  local out_zip="$2"
  shift 2
  local files=("$@")
  if command -v zip >/dev/null 2>&1; then
    (cd "${src_dir}" && zip -j -q "${out_zip}" "${files[@]}")
  elif command -v python3 >/dev/null 2>&1; then
    python3 - "${src_dir}" "${out_zip}" "${files[@]}" <<'PY'
import os, sys, zipfile
src_dir, out_zip = sys.argv[1], sys.argv[2]
files = sys.argv[3:]
with zipfile.ZipFile(out_zip, 'w', compression=zipfile.ZIP_DEFLATED) as zf:
    for rel in files:
        full = os.path.join(src_dir, rel)
        zf.write(full, arcname=os.path.basename(full))
PY
  else
    echo "❌ 打包 Windows .zip 需要 zip 或 python3" >&2
    exit 1
  fi
}

USE_GORELEASER=0
if [[ "${MODE}" == "goreleaser" ]]; then
  USE_GORELEASER=1
elif [[ "${MODE}" == "auto" && -z "${PLATFORMS}" ]] && command -v goreleaser >/dev/null 2>&1; then
  # 仅当当前 HEAD tag 与目标版本号匹配时才用 goreleaser，避免 snapshot 自动附加 -next 导致版本错位
  CURRENT_EXACT_TAG="$(git describe --tags --exact-match 2>/dev/null || true)"
  if [[ "${CURRENT_EXACT_TAG#v}" == "${VERSION}" ]]; then
    USE_GORELEASER=1
  fi
fi

if [[ "${USE_GORELEASER}" -eq 1 ]]; then
  if ! command -v goreleaser >/dev/null 2>&1; then
    echo "❌ 指定了 --use-goreleaser 但未检测到 goreleaser 命令" >&2
    exit 1
  fi
  echo "📦 使用 GoReleaser v2 打包 v${VERSION}..."
  CURRENT_EXACT_TAG="$(git describe --tags --exact-match 2>/dev/null || true)"
  if [[ "${CURRENT_EXACT_TAG#v}" == "${VERSION}" ]]; then
    goreleaser release --clean --skip=publish
  else
    goreleaser release --snapshot --clean --skip=publish
  fi

  shopt -s nullglob
  for f in "${DIST_DIR}"/*.tar.gz "${DIST_DIR}"/*.zip; do
    cp "$f" "${RELEASE_DIR}/"
  done
  shopt -u nullglob
else
  TARGET_PLATFORMS="${PLATFORMS:-${DEFAULT_PLATFORMS}}"
  echo "🔨 使用纯 Go 交叉编译打包 v${VERSION} (${TARGET_PLATFORMS})..."

  LDFLAGS="-s -w -X github.com/codefarmer4GDP/tokendos-worker/internal/dispatch.WorkerVersion=${VERSION} -X github.com/codefarmer4GDP/tokendos-worker/internal/dispatch.WorkerCommit=${SHORT_COMMIT} -X github.com/codefarmer4GDP/tokendos-worker/internal/dispatch.WorkerBuildDate=${BUILD_DATE}"
  STAGE_BASE="${DIST_DIR}/staging"
  mkdir -p "${STAGE_BASE}"

  IFS=',' read -r -a PLATFORM_ARR <<< "${TARGET_PLATFORMS}"
  for plat in "${PLATFORM_ARR[@]}"; do
    plat="${plat// /}"
    [[ -n "${plat}" ]] || continue
    os="${plat%%/*}"
    arch="${plat##*/}"
    if [[ -z "${os}" || -z "${arch}" || "${os}" == "${plat}" ]]; then
      echo "❌ 非法平台格式: ${plat} (应为 os/arch)" >&2
      exit 1
    fi

    bin_name="tokendos-worker"
    ext="tar.gz"
    if [[ "${os}" == "windows" ]]; then
      bin_name="tokendos-worker.exe"
      ext="zip"
    fi

    archive_name="tokendos-worker_${VERSION}_${os}_${arch}.${ext}"
    pkg_dir="${STAGE_BASE}/${os}_${arch}"
    mkdir -p "${pkg_dir}"

    echo "  -> 编译 ${os}/${arch}..."
    CGO_ENABLED=0 GOOS="${os}" GOARCH="${arch}" go build \
      -trimpath \
      -ldflags="${LDFLAGS}" \
      -o "${pkg_dir}/${bin_name}" \
      ./cmd/tokendos-worker

    cp "${WORKER_DIR}/accounts.example.yaml" "${pkg_dir}/"
    cp "${WORKER_DIR}/docker-compose.example.yml" "${pkg_dir}/"
    cp "${WORKER_DIR}/LICENSE" "${pkg_dir}/"
    cp "${WORKER_DIR}/README.md" "${pkg_dir}/"

    if [[ "${ext}" == "zip" ]]; then
      pack_zip "${pkg_dir}" "${RELEASE_DIR}/${archive_name}" \
        "${bin_name}" "accounts.example.yaml" "docker-compose.example.yml" "LICENSE" "README.md"
    else
      tar -czf "${RELEASE_DIR}/${archive_name}" -C "${pkg_dir}" \
        "${bin_name}" "accounts.example.yaml" "docker-compose.example.yml" "LICENSE" "README.md"
    fi
  done
fi

# 统一生成标准格式 checksums.txt: "<sha256>  <filename>"
CHECKSUMS_FILE="${RELEASE_DIR}/checksums.txt"
: > "${CHECKSUMS_FILE}"
shopt -s nullglob
ARCHIVE_FILES=("${RELEASE_DIR}"/*.tar.gz "${RELEASE_DIR}"/*.zip)
shopt -u nullglob

if [[ ${#ARCHIVE_FILES[@]} -eq 0 ]]; then
  echo "❌ 未生成任何发布压缩包" >&2
  exit 1
fi

for f in "${ARCHIVE_FILES[@]}"; do
  base="$(basename "$f")"
  hash="$(compute_sha256 "$f")"
  printf '%s  %s\n' "${hash}" "${base}" >> "${CHECKSUMS_FILE}"
done

# 复制一键安装脚本并生成 latest / latest.json
cp "${SCRIPT_DIR}/install.sh" "${PUBLISH_DIR}/install.sh"
cp "${SCRIPT_DIR}/install.ps1" "${PUBLISH_DIR}/install.ps1"
chmod 0755 "${PUBLISH_DIR}/install.sh"

printf '%s\n' "${VERSION}" > "${PUBLISH_DIR}/latest"

{
  printf '{\n'
  printf '  "version": "%s",\n' "${VERSION}"
  printf '  "tag": "v%s",\n' "${VERSION}"
  printf '  "commit": "%s",\n' "${SHORT_COMMIT}"
  printf '  "built_at": "%s",\n' "${BUILD_DATE}"
  printf '  "base_url": "%s",\n' "${BASE_URL}"
  printf '  "files": [\n'
  total=${#ARCHIVE_FILES[@]}
  idx=0
  for f in "${ARCHIVE_FILES[@]}"; do
    idx=$((idx + 1))
    base="$(basename "$f")"
    hash="$(compute_sha256 "$f")"
    size="$(wc -c < "$f" | tr -d ' ')"
    stem="${base%.tar.gz}"
    stem="${stem%.zip}"
    arch_part="${stem##*_}"
    rest="${stem%_*}"
    os_part="${rest##*_}"
    comma=","
    if [[ ${idx} -eq ${total} ]]; then
      comma=""
    fi
    printf '    {"filename": "%s", "os": "%s", "arch": "%s", "sha256": "%s", "size": %s}%s\n' \
      "${base}" "${os_part}" "${arch_part}" "${hash}" "${size}" "${comma}"
  done
  printf '  ]\n'
  printf '}\n'
} > "${PUBLISH_DIR}/latest.json"

echo ""
echo "✅ 打包整理完成！标准分发目录: ${PUBLISH_DIR}"
echo "------------------------------------------------------------"
ls -lh "${PUBLISH_DIR}" "${RELEASE_DIR}"
echo "------------------------------------------------------------"
echo "上传到静态站 / CDN / OSS 示例:"
echo "  # rsync 到静态站点:"
echo "  rsync -avz --delete ${PUBLISH_DIR}/ user@server:/var/www/tokendos/downloads/worker/"
echo "  # 阿里云 OSS:"
echo "  ossutil cp -r -u ${PUBLISH_DIR}/ oss://your-bucket/downloads/worker/"
echo ""
echo "供应方一键安装命令:"
echo "  Linux/macOS: curl -fsSL ${BASE_URL}/install.sh | sh"
echo "  Windows PS : irm ${BASE_URL}/install.ps1 | iex"
