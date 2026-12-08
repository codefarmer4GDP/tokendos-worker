<#
.SYNOPSIS
TokenDos Worker (tokendos-worker) Windows 一键安装脚本

.EXAMPLE
irm https://raw.githubusercontent.com/codefarmer4GDP/tokendos-worker/main/scripts/install.ps1 | iex

.EXAMPLE
.\install.ps1 -Version 3.0.11 -Proxy http://127.0.0.1:7890
#>

[CmdletBinding()]
param(
    [string]$Version = $env:TOKENDOS_WORKER_VERSION,
    [string]$InstallDir = $env:TOKENDOS_WORKER_INSTALL_DIR,
    [string]$BaseUrl = $env:TOKENDOS_WORKER_BASE_URL,
    [string]$Repo = $env:TOKENDOS_WORKER_REPO,
    [string]$Proxy = $env:TOKENDOS_WORKER_PROXY,
    [switch]$NoVerify
)

$ErrorActionPreference = "Stop"

# 兼容 Windows PowerShell 5.1：强制启用 TLS 1.2
[Net.ServicePointManager]::SecurityProtocol = [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12

if ([string]::IsNullOrWhiteSpace($Repo)) {
    $Repo = "codefarmer4GDP/tokendos-worker"
}
if (-not [string]::IsNullOrWhiteSpace($BaseUrl)) {
    $BaseUrl = $BaseUrl.TrimEnd('/')
}

if ([string]::IsNullOrWhiteSpace($InstallDir)) {
    $localAppData = $env:LOCALAPPDATA
    if ([string]::IsNullOrWhiteSpace($localAppData)) {
        $localAppData = Join-Path $env:USERPROFILE "AppData\Local"
    }
    $InstallDir = Join-Path $localAppData "tokendos\bin"
}

function Write-Info {
    param([string]$Message)
    Write-Host "[tokendos-worker] $Message"
}

function Get-Arch {
    $arch = $null
    try {
        $arch = [System.Runtime.InteropServices.RuntimeInformation]::OSArchitecture.ToString().ToUpperInvariant()
    } catch {
        $arch = $null
    }
    if ([string]::IsNullOrWhiteSpace($arch)) {
        if (-not [string]::IsNullOrWhiteSpace($env:PROCESSOR_ARCHITEW6432)) {
            $arch = $env:PROCESSOR_ARCHITEW6432.ToUpperInvariant()
        } else {
            $arch = "$env:PROCESSOR_ARCHITECTURE".ToUpperInvariant()
        }
    }

    switch ($arch) {
        "AMD64" { return "amd64" }
        "X64"   { return "amd64" }
        "ARM64" { return "arm64" }
        default { throw "不支持的 Windows CPU 架构: $arch (仅支持 amd64 / arm64)" }
    }
}

function Invoke-DownloadString {
    param([string]$Uri)
    $params = @{
        Uri = $Uri
    }
    if ($PSVersionTable.PSVersion.Major -lt 6) {
        $params["UseBasicParsing"] = $true
    }
    if (-not [string]::IsNullOrWhiteSpace($Proxy)) {
        $params["Proxy"] = $Proxy
    }
    $resp = Invoke-WebRequest @params
    return [string]$resp.Content
}

function Invoke-DownloadFile {
    param(
        [string]$Uri,
        [string]$OutFile
    )
    $params = @{
        Uri     = $Uri
        OutFile = $OutFile
    }
    if ($PSVersionTable.PSVersion.Major -lt 6) {
        $params["UseBasicParsing"] = $true
    }
    if (-not [string]::IsNullOrWhiteSpace($Proxy)) {
        $params["Proxy"] = $Proxy
    }
    Invoke-WebRequest @params
}

$arch = Get-Arch

if ([string]::IsNullOrWhiteSpace($Version)) {
    if (-not [string]::IsNullOrWhiteSpace($BaseUrl)) {
        $latestUrl = "$BaseUrl/latest"
        Write-Info "正在从 $latestUrl 获取最新版本号..."
        $Version = (Invoke-DownloadString -Uri $latestUrl).Trim()
    } else {
        $ghApiUrl = "https://api.github.com/repos/$Repo/releases/latest"
        Write-Info "正在从 GitHub Releases ($Repo) 获取最新版本..."
        $releaseJson = Invoke-DownloadString -Uri $ghApiUrl | ConvertFrom-Json
        $Version = [string]$releaseJson.tag_name
    }
}

$Version = $Version.TrimStart('v', 'V')
if ([string]::IsNullOrWhiteSpace($Version)) {
    throw "获取到的版本号为空，请检查网络或使用 -Version 手动指定版本"
}

$archiveName = "tokendos-worker_${Version}_windows_${arch}.zip"
if (-not [string]::IsNullOrWhiteSpace($BaseUrl)) {
    $releaseBase = "$BaseUrl/releases/v$Version"
} else {
    $releaseBase = "https://github.com/$Repo/releases/download/v$Version"
}
$archiveUrl = "$releaseBase/$archiveName"
$checksumsUrl = "$releaseBase/checksums.txt"

$tmpDir = Join-Path ([System.IO.Path]::GetTempPath()) ("tokendos-worker-" + [System.Guid]::NewGuid().ToString("N"))
New-Item -ItemType Directory -Path $tmpDir -Force | Out-Null

try {
    $archivePath = Join-Path $tmpDir $archiveName
    $checksumsPath = Join-Path $tmpDir "checksums.txt"

    Write-Info "目标平台: windows/$arch | 版本: v$Version"
    Write-Info "正在下载 $archiveUrl..."
    Invoke-DownloadFile -Uri $archiveUrl -OutFile $archivePath

    if (-not $NoVerify) {
        Write-Info "正在校验 SHA256..."
        Invoke-DownloadFile -Uri $checksumsUrl -OutFile $checksumsPath

        $expectedHash = $null
        foreach ($line in Get-Content -Path $checksumsPath) {
            if ($line -match '^\s*([a-fA-F0-9]{64})\s+\*?(.+?)\s*$') {
                if ($Matches[2] -eq $archiveName) {
                    $expectedHash = $Matches[1].ToLowerInvariant()
                    break
                }
            }
        }
        if ([string]::IsNullOrWhiteSpace($expectedHash)) {
            throw "checksums.txt 中未找到 $archiveName 的校验记录"
        }

        $actualHash = (Get-FileHash -Path $archivePath -Algorithm SHA256).Hash.ToLowerInvariant()
        if ($actualHash -ne $expectedHash) {
            throw "SHA256 校验失败! 期望=$expectedHash 实际=$actualHash"
        }
        Write-Info "SHA256 校验通过 ($actualHash)"
    } else {
        Write-Info "已按要求跳过 SHA256 校验 (-NoVerify)"
    }

    $extractDir = Join-Path $tmpDir "extract"
    Expand-Archive -Path $archivePath -DestinationPath $extractDir -Force

    $exeItem = Get-ChildItem -Path $extractDir -Filter "tokendos-worker.exe" -Recurse | Select-Object -First 1
    if ($null -eq $exeItem) {
        throw "压缩包中未找到 tokendos-worker.exe"
    }

    New-Item -ItemType Directory -Path $InstallDir -Force | Out-Null
    $targetExe = Join-Path $InstallDir "tokendos-worker.exe"
    $stagedExe = Join-Path $InstallDir ".tokendos-worker.exe.tmp"
    Copy-Item -Path $exeItem.FullName -Destination $stagedExe -Force
    Move-Item -Path $stagedExe -Destination $targetExe -Force

    $exampleItem = Get-ChildItem -Path $extractDir -Filter "accounts.example.yaml" -Recurse | Select-Object -First 1
    $cfgDir = Join-Path $env:USERPROFILE ".tokendos"
    if ($null -ne $exampleItem) {
        New-Item -ItemType Directory -Path $cfgDir -Force | Out-Null
        Copy-Item -Path $exampleItem.FullName -Destination (Join-Path $cfgDir "accounts.example.yaml") -Force
    }

    # 自动追加到用户级 PATH 与当前会话 PATH
    $userPath = [Environment]::GetEnvironmentVariable("Path", "User")
    if ($null -eq $userPath) { $userPath = "" }
    $pathParts = $userPath -split ';' | Where-Object { -not [string]::IsNullOrWhiteSpace($_) }
    $alreadyInUserPath = $false
    foreach ($p in $pathParts) {
        if ($p.TrimEnd('\').Equals($InstallDir.TrimEnd('\'), [System.StringComparison]::OrdinalIgnoreCase)) {
            $alreadyInUserPath = $true
            break
        }
    }
    if (-not $alreadyInUserPath) {
        $newUserPath = if ([string]::IsNullOrWhiteSpace($userPath)) { $InstallDir } else { "$userPath;$InstallDir" }
        [Environment]::SetEnvironmentVariable("Path", $newUserPath, "User")
        Write-Info "已将 $InstallDir 添加到用户环境变量 PATH（新开终端生效）"
    }

    if (-not (($env:Path -split ';') -contains $InstallDir)) {
        $env:Path = "$InstallDir;$env:Path"
    }

    Write-Info "安装完成: $targetExe"
    & $targetExe version

    Write-Host ""
    Write-Host "下一步快速上手:"
    Write-Host "  1. 检测本机终端运行时:"
    Write-Host "     tokendos-worker runtimes"
    Write-Host "  2. 一键安装所需官方 CLI (国内推荐 npmmirror):"
    Write-Host "     tokendos-worker install codex --mirror npmmirror"
    Write-Host "     tokendos-worker install claude --mirror npmmirror"
    Write-Host "  3. 隔离槽位登录 (凭据仅留在本地隔离目录):"
    Write-Host "     tokendos-worker login codex --slot codex-acc-01 --method device_auth"
    Write-Host "  4. 参考 $cfgDir\accounts.example.yaml 编写 accounts.yaml 后启动:"
    Write-Host "     tokendos-worker run --config $cfgDir\accounts.yaml"
} finally {
    if (Test-Path $tmpDir) {
        Remove-Item -Path $tmpDir -Recurse -Force -ErrorAction SilentlyContinue
    }
}
