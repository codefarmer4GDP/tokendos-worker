package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/codefarmer4GDP/tokendos-worker/internal/admin"
	"github.com/codefarmer4GDP/tokendos-worker/internal/auth"
	"github.com/codefarmer4GDP/tokendos-worker/internal/config"
	"github.com/codefarmer4GDP/tokendos-worker/internal/dispatch"
	"github.com/codefarmer4GDP/tokendos-worker/internal/egress"
	"github.com/codefarmer4GDP/tokendos-worker/internal/httpapi"
	tdruntime "github.com/codefarmer4GDP/tokendos-worker/internal/runtime"
	"github.com/codefarmer4GDP/tokendos-worker/internal/usage"
)

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	subcmd := strings.ToLower(strings.TrimSpace(os.Args[1]))
	switch subcmd {
	case "run":
		if err := runCmd(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "❌ 启动失败: %v\n", err)
			os.Exit(1)
		}
	case "install":
		if err := installCmd(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "❌ 安装失败: %v\n", err)
			os.Exit(1)
		}
	case "uninstall":
		if err := uninstallCmd(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "❌ 卸载失败: %v\n", err)
			os.Exit(1)
		}
	case "runtimes":
		if err := runtimesCmd(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "❌ 检测运行时失败: %v\n", err)
			os.Exit(1)
		}
	case "login":
		if err := loginCmd(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "❌ 登录失败: %v\n", err)
			os.Exit(1)
		}
	case "doctor":
		if err := doctorCmd(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "❌ 诊断未通过: %v\n", err)
			os.Exit(1)
		}
	case "reload":
		if err := reloadCmd(os.Args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "❌ 热重载失败: %v\n", err)
			os.Exit(1)
		}
	case "version", "-v", "--version":
		if dispatch.WorkerCommit != "dev" || dispatch.WorkerBuildDate != "unknown" {
			fmt.Printf("tokendos-worker v%s (%s/%s) commit=%s built=%s\n", dispatch.WorkerVersion, runtime.GOOS, runtime.GOARCH, dispatch.WorkerCommit, dispatch.WorkerBuildDate)
		} else {
			fmt.Printf("tokendos-worker v%s (%s/%s)\n", dispatch.WorkerVersion, runtime.GOOS, runtime.GOARCH)
		}
	case "help", "-h", "--help":
		printUsage()
	default:
		fmt.Fprintf(os.Stderr, "未知子命令: %s\n\n", os.Args[1])
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println(`TokenDos Worker (tokendos-worker) — 独立 AI CLI / HTTP 兼容中转服务端点

用法:
  tokendos-worker run --config accounts.yaml [--admin 127.0.0.1:9528] [--admin-token <secret>] [--usage-db /data/usage/tokendos-worker-usage.db]
  tokendos-worker runtimes [--json]
  tokendos-worker install <codex|claude|antigravity|all> [--mirror npmmirror|official] [--proxy http://...]
  tokendos-worker uninstall <codex|claude|antigravity|all>
  tokendos-worker login <codex|claude|antigravity> --slot <slot_id> [--home /data/accounts/<slot_id>] [--proxy http://...]
                  [--method cli_login|device_auth|session|refresh_token|api_key|adc]
                  [--file <auth.json|antigravity-oauth-token>] [--rt <refresh_token>] [--api-key <key>] [--project <gcp_project>]
  tokendos-worker doctor --config accounts.yaml
  tokendos-worker reload [--admin http://127.0.0.1:9528] [--admin-token <secret>]
  tokendos-worker version`)
}

func runCmd(args []string) error {
	fs := flag.NewFlagSet("run", flag.ContinueOnError)
	cfgPath := fs.String("config", "accounts.yaml", "YAML 配置文件路径")
	adminAddr := fs.String("admin", "", "覆盖本地管理监听地址 (默认 127.0.0.1:9528)")
	adminToken := fs.String("admin-token", os.Getenv("TOKENDOS_ADMIN_TOKEN"), "管理面可选访问口令 (也可通过 TOKENDOS_ADMIN_TOKEN 设置)")
	listenAddr := fs.String("listen", "", "覆盖 HTTP 推理端点监听地址 (默认 0.0.0.0:9530)")
	usageDBPath := fs.String("usage-db", "", "覆盖本地调用统计 SQLite 数据库路径 (默认同配置目录 tokendos-worker-usage.db)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var cfg *config.WorkerConfig
	if _, err := os.Stat(*cfgPath); err == nil {
		loaded, err := config.Load(*cfgPath)
		if err != nil {
			return err
		}
		cfg = loaded
	} else {
		fmt.Printf("⚠ 配置文件 %s 不存在，将启动本地管理台模式\n", *cfgPath)
		cfg = &config.WorkerConfig{
			Inference: config.InferenceConfig{
				Enabled: true,
			},
		}
		cfg.ApplyDefaults()
	}

	if strings.TrimSpace(*adminAddr) != "" {
		cfg.AdminListen = strings.TrimSpace(*adminAddr)
	}
	if strings.TrimSpace(*listenAddr) != "" {
		cfg.Inference.Listen = strings.TrimSpace(*listenAddr)
	}
	if strings.TrimSpace(*usageDBPath) != "" {
		enabled := true
		cfg.Usage.Enabled = &enabled
		cfg.Usage.DBPath = strings.TrimSpace(*usageDBPath)
		cfg.Usage.ApplyDefaults()
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool := dispatch.New(cfg, *cfgPath, nil)

	var usageStore *usage.Store
	if resolvedDB := config.ResolveUsageDBPath(cfg, *cfgPath); resolvedDB != "" {
		st, err := usage.Open(resolvedDB, cfg.Usage.EffectiveRetentionDays())
		if err != nil {
			fmt.Fprintf(os.Stderr, "⚠ 初始化本地调用统计库 (%s) 失败，统计持久化暂不可用: %v\n", resolvedDB, err)
		} else {
			usageStore = st
			pool.SetUsageStore(usageStore)
			pool.RestoreWindowUsageFromStore(ctx)
		}
	}

	pool.StartEngines(ctx)

	infSrv := httpapi.NewServer(pool)
	pool.SetOnInferenceChanged(func(ic config.InferenceConfig) {
		if err := infSrv.Reconcile(ic); err != nil {
			fmt.Fprintf(os.Stderr, "⚠ 推理端点热更新失败: %v\n", err)
		}
	})
	if err := infSrv.Reconcile(pool.GetInferenceConfig()); err != nil {
		fmt.Fprintf(os.Stderr, "⚠ 启动推理端点监听失败: %v\n", err)
	}

	adm := admin.NewServer(cfg.AdminListen, pool, infSrv)
	adm.SetAdminToken(*adminToken)
	adm.RestorePersistedQuotas(ctx)
	boundAddr, err := adm.Start()
	if err != nil {
		_ = infSrv.Close()
		pool.CloseAll()
		if usageStore != nil {
			_ = usageStore.Close()
		}
		return err
	}
	adm.StartBackgroundQuotaSync(ctx)
	adm.StartBackgroundRuntimeUpdateCheck(ctx)

	fmt.Printf("🚀 TokenDos Worker v%s 已启动 (worker_id=%s)\n", dispatch.WorkerVersion, cfg.WorkerID)
	if strings.TrimSpace(*adminToken) != "" {
		fmt.Printf("🖥  本地管理面板与 Prometheus 指标: http://%s (已启用管理口令认证)\n", boundAddr)
	} else {
		fmt.Printf("🖥  本地管理面板与 Prometheus 指标: http://%s\n", boundAddr)
		if !isLoopbackListenAddr(boundAddr) {
			fmt.Fprintf(os.Stderr, "⚠ 安全警告: 管理面监听在非回环地址 %s 且未设置 --admin-token / TOKENDOS_ADMIN_TOKEN，请确保仅内网或通过 SSH 隧道访问\n", boundAddr)
		}
	}
	if usageStore != nil {
		retDesc := "永久保留"
		if retDays := cfg.Usage.EffectiveRetentionDays(); retDays > 0 {
			retDesc = fmt.Sprintf("保留 %d 天", retDays)
		}
		fmt.Printf("📊 本地调用统计 SQLite 已挂载: %s (%s)\n", usageStore.DBPath(), retDesc)
	} else {
		fmt.Println("ℹ 本地调用统计 SQLite 未启用 (usage.enabled=false)")
	}

	rt := infSrv.RuntimeStatus()
	if rt.Listening {
		fmt.Printf("🌐 HTTP 推理端点已就绪: http://%s (启用 Key: %d)\n", rt.BoundAddr, rt.EnabledKeys)
	} else {
		fmt.Printf("ℹ HTTP 推理端点暂未监听: %s（请在管理面板 Step 4 创建 API Key 后自动开启）\n", rt.DisabledReason)
	}

	<-ctx.Done()
	fmt.Println("\n⏳ 正在优雅停止 TokenDos Worker...")
	_ = infSrv.Close()
	_ = adm.Close()
	pool.WaitActiveStreamsDrain(10 * time.Second)
	pool.CloseAll()
	if usageStore != nil {
		_ = usageStore.Close()
	}
	return nil
}

func runtimesCmd(args []string) error {
	fs := flag.NewFlagSet("runtimes", flag.ContinueOnError)
	asJSON := fs.Bool("json", false, "以 JSON 格式输出运行时检测报告")
	if err := fs.Parse(args); err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	report := tdruntime.DetectAll(ctx)

	if *asJSON {
		raw, _ := json.MarshalIndent(report, "", "  ")
		fmt.Println(string(raw))
		return nil
	}

	fmt.Println("=== TokenDos 供应方终端运行时环境检测 ===")
	if report.PortableNode.Installed {
		fmt.Printf("便携 Node.js: 已就绪 (v%s | %s)\n", report.PortableNode.Version, report.PortableNode.BinDir)
	} else {
		fmt.Println("便携 Node.js: 未安装 (执行 install codex/claude 且无系统 npm 时自动按需下载)")
	}
	for _, rt := range report.Runtimes {
		status := "❌ 未安装"
		if rt.Installed {
			status = fmt.Sprintf("✅ 已安装 (v%s | source=%s | %s)", rt.Version, rt.Source, rt.BinaryPath)
		}
		fmt.Printf("- %-30s [%s]: %s\n", rt.DisplayName, rt.EngineType, status)
	}
	return nil
}

func parseRuntimeTargets(target string) ([]string, error) {
	t := strings.ToLower(strings.TrimSpace(target))
	switch t {
	case "all":
		return []string{tdruntime.VendorCodex, tdruntime.VendorClaude, tdruntime.VendorAntigravity}, nil
	case tdruntime.VendorCodex, tdruntime.VendorClaude, tdruntime.VendorAntigravity, "agy":
		if t == "agy" {
			t = tdruntime.VendorAntigravity
		}
		return []string{t}, nil
	default:
		return nil, fmt.Errorf("不支持的终端类型 %q，仅支持 codex, claude, antigravity 或 all", target)
	}
}

func installCmd(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("请指定要安装的终端: tokendos-worker install <codex|claude|antigravity|all> [--mirror npmmirror|official] [--proxy http://...]")
	}
	target := args[0]
	fs := flag.NewFlagSet("install", flag.ContinueOnError)
	mirror := fs.String("mirror", tdruntime.MirrorNpmmirror, "安装镜像源: npmmirror (国内默认) | official")
	proxyURL := fs.String("proxy", "", "可选代理地址 (http://... 或 socks5://...)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	vendors, err := parseRuntimeTargets(target)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	for _, v := range vendors {
		fmt.Printf("📦 开始安装 [%s] (mirror=%s)...\n", v, *mirror)
		entry, err := tdruntime.Install(ctx, tdruntime.InstallRequest{
			Vendor:   v,
			Mirror:   *mirror,
			ProxyURL: *proxyURL,
		}, func(line string) {
			fmt.Printf("  %s\n", line)
		})
		if err != nil {
			return fmt.Errorf("安装 %s 失败: %w", v, err)
		}
		fmt.Printf("✅ %s 就绪: %s (v%s)\n", entry.DisplayName, entry.BinaryPath, entry.Version)
	}
	return nil
}

func uninstallCmd(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("请指定要卸载的终端: tokendos-worker uninstall <codex|claude|antigravity|all>")
	}
	vendors, err := parseRuntimeTargets(args[0])
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	for _, v := range vendors {
		fmt.Printf("🗑 开始卸载 [%s]...\n", v)
		entry, err := tdruntime.Uninstall(ctx, tdruntime.InstallRequest{
			Vendor: v,
			Action: tdruntime.ActionUninstall,
		}, func(line string) {
			fmt.Printf("  %s\n", line)
		})
		if err != nil {
			return fmt.Errorf("卸载 %s 失败: %w", v, err)
		}
		if entry != nil && entry.Installed {
			fmt.Printf("⚠ %s 托管版本已移除，仍存在系统路径: %s\n", entry.DisplayName, entry.BinaryPath)
		} else {
			fmt.Printf("✅ %s 已卸载\n", v)
		}
	}
	return nil
}

func loginCmd(args []string) error {
	if len(args) == 0 {
		return fmt.Errorf("请指定引擎类型: tokendos-worker login <codex|claude|antigravity> --slot <id>")
	}
	provider := strings.ToLower(strings.TrimSpace(args[0]))
	if provider == "agy" {
		provider = auth.ProviderAntigravity
	}
	if provider != auth.ProviderCodex && provider != auth.ProviderClaude && provider != auth.ProviderAntigravity {
		return fmt.Errorf("不支持的登录引擎 %q，仅支持 codex, claude 或 antigravity", provider)
	}

	fs := flag.NewFlagSet("login", flag.ContinueOnError)
	slotID := fs.String("slot", "acc-01", "目标槽位 ID")
	homeDir := fs.String("home", "", "槽位隔离 HOME 目录 (默认 /data/accounts/<slot>)")
	proxyURL := fs.String("proxy", "", "登录与后续运行使用的独立代理 URL")
	binary := fs.String("bin", "", "指定官方 CLI 二进制路径")
	method := fs.String("method", "", "授权方式: cli_login | device_auth (codex) | session (codex auth.json) | refresh_token (antigravity 离线 RT) | api_key | adc (antigravity)")
	rtVal := fs.String("rt", "", "Antigravity 离线 Refresh Token（仅写本地 antigravity-oauth-token，由官方 agy CLI 自行刷新；Codex/Claude 已停用）")
	cookieVal := fs.String("cookie", "", "(已停用) claude.ai sessionKey Cookie")
	fileVal := fs.String("file", "", "导入的官方凭据文件路径 (如 ~/.codex/auth.json 或 antigravity-oauth-token)")
	apiKeyVal := fs.String("api-key", "", "官方 API Key (OPENAI_API_KEY / ANTHROPIC_API_KEY / GEMINI_API_KEY)")
	projectVal := fs.String("project", "", "Antigravity Google Cloud ADC project_id")
	codeVal := fs.String("code", "", "(已停用) 手动 PKCE 授权回调 URL 或 code#state")
	setupToken := fs.Bool("setup-token", false, "(已停用) Claude setup-token scope")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}

	effMethod := strings.ToLower(strings.TrimSpace(*method))
	if effMethod == "" {
		switch {
		case strings.TrimSpace(*rtVal) != "":
			effMethod = "refresh_token"
		case strings.TrimSpace(*cookieVal) != "":
			effMethod = "cookie"
		case strings.TrimSpace(*fileVal) != "":
			if provider == auth.ProviderAntigravity {
				effMethod = "refresh_token"
			} else {
				effMethod = "codex_session"
			}
		case strings.TrimSpace(*apiKeyVal) != "":
			if provider == auth.ProviderAntigravity {
				effMethod = "gemini_api_key"
			} else {
				effMethod = "api_key"
			}
		case strings.TrimSpace(*projectVal) != "":
			effMethod = "adc"
		default:
			effMethod = "cli_login"
		}
	}

	authMgr := auth.NewManager()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	// 1. 手动 PKCE 授权链接 + 粘贴回调 URL/授权码模式
	if effMethod == "manual" {
		accType := "oauth"
		if *setupToken {
			accType = "setup-token"
		}
		urlRes, err := authMgr.GenerateAuthURL(auth.AuthUrlRequest{
			Provider:    provider,
			SlotID:      *slotID,
			HomeDir:     *homeDir,
			ProxyURL:    *proxyURL,
			AccountType: accType,
		})
		if err != nil {
			return err
		}
		fmt.Printf("🔐 [%s] 请在浏览器中打开以下官方授权链接:\n\n%s\n\n💡 %s\n", provider, urlRes.AuthURL, urlRes.Hint)

		pasted := strings.TrimSpace(*codeVal)
		if pasted == "" {
			fmt.Print("\n请粘贴回调 URL 或授权码 (code#state): ")
			reader := bufio.NewReader(os.Stdin)
			line, rerr := reader.ReadString('\n')
			if rerr != nil && rerr != io.EOF {
				return rerr
			}
			pasted = strings.TrimSpace(line)
		}
		res, err := authMgr.ExchangeCode(ctx, auth.AuthExchangeRequest{
			SessionID: urlRes.SessionID,
			Code:      pasted,
		})
		if err != nil {
			return err
		}
		printCredentialSuccess(res)
		return nil
	}

	// 2. 合规本地凭据写入模式 (Codex auth.json / Antigravity 离线 RT / API Key / ADC；已停用的外部换票方式将由 authMgr 明确拒绝)
	if effMethod != "cli_login" && effMethod != "device_auth" {
		var fileContent string
		if strings.TrimSpace(*fileVal) != "" {
			raw, err := os.ReadFile(strings.TrimSpace(*fileVal))
			if err != nil {
				return fmt.Errorf("读取文件 %s 失败: %w", *fileVal, err)
			}
			fileContent = string(raw)
		}
		normMethod := effMethod
		switch effMethod {
		case "rt":
			normMethod = "refresh_token"
		case "mobile_rt":
			normMethod = "mobile_refresh_token"
		case "session":
			normMethod = "codex_session"
		case "pat":
			normMethod = "codex_pat"
		case "api_key":
			if provider == auth.ProviderAntigravity {
				normMethod = "gemini_api_key"
			} else {
				normMethod = "api_key"
			}
		}

		res, err := authMgr.ImportCredential(ctx, auth.AuthImportRequest{
			Provider:     provider,
			Method:       normMethod,
			SlotID:       *slotID,
			HomeDir:      *homeDir,
			ProxyURL:     *proxyURL,
			RefreshToken: strings.TrimSpace(*rtVal),
			SessionKey:   strings.TrimSpace(*cookieVal),
			Content:      fileContent,
			AccessToken:  strings.TrimSpace(fileContent),
			APIKey:       strings.TrimSpace(*apiKeyVal),
			ProjectID:    strings.TrimSpace(*projectVal),
			SetupToken:   *setupToken,
		})
		if err != nil {
			return err
		}
		printCredentialSuccess(res)
		return nil
	}

	// 3. 原生官方 CLI 交互登录模式 (cli_login / device_auth)
	targetHome := strings.TrimSpace(*homeDir)
	if targetHome == "" {
		targetHome = filepath.Join("/data/accounts", *slotID)
	}
	if err := os.MkdirAll(targetHome, 0o700); err != nil {
		return fmt.Errorf("创建隔离目录 %s 失败: %w", targetHome, err)
	}

	bin, extraPathDir, _, _ := tdruntime.ResolveBinary(provider, *binary)
	var cmdArgs []string
	switch provider {
	case auth.ProviderCodex:
		if effMethod == "device_auth" {
			cmdArgs = []string{"login", "--device-auth"}
		} else {
			cmdArgs = []string{"login"}
		}
	case auth.ProviderClaude:
		cmdArgs = []string{"auth", "login"}
	case auth.ProviderAntigravity:
		cmdArgs = nil
	}

	var envOverrides []string
	switch provider {
	case auth.ProviderCodex:
		codexHome := filepath.Join(targetHome, ".codex")
		_ = os.MkdirAll(codexHome, 0o700)
		envOverrides = append(envOverrides, "CODEX_HOME="+codexHome)
	case auth.ProviderClaude:
		claudeDir := filepath.Join(targetHome, ".claude")
		_ = os.MkdirAll(claudeDir, 0o700)
		hostHome, _ := os.UserHomeDir()
		if hostHome == "" || filepath.Clean(targetHome) != filepath.Clean(hostHome) {
			envOverrides = append(envOverrides, "CLAUDE_CONFIG_DIR="+claudeDir)
		}
	case auth.ProviderAntigravity:
		_ = os.MkdirAll(filepath.Join(targetHome, ".gemini", "antigravity-cli"), 0o700)
		envOverrides = append(envOverrides, "SSH_CONNECTION=1")
	}
	env := tdruntime.BuildSlotEnv(tdruntime.SlotEnvOptions{
		ExtraPathDir: extraPathDir,
		SlotHome:     targetHome,
		ProxyURL:     *proxyURL,
		Provider:     provider,
		Overrides:    envOverrides,
	})

	fmt.Printf("🔐 正在为槽位 [%s] 拉起官方 %s 登录流程 (%s)...\n", *slotID, provider, bin)
	fmt.Printf("📁 隔离凭据目录: %s (凭据仅保存在本机该目录，绝不上传平台)\n", targetHome)
	if *proxyURL != "" {
		fmt.Printf("🌐 使用独立代理: %s\n", egress.RedactProxyURL(*proxyURL))
	}

	cmd := exec.Command(bin, cmdArgs...)
	cmd.Dir = targetHome
	cmd.Env = env
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

func printCredentialSuccess(res auth.AuthCredentialResult) {
	fmt.Printf("✅ [%s] 凭据写入成功!\n", res.Provider)
	fmt.Printf("   槽位 ID:   %s\n", res.SlotID)
	emailDisp := res.Email
	if emailDisp == "" {
		emailDisp = "(待官方 CLI 首次运行同步)"
	}
	fmt.Printf("   账号标识:  %s (套餐: %s)\n", emailDisp, res.PlanType)
	fmt.Printf("   落盘路径:  %s (0600 权限隔离)\n", res.CredentialPath)
	if res.ExpiresAt != "" {
		fmt.Printf("   过期时间:  %s\n", res.ExpiresAt)
	}
	if res.Note != "" {
		fmt.Printf("   💡 提示:   %s\n", res.Note)
	}
}

func doctorCmd(args []string) error {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	cfgPath := fs.String("config", "accounts.yaml", "YAML 配置文件路径")
	probeURL := fs.String("probe-url", "", "自定义公网出口 IP 探测端点")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	report, err := egress.RunDoctor(ctx, cfg, *probeURL)
	if err != nil {
		return err
	}
	fmt.Print(report.SummaryText)
	if !report.Healthy {
		return fmt.Errorf("存在未就绪槽位或高危同 IP 冲突，请根据上述报告修复")
	}
	return nil
}

func reloadCmd(args []string) error {
	fs := flag.NewFlagSet("reload", flag.ContinueOnError)
	adminURL := fs.String("admin", "http://"+config.DefaultAdminListen, "本地管理 API 地址")
	adminToken := fs.String("admin-token", os.Getenv("TOKENDOS_ADMIN_TOKEN"), "管理面访问口令 (如服务端已开启)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	endpoint := strings.TrimRight(strings.TrimSpace(*adminURL), "/") + "/api/reload"
	req, err := http.NewRequest(http.MethodPost, endpoint, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if tok := strings.TrimSpace(*adminToken); tok != "" {
		req.Header.Set("X-Admin-Token", tok)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("请求 %s 失败: %w", endpoint, err)
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 400 {
		return fmt.Errorf("服务端返回 HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	fmt.Printf("✅ 配置热重载成功:\n%s\n", strings.TrimSpace(string(body)))
	return nil
}

func isLoopbackListenAddr(addr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		host = strings.TrimSpace(addr)
	}
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(strings.Trim(host, "[]"))
	return ip != nil && ip.IsLoopback()
}
