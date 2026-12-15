package auth

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	// AgyTokenFileName 是 Antigravity CLI 在独立 HOME / 无 Keyring 环境下读取与维护的传统文件令牌文件名。
	// Worker 严禁读取其中的 OAuth Token 用于直连外部接口或对外导出（避免触发服务条款 6(a)）；
	// 仅在用户主动离线导入 Refresh Token 时落盘为官方格式，交由未修改官方 agy CLI 自行刷新与管理。
	AgyTokenFileName = "antigravity-oauth-token"
	// AgyUnifiedTokenFileName 是 agy >= 1.5.28 统一 OAuth 登录落盘的凭据文件名。
	AgyUnifiedTokenFileName = "antigravity-oauth-token-unified"
	// AgyUnifiedSessionFlagName 是 agy >= 1.5.28 标记当前槽位启用统一 OAuth 会话的哨兵文件名。
	AgyUnifiedSessionFlagName = "antigravity-oauth-token-unified-session"
)

type agyTokenPayload struct {
	AccessToken  string    `json:"access_token"`
	TokenType    string    `json:"token_type"`
	RefreshToken string    `json:"refresh_token"`
	Expiry       time.Time `json:"expiry"`
}

type agyTokenFile struct {
	Token        agyTokenPayload `json:"token"`
	AuthMethod   string          `json:"auth_method,omitempty"`
	IDToken      string          `json:"id_token,omitempty"`
	IDTokenEmail string          `json:"id_token_email,omitempty"`
	Unified      bool            `json:"unified,omitempty"`
}

// AgyTokenFilePath 返回隔离 HOME 下官方 agy CLI 维护的传统文件令牌路径
func AgyTokenFilePath(homeDir string) string {
	trimmed := strings.TrimSpace(homeDir)
	if trimmed == "" {
		return ""
	}
	return filepath.Join(trimmed, ".gemini", "antigravity-cli", AgyTokenFileName)
}

// AgyUnifiedTokenFilePath 返回隔离 HOME 下官方 agy >= 1.5.28 维护的统一 OAuth 文件令牌路径
func AgyUnifiedTokenFilePath(homeDir string) string {
	trimmed := strings.TrimSpace(homeDir)
	if trimmed == "" {
		return ""
	}
	return filepath.Join(trimmed, ".gemini", "antigravity-cli", AgyUnifiedTokenFileName)
}

// AgyUnifiedSessionFlagPath 返回隔离 HOME 下官方 agy >= 1.5.28 维护的统一会话标记文件路径
func AgyUnifiedSessionFlagPath(homeDir string) string {
	trimmed := strings.TrimSpace(homeDir)
	if trimmed == "" {
		return ""
	}
	return filepath.Join(trimmed, ".gemini", "antigravity-cli", AgyUnifiedSessionFlagName)
}

func fileExistsNonEmpty(path string) (time.Time, bool) {
	if strings.TrimSpace(path) == "" {
		return time.Time{}, false
	}
	info, err := os.Stat(path)
	if err != nil || info.IsDir() || info.Size() == 0 {
		return time.Time{}, false
	}
	return info.ModTime(), true
}

// AgyTokenFilePaths 按当前激活优先级返回隔离 HOME 下可能存在的 Antigravity 文件令牌路径列表（先返回活跃文件）。
func AgyTokenFilePaths(homeDir string) []string {
	legacy := AgyTokenFilePath(homeDir)
	unified := AgyUnifiedTokenFilePath(homeDir)
	if legacy == "" && unified == "" {
		return nil
	}
	flagPath := AgyUnifiedSessionFlagPath(homeDir)
	flagExists := false
	if flagPath != "" {
		if info, err := os.Stat(flagPath); err == nil && !info.IsDir() {
			flagExists = true
		}
	}
	unifiedMod, hasUnified := fileExistsNonEmpty(unified)
	legacyMod, hasLegacy := fileExistsNonEmpty(legacy)

	preferUnified := false
	switch {
	case flagExists && hasUnified:
		preferUnified = true
	case hasUnified && !hasLegacy:
		preferUnified = true
	case hasUnified && hasLegacy && unifiedMod.After(legacyMod):
		preferUnified = true
	}
	if preferUnified {
		return []string{unified, legacy}
	}
	return []string{legacy, unified}
}

// ActiveAgyTokenFilePath 返回当前活跃的 Antigravity 文件令牌路径（兼容传统与 unified 格式）。
func ActiveAgyTokenFilePath(homeDir string) string {
	paths := AgyTokenFilePaths(homeDir)
	for _, p := range paths {
		if _, ok := fileExistsNonEmpty(p); ok {
			return p
		}
	}
	if len(paths) > 0 {
		return paths[0]
	}
	return ""
}

// WriteAgyTokenFile 纯离线原子写入官方 agy CLI 可读取并自动刷新的 antigravity-oauth-token 文件（0600 权限）。
// 当缺少 access_token 或 expiry 时，会将 expiry 设为过去时间，促使官方 agy 在首次运行时通过槽位代理自行换取新 Token。
func WriteAgyTokenFile(homeDir, accessToken, refreshToken, tokenType string, expiry time.Time, authMethod string) error {
	return WriteAgyTokenFileWithIDToken(homeDir, accessToken, refreshToken, tokenType, expiry, authMethod, "")
}

// WriteAgyTokenFileWithIDToken 在写入官方 antigravity-oauth-token 时一并保留非敏感展示用的 id_token（若提供）。
func WriteAgyTokenFileWithIDToken(homeDir, accessToken, refreshToken, tokenType string, expiry time.Time, authMethod, idToken string) error {
	return WriteAgyTokenFileWithMeta(homeDir, accessToken, refreshToken, tokenType, expiry, authMethod, idToken, "", false)
}

// WriteAgyTokenFileWithMeta 离线写入官方 agy CLI 令牌文件，支持保留 id_token / id_token_email 及 unified 标记。
func WriteAgyTokenFileWithMeta(homeDir, accessToken, refreshToken, tokenType string, expiry time.Time, authMethod, idToken, idTokenEmail string, unified bool) error {
	legacyTarget := AgyTokenFilePath(homeDir)
	unifiedTarget := AgyUnifiedTokenFilePath(homeDir)
	flagPath := AgyUnifiedSessionFlagPath(homeDir)
	if legacyTarget == "" {
		return errors.New("home_dir 不能为空")
	}
	target := legacyTarget
	if unified {
		target = unifiedTarget
	}
	rt := strings.TrimSpace(refreshToken)
	if rt == "" {
		return errors.New("refresh_token 不能为空")
	}
	at := strings.TrimSpace(accessToken)
	tt := strings.TrimSpace(tokenType)
	if tt == "" {
		tt = "Bearer"
	}
	am := strings.TrimSpace(authMethod)
	if am == "" {
		am = "consumer"
	}
	if at == "" || expiry.IsZero() {
		expiry = time.Now().UTC().Add(-1 * time.Minute)
	} else {
		expiry = expiry.UTC()
	}

	payload := agyTokenFile{
		Token: agyTokenPayload{
			AccessToken:  at,
			TokenType:    tt,
			RefreshToken: rt,
			Expiry:       expiry,
		},
		AuthMethod:   am,
		IDToken:      strings.TrimSpace(idToken),
		IDTokenEmail: strings.TrimSpace(idTokenEmail),
		Unified:      unified,
	}
	if err := writeJSONAtomic0600(target, payload); err != nil {
		return err
	}
	if raw, rerr := os.ReadFile(target); rerr == nil && len(raw) > 0 {
		UpdateCredentialBackup(target, raw)
	}
	if unified {
		if flagPath != "" {
			_ = os.WriteFile(flagPath, []byte("1\n"), 0o600)
		}
		_ = os.Remove(legacyTarget)
		_ = os.Remove(CredentialBackupPath(legacyTarget))
	} else {
		if flagPath != "" {
			_ = os.Remove(flagPath)
		}
		if unifiedTarget != "" {
			_ = os.Remove(unifiedTarget)
			_ = os.Remove(CredentialBackupPath(unifiedTarget))
		}
	}
	return nil
}

// HasAgyRefreshToken 判断 antigravity-oauth-token(-unified) JSON 是否包含非空 refresh_token。
func HasAgyRefreshToken(raw []byte) bool {
	var parsed struct {
		Token struct {
			RefreshToken string `json:"refresh_token"`
		} `json:"token"`
	}
	return json.Unmarshal(raw, &parsed) == nil && strings.TrimSpace(parsed.Token.RefreshToken) != ""
}

// EnsureHealthyAgyTokenFile 校验并在必要时自愈修复被意外截断的 antigravity-oauth-token(-unified) 文件。
func EnsureHealthyAgyTokenFile(homeDir string) (repaired bool, err error) {
	paths := AgyTokenFilePaths(homeDir)
	if len(paths) == 0 {
		return false, nil
	}
	var firstErr error
	for _, target := range paths {
		if target == "" {
			continue
		}
		_, rep, gerr := GuardJSONCredentialFile(target, HasAgyRefreshToken)
		if rep {
			repaired = true
		}
		if gerr != nil && !os.IsNotExist(gerr) && firstErr == nil {
			firstErr = gerr
		}
	}
	return repaired, firstErr
}

// AgyAuthFingerprint 返回槽位本地 Antigravity 登录态的不可逆 SHA-256 指纹，
// 仅用于在用户重新执行 cli_login 或切换 gemini_api_key / adc 模式后触发常驻 agy 子进程平滑重启。
// 不会向外部暴露任何明文凭据，且在官方 agy 自行续期 access_token 时保持稳定。
func AgyAuthFingerprint(homeDir string) string {
	trimmed := strings.TrimSpace(homeDir)
	if trimmed == "" {
		return ""
	}

	h := sha256.New()
	hasAny := false

	// 1. 官方 agy CLI 维护的消费者登录态：仅对 refresh_token 做单向摘要，忽略每小时自动刷新的 access_token/expiry
	for _, tokPath := range AgyTokenFilePaths(trimmed) {
		if tokPath == "" {
			continue
		}
		if raw, _, err := GuardJSONCredentialFile(tokPath, HasAgyRefreshToken); err == nil && len(raw) > 0 {
			hasAny = true
			var parsed struct {
				Token struct {
					RefreshToken string `json:"refresh_token"`
				} `json:"token"`
				AuthMethod string `json:"auth_method"`
				Unified    bool   `json:"unified"`
			}
			if json.Unmarshal(raw, &parsed) == nil && strings.TrimSpace(parsed.Token.RefreshToken) != "" {
				h.Write([]byte("cli:"))
				h.Write([]byte(strings.TrimSpace(parsed.AuthMethod)))
				h.Write([]byte{0})
				if parsed.Unified || strings.HasSuffix(tokPath, AgyUnifiedTokenFileName) {
					h.Write([]byte("unified=1"))
					h.Write([]byte{0})
				}
				h.Write([]byte(strings.TrimSpace(parsed.Token.RefreshToken)))
				h.Write([]byte{0})
			} else {
				h.Write([]byte("cli-raw:"))
				h.Write(raw)
				h.Write([]byte{0})
			}
			break
		}
	}

	// 2. 官方按量/企业渠道配置（gemini_api_key / adc）
	credPath := filepath.Join(trimmed, ".gemini", "antigravity-cli", "oauth_credentials.json")
	if raw, err := os.ReadFile(credPath); err == nil && len(raw) > 0 {
		var parsed struct {
			ModelProvider string `json:"model_provider"`
			GeminiAPIKey  string `json:"gemini_api_key"`
			ADCEnabled    bool   `json:"adc_enabled"`
			ProjectID     string `json:"project_id"`
		}
		if json.Unmarshal(raw, &parsed) == nil {
			if strings.TrimSpace(parsed.GeminiAPIKey) != "" || parsed.ADCEnabled || strings.TrimSpace(parsed.ModelProvider) != "" {
				hasAny = true
				h.Write([]byte("ov:"))
				h.Write([]byte(strings.TrimSpace(parsed.ModelProvider)))
				h.Write([]byte{0})
				h.Write([]byte(strings.TrimSpace(parsed.GeminiAPIKey)))
				h.Write([]byte{0})
				if parsed.ADCEnabled {
					h.Write([]byte("adc=1"))
				}
				h.Write([]byte{0})
				h.Write([]byte(strings.TrimSpace(parsed.ProjectID)))
				h.Write([]byte{0})
			}
		}
	}

	if !hasAny {
		return ""
	}
	return hex.EncodeToString(h.Sum(nil))
}
