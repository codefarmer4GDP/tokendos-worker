package auth

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

var credTmpSeq atomic.Uint64

// CredentialBackupPath 返回指定凭据 JSON 文件对应的防截断恢复备份路径。
func CredentialBackupPath(path string) string {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return ""
	}
	return trimmed + ".tokendos.bak"
}

func writeBytesAtomic0600(targetPath string, data []byte) error {
	if strings.TrimSpace(targetPath) == "" {
		return os.ErrInvalid
	}
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
		return err
	}
	seq := credTmpSeq.Add(1)
	tmpPath := fmt.Sprintf("%s.tmp.%d.%d", targetPath, time.Now().UnixNano(), seq)
	if err := os.WriteFile(tmpPath, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return nil
}

// WriteFileAtomic0600 以 0600 权限原子写入文件内容（先写同目录临时文件再 Rename），避免崩溃或并发读到半截文件。
func WriteFileAtomic0600(targetPath string, data []byte) error {
	return writeBytesAtomic0600(targetPath, data)
}

// HasCodexOAuthRT 判断 Codex auth.json 是否包含有效的 OAuth refresh_token。
func HasCodexOAuthRT(raw []byte) bool {
	var parsed struct {
		AuthMode string `json:"auth_mode"`
		Tokens   *struct {
			RefreshToken string `json:"refresh_token"`
		} `json:"tokens"`
	}
	if json.Unmarshal(raw, &parsed) != nil {
		return false
	}
	return parsed.Tokens != nil && strings.TrimSpace(parsed.Tokens.RefreshToken) != ""
}

// HasClaudeOAuthRT 判断 Claude .credentials.json 是否包含有效的 OAuth refreshToken。
func HasClaudeOAuthRT(raw []byte) bool {
	var doc map[string]any
	if json.Unmarshal(raw, &doc) != nil {
		return false
	}
	if oauthObj, ok := doc["claudeAiOauth"].(map[string]any); ok {
		if firstString(oauthObj, "refreshToken", "refresh_token") != "" {
			return true
		}
	}
	return firstString(doc, "refreshToken", "refresh_token") != ""
}

// UpdateCredentialBackup 为有效 JSON 凭据原子写入 0600 恢复备份（仅当内容非空且为合法 JSON 时写入）。
func UpdateCredentialBackup(path string, data []byte) {
	bakPath := CredentialBackupPath(path)
	if bakPath == "" || len(bytes.TrimSpace(data)) == 0 || !json.Valid(data) {
		return
	}
	if existing, err := os.ReadFile(bakPath); err == nil && bytes.Equal(existing, data) {
		return
	}
	_ = writeBytesAtomic0600(bakPath, data)
}

// RemoveCredentialBackup 移除指定凭据文件对应的恢复备份（如切换至非 OAuth 模式时）。
func RemoveCredentialBackup(path string) {
	if bakPath := CredentialBackupPath(path); bakPath != "" {
		_ = os.Remove(bakPath)
	}
}

// GuardJSONCredentialFile 读取本地 JSON 凭据文件并执行防截断保护：
// 1. 若目标文件存在且为合法 JSON：当 hasOAuthRT 为空或返回 true 时自动同步 0600 恢复备份；否则清理旧备份；
// 2. 若目标文件存在但为空文件或被子进程强杀截断为非法 JSON：自动从合法恢复备份原子回填并返回 repaired=true；
// 3. 若目标文件不存在（例如 CLI 主动登出删档），绝不擅自复活已删除的凭据。
func GuardJSONCredentialFile(path string, hasOAuthRT func([]byte) bool) (raw []byte, repaired bool, err error) {
	trimmed := strings.TrimSpace(path)
	if trimmed == "" {
		return nil, false, os.ErrNotExist
	}
	raw, err = os.ReadFile(trimmed)
	if err != nil {
		return nil, false, err
	}
	if len(bytes.TrimSpace(raw)) > 0 && json.Valid(raw) {
		if hasOAuthRT == nil || hasOAuthRT(raw) {
			UpdateCredentialBackup(trimmed, raw)
		} else {
			RemoveCredentialBackup(trimmed)
		}
		return raw, false, nil
	}

	bakPath := CredentialBackupPath(trimmed)
	bak, berr := os.ReadFile(bakPath)
	if berr == nil && len(bytes.TrimSpace(bak)) > 0 && json.Valid(bak) && (hasOAuthRT == nil || hasOAuthRT(bak)) {
		if werr := writeBytesAtomic0600(trimmed, bak); werr == nil {
			return bak, true, nil
		}
	}
	return raw, false, nil
}
