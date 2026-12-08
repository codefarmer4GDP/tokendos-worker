package engine

import (
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

const (
	// DefaultImageMIME 默认图片 MIME 类型
	DefaultImageMIME = "image/png"
	// MaxImageBytes 单张图片解码后的最大允许字节数（20MB）
	MaxImageBytes = 20 * 1024 * 1024
	// DefaultMaxReplayedImages 全量重放历史时默认最多保留的图片数量
	DefaultMaxReplayedImages = 16
)

// ResolvedImage 表示标准化后的图片内容来源
type ResolvedImage struct {
	IsURL    bool
	URL      string
	MIMEType string
	Data     []byte
	Base64   string
}

// ReplayItem 表示带多模态图片的历史回放分段元素
type ReplayItem struct {
	Type  string // "text" | "image"
	Text  string
	Image *edgepb.ContentBlock
}

// IsImageBlock 判断内容块是否为非空 image 多模态块
func IsImageBlock(b *edgepb.ContentBlock) bool {
	return b != nil && strings.EqualFold(strings.TrimSpace(b.Type), "image") && strings.TrimSpace(b.DataOrURL) != ""
}

// ExtractIncrementalUserImages 提取最后一条 assistant 回复之后的全部新增图片块
func ExtractIncrementalUserImages(req *edgepb.CanonicalRequest) []*edgepb.ContentBlock {
	if req == nil || len(req.Messages) == 0 {
		return nil
	}
	start := 0
	for i := len(req.Messages) - 1; i >= 0; i-- {
		m := req.Messages[i]
		if m != nil && m.Role == "assistant" {
			start = i + 1
			break
		}
	}
	var imgs []*edgepb.ContentBlock
	for i := start; i < len(req.Messages); i++ {
		m := req.Messages[i]
		if m == nil || (m.Role != "user" && m.Role != "tool") {
			continue
		}
		for _, b := range m.Blocks {
			if IsImageBlock(b) {
				imgs = append(imgs, b)
			}
		}
	}
	return imgs
}

// CountImageBlocks 统计请求中有效 image 内容块总数
func CountImageBlocks(req *edgepb.CanonicalRequest) int {
	if req == nil {
		return 0
	}
	n := 0
	for _, m := range req.Messages {
		if m == nil {
			continue
		}
		for _, b := range m.Blocks {
			if IsImageBlock(b) {
				n++
			}
		}
	}
	return n
}

// HasEarlierImages 判断除最后一条 user 消息之外，对话中是否还包含有效图片块
func HasEarlierImages(req *edgepb.CanonicalRequest) bool {
	if req == nil || len(req.Messages) == 0 {
		return false
	}
	lastUserIdx := -1
	for i := len(req.Messages) - 1; i >= 0; i-- {
		if req.Messages[i] != nil && req.Messages[i].Role == "user" {
			lastUserIdx = i
			break
		}
	}
	for i, m := range req.Messages {
		if i == lastUserIdx || m == nil {
			continue
		}
		for _, b := range m.Blocks {
			if IsImageBlock(b) {
				return true
			}
		}
	}
	return false
}

// BuildReplayItems 将历史消息按原顺序拆分为交替的 text 与 image 段，超出 maxImages 时仅保留最近 maxImages 张图片
func BuildReplayItems(req *edgepb.CanonicalRequest, maxImages int) []ReplayItem {
	if req == nil || len(req.Messages) == 0 {
		return nil
	}
	totalImages := CountImageBlocks(req)
	skipImages := 0
	if maxImages > 0 && totalImages > maxImages {
		skipImages = totalImages - maxImages
	}

	var out []ReplayItem
	var curText strings.Builder
	appendText := func(fragment string) {
		if fragment == "" {
			return
		}
		if curText.Len() > 0 {
			curText.WriteString("\n\n")
		}
		curText.WriteString(fragment)
	}
	flushText := func() {
		s := strings.TrimSpace(curText.String())
		curText.Reset()
		if s != "" {
			out = append(out, ReplayItem{Type: "text", Text: s})
		}
	}

	seenImgIdx := 0
	for _, m := range req.Messages {
		if m == nil {
			continue
		}
		roleTitle := "User"
		if m.Role == "assistant" {
			roleTitle = "Assistant"
		}
		for _, b := range m.Blocks {
			if b == nil {
				continue
			}
			switch strings.ToLower(strings.TrimSpace(b.Type)) {
			case "image":
				if strings.TrimSpace(b.DataOrURL) == "" {
					continue
				}
				seenImgIdx++
				if seenImgIdx <= skipImages {
					appendText("[Earlier user image omitted]")
					continue
				}
				flushText()
				out = append(out, ReplayItem{Type: "image", Image: b})
			case "tool_use":
				appendText(fmt.Sprintf("[Assistant called tool %s (%s) with %s]", b.ToolName, b.CallID, b.ArgumentsJSON))
			case "tool_result":
				txt := b.Text
				if len(txt) > ReplayOldToolResultMaxBytes {
					txt = CompactMiddleUTF8(txt, ReplayOldToolResultMaxBytes, "\n...[tool output compacted]...\n")
				}
				appendText(fmt.Sprintf("[Tool result for %s]\n%s", b.CallID, txt))
			case "thinking":
				// 跨引擎历史重放不注入 thinking 块
			default:
				if strings.TrimSpace(b.Text) != "" {
					appendText(fmt.Sprintf("[%s]\n%s", roleTitle, b.Text))
				}
			}
		}
	}
	flushText()
	return out
}

// StripBase64Whitespace 移除 base64 字符串中的空白字符与换行符
func StripBase64Whitespace(s string) string {
	if !strings.ContainsAny(s, " \t\r\n") {
		return s
	}
	var sb strings.Builder
	sb.Grow(len(s))
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case ' ', '\t', '\r', '\n':
		default:
			sb.WriteByte(s[i])
		}
	}
	return sb.String()
}

// DecodeFlexibleBase64 支持标准、无填充与 URL-safe base64 解码
func DecodeFlexibleBase64(s string) ([]byte, error) {
	if s == "" {
		return nil, errors.New("empty base64 payload")
	}
	if decoded, err := base64.StdEncoding.DecodeString(s); err == nil {
		return decoded, nil
	}
	if decoded, err := base64.RawStdEncoding.DecodeString(s); err == nil {
		return decoded, nil
	}
	if decoded, err := base64.URLEncoding.DecodeString(s); err == nil {
		return decoded, nil
	}
	return base64.RawURLEncoding.DecodeString(s)
}

// NormalizeImageMIME 规范化图片 MIME 类型（去参数并把 image/jpg 统一为 image/jpeg）
func NormalizeImageMIME(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if semi := strings.IndexByte(lower, ';'); semi > 0 {
		lower = strings.TrimSpace(lower[:semi])
	}
	if lower == "image/jpg" {
		return "image/jpeg"
	}
	return lower
}

// IsSupportedImageMIME 检查是否为常见视觉模型支持的图片 MIME
func IsSupportedImageMIME(mime string) bool {
	switch NormalizeImageMIME(mime) {
	case "image/png", "image/jpeg", "image/webp", "image/gif", "image/heic", "image/heif":
		return true
	default:
		return false
	}
}

// PickImageMIME 按字节魔数优先、辅以声明 MIME 选择最终支持的图片 MIME；遇到显式非图片类型返回空串
func PickImageMIME(primary, secondary string, rawBytes []byte) string {
	normPrimary := NormalizeImageMIME(primary)
	if normPrimary != "" && !strings.HasPrefix(normPrimary, "image/") && normPrimary != "application/octet-stream" {
		return ""
	}
	if len(rawBytes) > 0 {
		sniff := NormalizeImageMIME(http.DetectContentType(rawBytes))
		if IsSupportedImageMIME(sniff) {
			return sniff
		}
	}
	if IsSupportedImageMIME(normPrimary) {
		return normPrimary
	}
	normSecondary := NormalizeImageMIME(secondary)
	if normSecondary != "" && !strings.HasPrefix(normSecondary, "image/") {
		return ""
	}
	if IsSupportedImageMIME(normSecondary) {
		return normSecondary
	}
	return DefaultImageMIME
}

// ImageExtensionForMIME 根据图片 MIME 返回对应的临时文件后缀
func ImageExtensionForMIME(mime string) string {
	switch NormalizeImageMIME(mime) {
	case "image/jpeg":
		return ".jpg"
	case "image/webp":
		return ".webp"
	case "image/gif":
		return ".gif"
	case "image/heic":
		return ".heic"
	case "image/heif":
		return ".heif"
	default:
		return ".png"
	}
}

// SanitizeTempFileToken 清洗用于构造临时文件名的标识字符串
func SanitizeTempFileToken(raw string) string {
	var sb strings.Builder
	for i := 0; i < len(raw) && sb.Len() < 32; i++ {
		c := raw[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' {
			sb.WriteByte(c)
		}
	}
	if sb.Len() == 0 {
		return "req"
	}
	return sb.String()
}

// ResolveImageSource 解析并规范化 CanonicalRequest 中的 image 块（支持 http(s) URL、data URI 与纯 base64）
func ResolveImageSource(img *edgepb.ContentBlock) (*ResolvedImage, error) {
	if img == nil {
		return nil, nil
	}
	raw := strings.TrimSpace(img.DataOrURL)
	if raw == "" {
		return nil, nil
	}

	lowerRaw := strings.ToLower(raw)
	blockMIME := NormalizeImageMIME(img.MediaType)

	if strings.HasPrefix(lowerRaw, "http://") || strings.HasPrefix(lowerRaw, "https://") {
		parsed, err := url.Parse(raw)
		if err != nil || parsed == nil || strings.TrimSpace(parsed.Hostname()) == "" {
			return nil, errors.New("无效的图片 URL")
		}
		if blockMIME != "" && !strings.HasPrefix(blockMIME, "image/") {
			return nil, fmt.Errorf("不支持的图片 MIME 类型 (%s)", img.MediaType)
		}
		if blockMIME == "" {
			blockMIME = DefaultImageMIME
		}
		return &ResolvedImage{
			IsURL:    true,
			URL:      raw,
			MIMEType: blockMIME,
		}, nil
	}

	b64Payload := raw
	dataMIME := ""
	if strings.HasPrefix(lowerRaw, "data:") {
		comma := strings.IndexByte(raw, ',')
		if comma < 0 {
			return nil, errors.New("无效的 data URI 图片格式")
		}
		header := raw[5:comma]
		if !strings.Contains(strings.ToLower(header), ";base64") {
			return nil, errors.New("data URI 图片仅支持 base64 编码")
		}
		if semi := strings.IndexByte(header, ';'); semi > 0 {
			dataMIME = NormalizeImageMIME(header[:semi])
		} else if trimmedHeader := strings.TrimSpace(header); trimmedHeader != "" && !strings.EqualFold(trimmedHeader, "base64") {
			dataMIME = NormalizeImageMIME(trimmedHeader)
		}
		b64Payload = raw[comma+1:]
	} else if strings.Contains(raw, "://") {
		parsed, _ := url.Parse(raw)
		scheme := ""
		if parsed != nil {
			scheme = parsed.Scheme
		}
		return nil, fmt.Errorf("不支持的图片 URL 协议 %q", scheme)
	}

	cleaned := StripBase64Whitespace(b64Payload)
	if cleaned == "" {
		return nil, errors.New("图片 base64 数据为空")
	}
	decoded, err := DecodeFlexibleBase64(cleaned)
	if err != nil || len(decoded) == 0 {
		if err == nil {
			err = errors.New("解码结果为空")
		}
		return nil, fmt.Errorf("图片 base64 解码失败: %w", err)
	}
	if len(decoded) > MaxImageBytes {
		return nil, fmt.Errorf("单张图片超过 %d MB 上限", MaxImageBytes/(1024*1024))
	}

	finalMIME := PickImageMIME(dataMIME, blockMIME, decoded)
	if finalMIME == "" {
		bad := dataMIME
		if bad == "" {
			bad = img.MediaType
		}
		return nil, fmt.Errorf("不支持的图片 MIME 类型 (%s)", bad)
	}

	return &ResolvedImage{
		MIMEType: finalMIME,
		Data:     decoded,
		Base64:   base64.StdEncoding.EncodeToString(decoded),
	}, nil
}
