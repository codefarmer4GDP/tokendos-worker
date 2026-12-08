package discovery

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

const (
	defaultPublicIPTimeout  = 2500 * time.Millisecond
	defaultPublicIPCacheTTL = 60 * time.Second
)

var defaultPublicIPEndpoints = []string{
	"https://api.ipify.org",
	"https://ifconfig.me/ip",
	"https://icanhazip.com",
	"https://ipecho.net/plain",
	"https://checkip.amazonaws.com",
}

// PublicIPResult 表示当前服务器出口公网 IP 自动探测结果
type PublicIPResult struct {
	IP               string `json:"ip"`
	Source           string `json:"source"`
	Cached           bool   `json:"cached"`
	SuggestedBaseURL string `json:"suggested_base_url,omitempty"`
}

// PublicIPService 并发探测本机出口公网 IP 并提供短时缓存
type PublicIPService struct {
	client    *http.Client
	endpoints []string
	cacheTTL  time.Duration

	mu           sync.Mutex
	cachedIP     string
	cachedSource string
	cachedAt     time.Time
}

// NewPublicIPService 创建默认公网 IP 探测服务
func NewPublicIPService() *PublicIPService {
	return &PublicIPService{
		client: &http.Client{
			Timeout: defaultPublicIPTimeout,
		},
		endpoints: append([]string(nil), defaultPublicIPEndpoints...),
		cacheTTL:  defaultPublicIPCacheTTL,
	}
}

// SetEndpoints 覆盖探测端点（主要用于单元测试注入本地 mock 服务）
func (s *PublicIPService) SetEndpoints(endpoints []string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if len(endpoints) == 0 {
		s.endpoints = append([]string(nil), defaultPublicIPEndpoints...)
	} else {
		s.endpoints = append([]string(nil), endpoints...)
	}
	s.cachedIP = ""
	s.cachedSource = ""
	s.cachedAt = time.Time{}
}

// Discover 探测当前服务器公网 IP；forceRefresh 为 true 时跳过缓存重新探测
func (s *PublicIPService) Discover(ctx context.Context, forceRefresh bool) (PublicIPResult, error) {
	s.mu.Lock()
	if !forceRefresh && s.cachedIP != "" && time.Since(s.cachedAt) < s.cacheTTL {
		res := PublicIPResult{
			IP:     s.cachedIP,
			Source: s.cachedSource,
			Cached: true,
		}
		s.mu.Unlock()
		return res, nil
	}
	endpoints := append([]string(nil), s.endpoints...)
	s.mu.Unlock()

	if len(endpoints) == 0 {
		return PublicIPResult{}, fmt.Errorf("未配置公网 IP 探测端点")
	}

	probeCtx, cancel := context.WithTimeout(ctx, defaultPublicIPTimeout)
	defer cancel()

	type probeOutcome struct {
		ip     string
		source string
		err    error
	}

	ch := make(chan probeOutcome, len(endpoints))
	for _, ep := range endpoints {
		go func(rawURL string) {
			ip, err := s.fetchIP(probeCtx, rawURL)
			ch <- probeOutcome{
				ip:     ip,
				source: endpointDisplayName(rawURL),
				err:    err,
			}
		}(ep)
	}

	var errs []string
	for i := 0; i < len(endpoints); i++ {
		out := <-ch
		if out.err == nil && out.ip != "" {
			cancel()
			s.mu.Lock()
			s.cachedIP = out.ip
			s.cachedSource = out.source
			s.cachedAt = time.Now()
			s.mu.Unlock()
			return PublicIPResult{
				IP:     out.ip,
				Source: out.source,
				Cached: false,
			}, nil
		}
		if out.err != nil {
			errs = append(errs, fmt.Sprintf("%s: %v", out.source, out.err))
		}
	}

	return PublicIPResult{}, fmt.Errorf("公网 IP 探测失败: %s", strings.Join(errs, "; "))
}

func (s *PublicIPService) fetchIP(ctx context.Context, rawURL string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("User-Agent", "tokendos-worker/1.0")
	req.Header.Set("Accept", "text/plain")

	resp, err := s.client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 128))
	if err != nil {
		return "", err
	}
	candidate := strings.TrimSpace(string(raw))
	ip := net.ParseIP(candidate)
	if ip == nil {
		return "", fmt.Errorf("响应不是合法 IP")
	}
	return ip.String(), nil
}

// SuggestPublicBaseURL 根据探测到的公网 IP 与本地 inference.listen 端口拼装建议对外地址
func SuggestPublicBaseURL(ipStr, listenAddr string) string {
	ipStr = strings.TrimSpace(ipStr)
	if ipStr == "" {
		return ""
	}
	port := "9530"
	if _, p, err := net.SplitHostPort(strings.TrimSpace(listenAddr)); err == nil && p != "" {
		port = p
	}
	host := ipStr
	if ip := net.ParseIP(ipStr); ip != nil && ip.To4() == nil {
		host = "[" + ip.String() + "]"
	}
	if port == "443" {
		return "https://" + host
	}
	if port == "80" {
		return "http://" + host
	}
	return fmt.Sprintf("http://%s:%s", host, port)
}

func endpointDisplayName(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err == nil && u.Host != "" {
		return u.Host
	}
	return rawURL
}
