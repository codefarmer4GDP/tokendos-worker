package discovery

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestPublicIPServiceDiscoverAndCache(t *testing.T) {
	var hits atomic.Int32
	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("<html>bad gateway</html>"))
	}))
	defer badSrv.Close()

	goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = w.Write([]byte("203.0.113.10\n"))
	}))
	defer goodSrv.Close()

	svc := NewPublicIPService()
	svc.SetEndpoints([]string{badSrv.URL, goodSrv.URL})

	res1, err := svc.Discover(context.Background(), false)
	if err != nil {
		t.Fatalf("Discover failed: %v", err)
	}
	if res1.IP != "203.0.113.10" || res1.Cached {
		t.Fatalf("unexpected first result: %+v", res1)
	}

	res2, err := svc.Discover(context.Background(), false)
	if err != nil {
		t.Fatalf("cached Discover failed: %v", err)
	}
	if !res2.Cached || res2.IP != "203.0.113.10" {
		t.Fatalf("expected cached result, got: %+v", res2)
	}
	if hits.Load() != 1 {
		t.Fatalf("expected 1 upstream hit due to cache, got %d", hits.Load())
	}

	res3, err := svc.Discover(context.Background(), true)
	if err != nil {
		t.Fatalf("forced Discover failed: %v", err)
	}
	if res3.Cached || hits.Load() != 2 {
		t.Fatalf("expected forced refresh to hit upstream again, got %+v (hits=%d)", res3, hits.Load())
	}
}

func TestSuggestPublicBaseURL(t *testing.T) {
	cases := []struct {
		ip     string
		listen string
		want   string
	}{
		{"203.0.113.10", "0.0.0.0:9530", "http://203.0.113.10:9530"},
		{"203.0.113.10", "0.0.0.0:80", "http://203.0.113.10"},
		{"203.0.113.10", "0.0.0.0:443", "https://203.0.113.10"},
		{"2001:db8::1", "[::]:9530", "http://[2001:db8::1]:9530"},
		{"", "0.0.0.0:9530", ""},
	}
	for _, tc := range cases {
		if got := SuggestPublicBaseURL(tc.ip, tc.listen); got != tc.want {
			t.Fatalf("SuggestPublicBaseURL(%q, %q) = %q, want %q", tc.ip, tc.listen, got, tc.want)
		}
	}
}
