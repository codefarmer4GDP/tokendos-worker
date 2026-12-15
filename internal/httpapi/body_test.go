package httpapi

import (
	"bytes"
	"compress/gzip"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestInferenceRequestCompression(t *testing.T) {
	raw := bytes.Repeat([]byte("测试"), 1024)
	var buf bytes.Buffer
	gz := gzip.NewWriter(&buf)
	gz.Write(raw)
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, enc string
		data      []byte
		limit     int64
		want      string
	}{
		{"plain", "identity", raw, 6144, "ok"},
		{"gzip", "GZip", buf.Bytes(), 6144, "ok"},
		{"compressed limit", "gzip", buf.Bytes(), 10, "limit"},
		{"expanded limit", "gzip", buf.Bytes(), 6143, "limit"},
		{"truncated", "gzip", buf.Bytes()[:buf.Len()-1], 6144, "invalid"},
		{"stacked", "gzip, gzip", buf.Bytes(), 6144, "unsupported"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("POST", "/v1/responses", bytes.NewReader(tc.data))
			r.Header.Set("Content-Encoding", tc.enc)
			r.ContentLength = -1
			body, err := readInferenceBody(httptest.NewRecorder(), r, tc.limit)
			var limit *http.MaxBytesError
			switch tc.want {
			case "ok":
				if err != nil || !bytes.Equal(body, raw) || (tc.enc == "GZip" && r.Header.Get("Content-Encoding") != "") {
					t.Fatalf("bad body or headers: %v", err)
				}
			case "limit":
				if !errors.As(err, &limit) {
					t.Fatalf("expected body limit, got %v", err)
				}
			case "invalid":
				if err == nil {
					t.Fatal("accepted truncated stream")
				}
			case "unsupported":
				if !errors.Is(err, errUnsupportedEncoding) {
					t.Fatalf("expected unsupported encoding, got %v", err)
				}
			}
		})
	}
}
