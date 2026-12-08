package engine

import (
	"encoding/base64"
	"strings"
	"testing"

	edgepb "github.com/codefarmer4GDP/tokendos-worker/internal/proto"
)

func TestResolveImageSourceValidationAndNormalization(t *testing.T) {
	pngRaw, err := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNk+M9QDwADhgGAWjR9awAAAABJRU5ErkJggg==")
	if err != nil {
		t.Fatalf("decode fixture: %v", err)
	}
	pngB64 := base64.StdEncoding.EncodeToString(pngRaw)

	// 1. 合法 URL
	rURL, err := ResolveImageSource(&edgepb.ContentBlock{Type: "image", DataOrURL: "  https://example.com/a.png  "})
	if err != nil || rURL == nil || !rURL.IsURL || rURL.URL != "https://example.com/a.png" {
		t.Fatalf("expected valid URL result, got r=%+v err=%v", rURL, err)
	}

	// 2. 带换行与无填充 base64 + 错误声明 MIME 自动嗅探修正为 image/png
	unpadded := strings.TrimRight(pngB64, "=")
	rB64, err := ResolveImageSource(&edgepb.ContentBlock{
		Type:      "image",
		MediaType: "image/webp",
		DataOrURL: unpadded[:10] + "\r\n " + unpadded[10:],
	})
	if err != nil || rB64 == nil || rB64.IsURL || rB64.MIMEType != "image/png" || rB64.Base64 != pngB64 {
		t.Fatalf("expected sniffed png with padded canonical base64, got r=%+v err=%v", rB64, err)
	}

	// 3. data URI header 为 image/jpg 且带空白时归一化为 image/jpeg
	fakeJpg := base64.StdEncoding.EncodeToString([]byte("not-magic-bytes-payload"))
	rData, err := ResolveImageSource(&edgepb.ContentBlock{
		Type:      "image",
		DataOrURL: "DATA:image/jpg;base64," + fakeJpg[:4] + "\n" + fakeJpg[4:],
	})
	if err != nil || rData == nil || rData.MIMEType != "image/jpeg" || rData.Base64 != fakeJpg {
		t.Fatalf("expected normalized image/jpeg data URI, got r=%+v err=%v", rData, err)
	}

	// 4. data URI 声明错误 image/jpeg 但实际为 PNG 字节时，应按字节魔数自动修正为 image/png
	rMismatch, err := ResolveImageSource(&edgepb.ContentBlock{
		Type:      "image",
		DataOrURL: "data:image/jpeg;base64," + pngB64,
	})
	if err != nil || rMismatch == nil || rMismatch.MIMEType != "image/png" {
		t.Fatalf("expected byte-sniffed image/png overriding data:image/jpeg, got r=%+v err=%v", rMismatch, err)
	}

	// 5. 非法输入应显式报错
	badCases := []*edgepb.ContentBlock{
		{Type: "image", DataOrURL: "file:///etc/passwd"},
		{Type: "image", DataOrURL: "data:image/png,raw-not-base64"},
		{Type: "image", MediaType: "application/pdf", DataOrURL: "data:application/pdf;base64,AA=="},
		{Type: "image", MediaType: "image/png", DataOrURL: "!!!not_base64!!!"},
	}
	for i, tc := range badCases {
		if _, err := ResolveImageSource(tc); err == nil {
			t.Fatalf("bad case #%d (%+v): expected error, got nil", i, tc)
		}
	}
}

func TestExtractIncrementalUserImagesAndBuildReplayItems(t *testing.T) {
	req := &edgepb.CanonicalRequest{
		Messages: []*edgepb.CanonicalMessage{
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "first img"},
					{Type: "image", DataOrURL: "https://example.com/1.png"},
				},
			},
			{
				Role: "assistant",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "saw 1"},
				},
			},
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "image", DataOrURL: "https://example.com/2.png"},
				},
			},
			{
				Role: "user",
				Blocks: []*edgepb.ContentBlock{
					{Type: "text", Text: "compare with 3"},
					{Type: "image", DataOrURL: "https://example.com/3.png"},
				},
			},
		},
	}

	if !HasEarlierImages(req) {
		t.Fatalf("expected HasEarlierImages=true")
	}
	inc := ExtractIncrementalUserImages(req)
	if len(inc) != 2 || inc[0].DataOrURL != "https://example.com/2.png" || inc[1].DataOrURL != "https://example.com/3.png" {
		t.Fatalf("expected 2 incremental images after last assistant, got %+v", inc)
	}

	items := BuildReplayItems(req, 2)
	// 总共 3 张图、上限 2 张 -> 第 1 张被替换为占位符，保留最近 2 张（2.png 与 3.png）
	var imgs []*edgepb.ContentBlock
	var allText strings.Builder
	for _, it := range items {
		if it.Type == "image" {
			imgs = append(imgs, it.Image)
		} else {
			allText.WriteString(it.Text)
			allText.WriteByte('\n')
		}
	}
	if len(imgs) != 2 || imgs[0].DataOrURL != "https://example.com/2.png" || imgs[1].DataOrURL != "https://example.com/3.png" {
		t.Fatalf("unexpected retained replay images: %+v", imgs)
	}
	if !strings.Contains(allText.String(), "[Earlier user image omitted]") {
		t.Fatalf("expected omitted placeholder in replay text: %q", allText.String())
	}
}
