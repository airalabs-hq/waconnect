package wa

import (
	"bytes"
	"context"
	"image"
	"image/color"
	"image/png"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestExtractFirstURLAndSSRFGuards(t *testing.T) {
	if got := extractFirstURL("Check out https://example.com/docs/v2). Looks awesome!"); got != "https://example.com/docs/v2" {
		t.Fatalf("unexpected extracted URL: %q", got)
	}
	if got := extractFirstURL("Wiki (https://en.wikipedia.org/wiki/Go_(programming_language))!"); got != "https://en.wikipedia.org/wiki/Go_(programming_language)" {
		t.Fatalf("balanced parens broken: %q", got)
	}
	if got := extractFirstURL("no links here at all"); got != "" {
		t.Fatalf("expected empty URL, got %q", got)
	}

	// SSRF protection must reject loopback, RFC1918, cloud metadata, CGNAT, and .local hosts.
	blocked := []string{
		"http://127.0.0.1:8080/admin",
		"http://localhost:18742/mcp",
		"http://169.254.169.254/latest/meta-data/",
		"http://10.0.0.1/secret",
		"http://192.168.1.1/",
		"http://172.16.0.5/",
		"http://100.64.0.1/",
		"http://[::1]/",
		"http://printer.local/",
		"http://user:pass@example.com/",
		"file:///etc/passwd",
	}
	for _, u := range blocked {
		if _, err := validatePreviewURL(u); err == nil {
			t.Fatalf("expected SSRF guard to block %q", u)
		}
	}
	if !isSafePublicIP(net.ParseIP("93.184.216.34")) {
		t.Fatal("expected public IPv4 93.184.216.34 to be allowed")
	}
	if isSafePublicIP(net.ParseIP("169.254.169.254")) || isSafePublicIP(net.ParseIP("127.0.0.1")) || isSafePublicIP(net.ParseIP("100.64.1.2")) {
		t.Fatal("expected non-public IPs to be rejected")
	}
}

func TestLinkPreviewHTMLParsingAndThumbnailFetch(t *testing.T) {
	var pngBuf bytes.Buffer
	img := image.NewRGBA(image.Rect(0, 0, 200, 100))
	for y := 0; y < 100; y++ {
		for x := 0; x < 200; x++ {
			img.SetRGBA(x, y, color.RGBA{R: 40, G: 120, B: 220, A: 255})
		}
	}
	if err := png.Encode(&pngBuf, img); err != nil {
		t.Fatal(err)
	}

	var ts *httptest.Server
	ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/og.png" {
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(pngBuf.Bytes())
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = w.Write([]byte(`<!doctype html><html><head>
			<title>Fallback Title</title>
			<meta property="og:title" content="AiRA &amp; waconnect" />
			<meta property="og:description" content="Pure-Go local WhatsApp MCP server" />
			<meta property="og:image" content="/og.png" />
		</head><body>hi</body></html>`))
	}))
	defer ts.Close()

	// Default SSRF-enforced fetcher MUST refuse localhost test server!
	if lp := fetchLinkPreviewDefault(context.Background(), ts.URL); lp != nil {
		t.Fatalf("expected SSRF-enforced default fetcher to block localhost httptest server, got %+v", lp)
	}

	// With enforceSSRF=false (unit test only), verify OG extraction + JPEG thumbnail encoding.
	lp := fetchLinkPreviewWithClient(context.Background(), ts.Client(), ts.URL, false)
	if lp == nil {
		t.Fatal("expected parsed linkPreview from test HTML")
	}
	if lp.Title != "AiRA & waconnect" || lp.Description != "Pure-Go local WhatsApp MCP server" {
		t.Fatalf("unexpected OG metadata: %+v", lp)
	}
	if len(lp.JPEGThumbnail) < 50 || lp.JPEGThumbnail[0] != 0xff || lp.JPEGThumbnail[1] != 0xd8 {
		t.Fatalf("expected valid JPEG thumbnail on linkPreview, got %d bytes", len(lp.JPEGThumbnail))
	}

	// Context opt-out flag disables link preview cleanly.
	if !isLinkPreviewDisabled(WithDisableLinkPreview(context.Background(), true)) {
		t.Fatal("expected WithDisableLinkPreview(true) to disable previews")
	}
}
