package wa

import (
	"context"
	"errors"
	"fmt"
	"html"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strings"
	"time"
)

const (
	linkPreviewTimeout      = 4 * time.Second
	linkPreviewMaxHTMLBytes = 512 << 10 // 512 KiB
	linkPreviewMaxImgBytes  = 2 << 20   // 2 MiB
	linkPreviewMaxRedirects = 3
)

type linkPreviewCtxKey struct{}

// WithDisableLinkPreview returns a child context that disables automatic URL link preview
// fetching for SendText.
func WithDisableLinkPreview(ctx context.Context, disable bool) context.Context {
	if !disable {
		return ctx
	}
	return context.WithValue(ctx, linkPreviewCtxKey{}, true)
}

func isLinkPreviewDisabled(ctx context.Context) bool {
	if v, ok := ctx.Value(linkPreviewCtxKey{}).(bool); ok && v {
		return true
	}
	env := strings.ToLower(strings.TrimSpace(os.Getenv("WACONNECT_DISABLE_LINK_PREVIEW")))
	return env == "1" || env == "true" || env == "yes"
}

type linkPreview struct {
	MatchedText   string
	CanonicalURL  string
	Title         string
	Description   string
	JPEGThumbnail []byte
}

var (
	urlExtractRe = regexp.MustCompile(`https?://[^\s<>"]+`)
	metaTagRe    = regexp.MustCompile(`(?is)<meta\s+[^>]*>`)
	metaAttrRe   = regexp.MustCompile(`(?is)([a-zA-Z0-9_:-]+)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'=<>` + "`" + `]+))`)
	titleTagRe   = regexp.MustCompile(`(?is)<title[^>]*>(.*?)</title>`)
)

// extractFirstURL finds the first http/https URL in a WhatsApp text message, stripping
// trailing sentence punctuation that is not part of the URL.
func extractFirstURL(text string) string {
	raw := urlExtractRe.FindString(text)
	if raw == "" {
		return ""
	}
	raw = strings.TrimRight(raw, ".,;:!?\"'<>")
	for strings.HasSuffix(raw, ")") && strings.Count(raw, "(") < strings.Count(raw, ")") {
		raw = strings.TrimSuffix(raw, ")")
	}
	for strings.HasSuffix(raw, "]") && strings.Count(raw, "[") < strings.Count(raw, "]") {
		raw = strings.TrimSuffix(raw, "]")
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return ""
	}
	return raw
}

func isBlockedPreviewHost(host string) bool {
	h := strings.ToLower(strings.TrimSuffix(strings.TrimSpace(host), "."))
	if h == "" || h == "localhost" || strings.HasSuffix(h, ".localhost") ||
		strings.HasSuffix(h, ".local") || strings.HasSuffix(h, ".internal") ||
		strings.HasSuffix(h, ".arpa") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return !isSafePublicIP(ip)
	}
	return false
}

// isSafePublicIP rejects loopback, RFC1918 private networks, link-local (including cloud
// metadata 169.254.169.254), CGNAT (100.64.0.0/10), multicast, and unspecified addresses.
func isSafePublicIP(ip net.IP) bool {
	if ip == nil {
		return false
	}
	if ip4 := ip.To4(); ip4 != nil {
		ip = ip4
		// CGNAT 100.64.0.0/10 and benchmark 198.18.0.0/15
		if ip[0] == 100 && ip[1] >= 64 && ip[1] <= 127 {
			return false
		}
		if ip[0] == 198 && (ip[1] == 18 || ip[1] == 19) {
			return false
		}
		if ip[0] == 0 || ip[0] >= 224 {
			return false
		}
	}
	return !ip.IsLoopback() &&
		!ip.IsPrivate() &&
		!ip.IsLinkLocalUnicast() &&
		!ip.IsLinkLocalMulticast() &&
		!ip.IsMulticast() &&
		!ip.IsUnspecified()
}

func validatePreviewURL(rawURL string) (*url.URL, error) {
	u, err := url.Parse(rawURL)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("unsupported scheme %q", u.Scheme)
	}
	if u.User != nil {
		return nil, errors.New("credentials in URL not allowed")
	}
	host := u.Hostname()
	if isBlockedPreviewHost(host) {
		return nil, fmt.Errorf("blocked host %q", host)
	}
	return u, nil
}

func newSafePreviewHTTPClient() *http.Client {
	dialer := &net.Dialer{Timeout: 2500 * time.Millisecond}
	transport := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			if isBlockedPreviewHost(host) {
				return nil, fmt.Errorf("ssrf blocked host %q", host)
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil || len(ips) == 0 {
				return nil, fmt.Errorf("resolve %q failed: %w", host, err)
			}
			var safeIP net.IP
			for _, ipa := range ips {
				if !isSafePublicIP(ipa.IP) {
					return nil, fmt.Errorf("ssrf blocked non-public IP %s for %q", ipa.IP, host)
				}
				if safeIP == nil {
					safeIP = ipa.IP
				}
			}
			return dialer.DialContext(ctx, network, net.JoinHostPort(safeIP.String(), port))
		},
	}
	return &http.Client{
		Timeout:   linkPreviewTimeout,
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= linkPreviewMaxRedirects {
				return errors.New("too many redirects")
			}
			_, err := validatePreviewURL(req.URL.String())
			return err
		},
	}
}

func fetchLinkPreviewDefault(ctx context.Context, rawURL string) *linkPreview {
	if _, err := validatePreviewURL(rawURL); err != nil {
		return nil
	}
	return fetchLinkPreviewWithClient(ctx, newSafePreviewHTTPClient(), rawURL, true)
}

func fetchLinkPreviewWithClient(ctx context.Context, client *http.Client, rawURL string, enforceSSRF bool) *linkPreview {
	if enforceSSRF {
		if _, err := validatePreviewURL(rawURL); err != nil {
			return nil
		}
	}
	pCtx, cancel := context.WithTimeout(ctx, linkPreviewTimeout)
	defer cancel()

	req, err := http.NewRequestWithContext(pCtx, http.MethodGet, rawURL, nil)
	if err != nil {
		return nil
	}
	req.Header.Set("User-Agent", "WhatsApp/2.25.0")
	req.Header.Set("Accept", "text/html,application/xhtml+xml;q=0.9,*/*;q=0.5")

	resp, err := client.Do(req)
	if err != nil {
		return nil
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil
	}
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if ct != "" && !strings.Contains(ct, "text/html") && !strings.Contains(ct, "application/xhtml") {
		return nil
	}
	htmlBytes, err := io.ReadAll(io.LimitReader(resp.Body, linkPreviewMaxHTMLBytes))
	if err != nil || len(htmlBytes) == 0 {
		return nil
	}
	title, desc, imgURL := parseHTMLOpenGraph(string(htmlBytes))
	if title == "" {
		return nil
	}
	finalURL := rawURL
	if resp.Request != nil && resp.Request.URL != nil {
		finalURL = resp.Request.URL.String()
	}
	lp := &linkPreview{
		MatchedText:  rawURL,
		CanonicalURL: finalURL,
		Title:        trimRunes(title, 160),
		Description:  trimRunes(desc, 300),
	}

	if imgURL != "" {
		if base, bErr := url.Parse(finalURL); bErr == nil {
			if resolved, rErr := base.Parse(imgURL); rErr == nil {
				imgTarget := resolved.String()
				if !enforceSSRF || func() bool { _, e := validatePreviewURL(imgTarget); return e == nil }() {
					if imgReq, iErr := http.NewRequestWithContext(pCtx, http.MethodGet, imgTarget, nil); iErr == nil {
						imgReq.Header.Set("User-Agent", "WhatsApp/2.25.0")
						if imgResp, dErr := client.Do(imgReq); dErr == nil {
							if imgResp.StatusCode >= 200 && imgResp.StatusCode < 300 {
								if rawImg, rErr := io.ReadAll(io.LimitReader(imgResp.Body, linkPreviewMaxImgBytes)); rErr == nil && len(rawImg) > 0 {
									_, _, thumb := extractImageThumbnailAndDims(rawImg)
									lp.JPEGThumbnail = thumb
								}
							}
							_ = imgResp.Body.Close()
						}
					}
				}
			}
		}
	}
	return lp
}

func parseHTMLOpenGraph(doc string) (title, description, imageURL string) {
	var ogTitle, ogDesc, ogImg, metaDesc string
	for _, tag := range metaTagRe.FindAllString(doc, 100) {
		attrs := make(map[string]string, 4)
		for _, m := range metaAttrRe.FindAllStringSubmatch(tag, -1) {
			k := strings.ToLower(strings.TrimSpace(m[1]))
			v := m[2]
			if v == "" {
				v = m[3]
			}
			if v == "" {
				v = m[4]
			}
			attrs[k] = strings.TrimSpace(html.UnescapeString(v))
		}
		content := attrs["content"]
		if content == "" {
			continue
		}
		key := strings.ToLower(firstNonEmpty(attrs["property"], attrs["name"]))
		switch key {
		case "og:title", "twitter:title":
			if ogTitle == "" {
				ogTitle = content
			}
		case "og:description", "twitter:description":
			if ogDesc == "" {
				ogDesc = content
			}
		case "description":
			if metaDesc == "" {
				metaDesc = content
			}
		case "og:image", "og:image:secure_url", "twitter:image":
			if ogImg == "" {
				ogImg = content
			}
		}
	}
	if ogTitle == "" {
		if m := titleTagRe.FindStringSubmatch(doc); len(m) >= 2 {
			ogTitle = strings.TrimSpace(html.UnescapeString(m[1]))
		}
	}
	return cleanWhitespace(ogTitle), cleanWhitespace(firstNonEmpty(ogDesc, metaDesc)), strings.TrimSpace(ogImg)
}

func cleanWhitespace(s string) string {
	return strings.Join(strings.Fields(strings.TrimSpace(s)), " ")
}

func trimRunes(s string, max int) string {
	r := []rune(s)
	if len(r) <= max {
		return s
	}
	return string(r[:max]) + "..."
}
