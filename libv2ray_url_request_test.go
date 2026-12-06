package libv2ray

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	core "github.com/xtls/xray-core/core"
	coreserial "github.com/xtls/xray-core/infra/conf/serial"
)

type assetObserverFunc func() bool

func (f assetObserverFunc) IsActive() bool { return f() }

func TestAssetDownloadKeepsReadingWhileBytesArrive(t *testing.T) {
	controller := testHTTPController(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "8")
		for i := range 8 {
			if i > 0 {
				time.Sleep(90 * time.Millisecond)
			}
			_, _ = io.WriteString(w, "a")
			w.(http.Flusher).Flush()
		}
	}))
	defer server.Close()

	path := filepath.Join(t.TempDir(), "geosite.dat")
	start := time.Now()
	if err := controller.DownloadAssetToFile(server.URL, "proxy", "", path, 400, assetObserverFunc(func() bool { return true })); err != nil {
		t.Fatal(err)
	}
	if time.Since(start) <= 400*time.Millisecond {
		t.Fatal("test transfer did not outlast the stall window")
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "aaaaaaaa" {
		t.Fatalf("download = %q, error = %v", got, err)
	}
}

func TestAssetDownloadPreservesTheInstalledFileOnStallOrCancellation(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cancel  bool
		wantErr error
	}{
		{"stalled", false, errAssetDownloadStalled},
		{"canceled", true, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			controller := testHTTPController(t)
			var active atomic.Bool
			active.Store(true)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Length", "2")
				_, _ = io.WriteString(w, "a")
				w.(http.Flusher).Flush()
				if tc.cancel {
					active.Store(false)
				}
				select {
				case <-r.Context().Done():
				case <-time.After(time.Second):
				}
			}))
			defer server.Close()

			dir := t.TempDir()
			path := filepath.Join(dir, "geosite.dat")
			if err := os.WriteFile(path, []byte("previous"), 0600); err != nil {
				t.Fatal(err)
			}
			err := controller.DownloadAssetToFile(server.URL, "proxy", "", path, 400, assetObserverFunc(active.Load))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("download error = %v, want %v", err, tc.wantErr)
			}
			if got, err := os.ReadFile(path); err != nil || string(got) != "previous" {
				t.Fatalf("installed asset = %q, error = %v", got, err)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) != 1 {
				t.Fatalf("unexpected files after cancellation: %v, error = %v", entries, err)
			}
		})
	}
}

func TestConnectionEndpointLookupUsesTheConfiguredRoute(t *testing.T) {
	controller := testHTTPControllerWithConfig(t, `{
		"log":{"loglevel":"none"},
		"outbounds":[{"protocol":"blackhole","tag":"blocked"},{"protocol":"freedom","tag":"actual-route"}],
		"routing":{"rules":[{"type":"field","ip":["127.0.0.1"],"outboundTag":"actual-route"}]}
	}`)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.UserAgent() != "v2rayNG/test" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		_, _ = io.WriteString(w, `{"country_code":"US","ip":"203.0.113.8"}`)
	}))
	defer server.Close()

	if _, err := controller.GetUrlContent(server.URL, "proxy"); err == nil {
		t.Fatal("explicit request unexpectedly found an outbound tagged proxy")
	}
	got, err := controller.GetRoutedUrlContent(server.URL, `{"User-Agent":"v2rayNG/test"}`)
	if err != nil || got != `{"country_code":"US","ip":"203.0.113.8"}` {
		t.Fatalf("routed endpoint response = %q, error = %v", got, err)
	}
}

func TestCoreURLRedirectKeepsRequestHeadersWithinTheOriginalOrigin(t *testing.T) {
	initial := &http.Request{URL: &url.URL{Scheme: "https", Host: "example.test"}}
	for _, tc := range []struct {
		name, scheme, host string
		keepHeaders        bool
	}{
		{"same origin", "https", "example.test", true},
		{"explicit default port", "https", "EXAMPLE.test:443", true},
		{"different scheme", "http", "example.test", false},
		{"different port", "https", "example.test:8443", false},
		{"different host", "https", "mirror.example.test", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := &http.Request{
				URL:    &url.URL{Scheme: tc.scheme, Host: tc.host, User: url.User("test")},
				Header: http.Header{"X-Test": {"value"}},
				Host:   "example.test",
			}
			if err := checkCoreURLRedirect(request, []*http.Request{initial}); err != nil {
				t.Fatal(err)
			}
			if tc.keepHeaders {
				if request.Header.Get("X-Test") != "value" || request.Host != "example.test" || request.URL.User == nil {
					t.Fatal("same-origin request lost its metadata")
				}
			} else if len(request.Header) != 0 || request.Host != "" || request.URL.User != nil {
				t.Fatal("cross-origin request retained origin-bound metadata")
			}
		})
	}

	if err := checkCoreURLRedirect(initial, make([]*http.Request, 10)); err == nil {
		t.Fatal("redirect limit was not enforced")
	}
}

func TestLegacyOutboundDelaySupportsGetOnlyEndpoints(t *testing.T) {
	var getRequests, headRequests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			headRequests.Add(1)
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		getRequests.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	config := `{"log":{"loglevel":"none"},"outbounds":[{"protocol":"freedom","tag":"proxy"}]}`
	delay, err := MeasureOutboundDelay(config, server.URL)
	if err != nil || delay < 0 {
		t.Fatalf("working GET endpoint rejected: delay=%d error=%v", delay, err)
	}
	if getRequests.Load() != 2 || headRequests.Load() != 0 {
		t.Fatalf("legacy request policy changed: GET=%d HEAD=%d", getRequests.Load(), headRequests.Load())
	}
}

func TestProbeFallbackRetainsSingleHeadRequest(t *testing.T) {
	var requests atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method != http.MethodHead {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer server.Close()

	controller := NewProbeController()
	defer controller.Cancel()
	config := `{"log":{"loglevel":"none"},"outbounds":[{"protocol":"freedom","tag":"proxy"}]}`
	delay, err := controller.MeasureDelay(config, server.URL)
	if err != nil || delay < 0 {
		t.Fatalf("probe fallback failed: delay=%d error=%v", delay, err)
	}
	if requests.Load() != 1 {
		t.Fatalf("probe fallback made %d requests, want 1", requests.Load())
	}
}

func TestApplyRequestHeaders(t *testing.T) {
	req, err := http.NewRequest(http.MethodGet, "https://example.com", nil)
	if err != nil {
		t.Fatal(err)
	}

	applyRequestHeaders(req, map[string]string{
		"host":   "origin.example",
		"X-Test": "value",
	})

	if req.Host != "origin.example" {
		t.Fatalf("Host = %q, want %q", req.Host, "origin.example")
	}
	if got := req.Header.Get("Host"); got != "" {
		t.Fatalf("Header[Host] = %q, want empty", got)
	}
	if got := req.Header.Get("X-Test"); got != "value" {
		t.Fatalf("X-Test = %q, want %q", got, "value")
	}
}

func TestDownloadUrlToFileWithHeaders(t *testing.T) {
	controller := testHTTPController(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect" {
			w.Header().Set("Profile-Title", "intermediate")
			http.Redirect(w, r, "/subscription", http.StatusFound)
			return
		}
		if r.Header.Get("X-Test") != "request" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.Header().Set("Subscription-Userinfo", "upload=1; download=2; total=100; expire=2000000000")
		w.Header().Set("Profile-Title", "base64:dGVzdA==")
		w.Header().Set("Support-Url", "https://example.com/support")
		w.Header().Set("Profile-Web-Page-Url", "https://example.com/account")
		w.Header().Add("X-Repeated", "first")
		w.Header().Add("X-Repeated", "second")
		_, _ = w.Write([]byte("subscription body"))
	}))
	defer server.Close()
	path := filepath.Join(t.TempDir(), "subscription")
	headersJSON, err := controller.DownloadUrlToFileWithHeaders(server.URL+"/redirect", "proxy", `{"X-Test":"request"}`, path, 1000)
	if err != nil {
		t.Fatal(err)
	}
	var headers http.Header
	if err := json.Unmarshal([]byte(headersJSON), &headers); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"Subscription-Userinfo": "upload=1; download=2; total=100; expire=2000000000",
		"Profile-Title":         "base64:dGVzdA==",
		"Support-Url":           "https://example.com/support",
		"Profile-Web-Page-Url":  "https://example.com/account",
	} {
		if got := headers.Get(name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	if got := headers.Values("X-Repeated"); len(got) != 2 || got[0] != "first" || got[1] != "second" {
		t.Errorf("repeated headers = %v", got)
	}
	if body, err := os.ReadFile(path); err != nil || string(body) != "subscription body" {
		t.Fatalf("body = %q, error = %v", body, err)
	}
	// The original API still downloads the same body without returning metadata.
	if err := controller.DownloadUrlToFile(server.URL, "proxy", `{"X-Test":"request"}`, path, 1000); err != nil {
		t.Fatal(err)
	}
}

func TestDownloadUrlToFileFailureDoesNotPublishHeadersOrBody(t *testing.T) {
	controller := testHTTPController(t)
	for _, status := range []int{http.StatusForbidden, http.StatusPartialContent, http.StatusOK} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Profile-Title", "must not escape")
				w.Header().Set("Content-Length", "100")
				w.WriteHeader(status)
				_, _ = w.Write([]byte("truncated"))
			}))
			defer server.Close()
			directory := t.TempDir()
			path := filepath.Join(directory, "subscription")
			if err := os.WriteFile(path, []byte("original"), 0600); err != nil {
				t.Fatal(err)
			}
			headers, err := controller.DownloadUrlToFileWithHeaders(server.URL, "proxy", "", path, 1000)
			if err == nil || headers != "" {
				t.Fatalf("headers = %q, error = %v", headers, err)
			}
			if body, err := os.ReadFile(path); err != nil || string(body) != "original" {
				t.Fatalf("previous body = %q, error = %v", body, err)
			}
			files, err := os.ReadDir(directory)
			if err != nil || len(files) != 1 {
				t.Fatalf("temporary files leaked: %v, error = %v", files, err)
			}
		})
	}
}

func TestCopyCoreResponseBodyLimit(t *testing.T) {
	const limit = 8
	for _, tc := range []struct {
		name, body, want string
		length           int64
		wantError        bool
	}{
		{"exact limit", "12345678", "12345678", -1, false},
		{"unknown length over limit", "123456789", "12345678", -1, true},
		{"declared length over limit", "123456789", "", 9, true},
		{"truncated response", "123", "123", 4, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{
				Body:          io.NopCloser(strings.NewReader(tc.body)),
				ContentLength: tc.length,
			}
			var dst strings.Builder
			if err := copyCoreResponseBody(&dst, resp, limit); (err != nil) != tc.wantError || dst.String() != tc.want {
				t.Fatalf("body = %q, error = %v", dst.String(), err)
			}
		})
	}
}

func TestOversizedCoreDownloadPreservesDestination(t *testing.T) {
	directory := t.TempDir()
	path := filepath.Join(directory, "asset")
	if err := os.WriteFile(path, []byte("original"), 0600); err != nil {
		t.Fatal(err)
	}
	resp := &http.Response{Body: io.NopCloser(strings.NewReader("123456789")), ContentLength: -1}
	if err := saveCoreResponseFile(context.Background(), resp, path, 8); err == nil {
		t.Fatal("accepted an oversized download")
	}
	if body, err := os.ReadFile(path); err != nil || string(body) != "original" {
		t.Fatalf("previous body = %q, error = %v", body, err)
	}
	if files, err := os.ReadDir(directory); err != nil || len(files) != 1 {
		t.Fatalf("temporary files leaked: %v, error = %v", files, err)
	}
}

func TestAppRequestsUseConfiguredBalancerFallback(t *testing.T) {
	controller := testHTTPControllerWithConfig(t, `{
		"log":{"loglevel":"none"},
		"outbounds":[
			{"protocol":"blackhole","tag":"blocked"},
			{"protocol":"blackhole","tag":"member"},
			{"protocol":"freedom","tag":"group-fallback"}
		],
		"observatory":{"subjectSelector":["unobserved"]},
		"routing":{"balancers":[
			{"tag":"group","selector":["member"],"strategy":{"type":"leastPing"},"fallbackTag":"group-fallback"},
			{"tag":"without-fallback","selector":["member"],"strategy":{"type":"leastPing"}}
		]}
	}`)
	if target, err := controller.GetBalancerPrincipleTarget("group"); err != nil || target != "" {
		t.Fatalf("expected no observed target, got %q, error = %v", target, err)
	}
	tag, err := controller.GetBalancerOutbound("group")
	if err != nil || tag != "group-fallback" {
		t.Fatalf("resolved outbound = %q, error = %v", tag, err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("through the fallback"))
	}))
	defer server.Close()
	if body, err := controller.GetUrlContent(server.URL, tag); err != nil || body != "through the fallback" {
		t.Fatalf("body = %q, error = %v", body, err)
	}
	for _, group := range []string{"without-fallback", "unknown"} {
		if tag, err := controller.GetBalancerOutbound(group); err == nil || tag != "" {
			t.Errorf("unexpected outbound %q for %s, error = %v", tag, group, err)
		}
	}
}

func testHTTPController(t *testing.T) *CoreController {
	t.Helper()
	// A blocked default outbound makes successful downloads prove that the
	// requested outbound is selected, including after an HTTP redirect.
	return testHTTPControllerWithConfig(t, `{"log":{"loglevel":"none"},"outbounds":[{"protocol":"blackhole","tag":"blocked"},{"protocol":"freedom","tag":"proxy"}]}`)
}

func testHTTPControllerWithConfig(t *testing.T, content string) *CoreController {
	t.Helper()
	config, err := coreserial.LoadJSONConfig(strings.NewReader(content))
	if err != nil {
		t.Fatal(err)
	}
	inst, err := core.New(config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inst.Close() })
	if err := inst.Start(); err != nil {
		t.Fatal(err)
	}
	return &CoreController{coreInstance: inst, IsRunning: true, balancerFallbacks: configuredBalancerFallbacks(config)}
}
