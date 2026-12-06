package libv2ray

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	coreobservatory "github.com/xtls/xray-core/app/observatory"
	corerouter "github.com/xtls/xray-core/app/router"
	corenet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	coresession "github.com/xtls/xray-core/common/session"
	core "github.com/xtls/xray-core/core"
	coreextension "github.com/xtls/xray-core/features/extension"
	coreoutbound "github.com/xtls/xray-core/features/outbound"
	corerouting "github.com/xtls/xray-core/features/routing"
	corestats "github.com/xtls/xray-core/features/stats"
	coreserial "github.com/xtls/xray-core/infra/conf/serial"
)

// QueryAllOutboundTrafficStats retrieves and resets all outbound traffic counters.
// Returns a single-line text in format: tag,direction,value;tag,direction,value;
// Returns an empty string if the stats manager is not initialized or no counters exist.
func (x *CoreController) QueryAllOutboundTrafficStats() string {
	if x.statsManager == nil {
		return ""
	}

	var b strings.Builder

	x.statsManager.VisitCounters(func(name string, counter corestats.Counter) bool {
		parts := strings.Split(name, ">>>")
		if len(parts) != 4 || parts[0] != "outbound" || parts[2] != "traffic" {
			return true
		}

		tag := parts[1]
		direct := parts[3]
		value := counter.Set(0)
		if value <= 0 {
			return true
		}

		b.WriteString(tag)
		b.WriteByte(',')
		b.WriteString(direct)
		b.WriteByte(',')
		b.WriteString(strconv.FormatInt(value, 10))
		b.WriteByte(';')
		return true
	})
	return b.String()
}

// MeasureDelay measures network latency to a specified URL through the current core instance
// Uses a 12-second timeout context and returns the round-trip time in milliseconds
// An error is returned if the connection fails or returns an unexpected status
func (x *CoreController) MeasureDelay(url string) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()

	return measureInstDelay(ctx, x.coreInstance, url)
}

// GetBalancerOutbound resolves an explicit app-request outbound, honoring an active
// override and the configured group fallback when the strategy has no target.
func (x *CoreController) GetBalancerOutbound(balancerTag string) (string, error) {
	x.coreMutex.Lock()
	defer x.coreMutex.Unlock()

	inst := x.coreInstance
	if !x.IsRunning || inst == nil {
		return "", errors.New("core is not running")
	}
	if router, ok := inst.GetFeature(corerouting.RouterType()).(corerouting.BalancerOverrider); ok {
		target, err := router.GetOverrideTarget(balancerTag)
		if err == nil && target != "" {
			return target, nil
		}
	}
	target, err := firstBalancerPrincipleTarget(inst, balancerTag)
	if err == nil && target != "" {
		return target, nil
	}
	fallback := x.balancerFallbacks[balancerTag]
	if fallback != "" {
		manager, ok := inst.GetFeature(coreoutbound.ManagerType()).(coreoutbound.Manager)
		if ok && manager.GetHandler(fallback) != nil {
			return fallback, nil
		}
	}
	if err != nil {
		return "", err
	}
	return "", fmt.Errorf("balancer %q has no usable outbound", balancerTag)
}

func configuredBalancerFallbacks(config *core.Config) map[string]string {
	fallbacks := make(map[string]string)
	for _, app := range config.App {
		if app.Type != "xray.app.router.Config" {
			continue
		}
		// LoadJSONConfig has already decoded and validated the router configuration.
		instance, err := app.GetInstance()
		router, ok := instance.(*corerouter.Config)
		if err != nil || !ok {
			continue
		}
		for _, balancer := range router.GetBalancingRule() {
			if fallback := balancer.GetFallbackTag(); fallback != "" {
				fallbacks[balancer.GetTag()] = fallback
			}
		}
	}
	return fallbacks
}

const (
	maxCoreTextResponseBytes = 4 << 20
	maxCoreFileResponseBytes = 500 << 20
)

// GetUrlContent retrieves a URL through the requested outbound of the current core instance.
// The response body is limited to 4 MiB.
func (x *CoreController) GetUrlContent(url string, outboundTag string) (string, error) {
	if outboundTag == "" {
		return "", errors.New("outbound tag is empty")
	}
	return x.getURLContent(url, outboundTag, "")
}

// GetRoutedUrlContent uses the running core's routing rules, as MeasureDelay does.
func (x *CoreController) GetRoutedUrlContent(rawURL, headersJSON string) (string, error) {
	content, err := x.getURLContent(rawURL, "", headersJSON)
	var requestError *url.Error
	if errors.As(err, &requestError) {
		return "", requestError.Err
	}
	return content, err
}

func (x *CoreController) getURLContent(url, outboundTag, headersJSON string) (string, error) {
	resp, err := x.getURL(context.Background(), url, outboundTag, headersJSON, 5*time.Second)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	var content strings.Builder
	if err := copyCoreResponseBody(&content, resp, maxCoreTextResponseBytes); err != nil {
		return "", fmt.Errorf("failed to read response body: %w", err)
	}
	return content.String(), nil
}

// DownloadUrlToFile downloads a URL through the requested outbound of the
// current core instance. Headers are supplied as a JSON object.
func (x *CoreController) DownloadUrlToFile(url string, outboundTag string, headersJSON string, filePath string, timeoutMillis int64) error {
	_, err := x.DownloadUrlToFileWithHeaders(url, outboundTag, headersJSON, filePath, timeoutMillis)
	return err
}

// DownloadUrlToFileWithHeaders downloads a URL and returns the final response
// headers as a JSON object of string arrays, only after the file is complete.
// File downloads are limited to 500 MiB and replace the destination only on success.
func (x *CoreController) DownloadUrlToFileWithHeaders(url string, outboundTag string, headersJSON string, filePath string, timeoutMillis int64) (string, error) {
	timeout := time.Duration(timeoutMillis) * time.Millisecond
	if timeout <= 0 {
		timeout = 15 * time.Second
	}

	return x.downloadURLToFile(context.Background(), url, outboundTag, headersJSON, filePath, timeout, nil)
}

func (x *CoreController) downloadURLToFile(ctx context.Context, url, outboundTag, headersJSON, filePath string, timeout time.Duration, progress func()) (string, error) {
	if filePath == "" {
		return "", errors.New("file path is empty")
	}
	if outboundTag == "" {
		return "", errors.New("outbound tag is empty")
	}
	resp, err := x.getURL(ctx, url, outboundTag, headersJSON, timeout)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	responseHeaders, err := json.Marshal(resp.Header)
	if err != nil {
		return "", fmt.Errorf("failed to encode response headers: %w", err)
	}
	if progress != nil {
		resp.Body = assetProgressReader{ReadCloser: resp.Body, progress: progress}
	}
	if err := saveCoreResponseFile(ctx, resp, filePath, maxCoreFileResponseBytes); err != nil {
		return "", err
	}
	return string(responseHeaders), nil
}

func saveCoreResponseFile(ctx context.Context, resp *http.Response, filePath string, limit int64) error {
	file, err := os.CreateTemp(filepath.Dir(filePath), "."+filepath.Base(filePath)+".*")
	if err != nil {
		return fmt.Errorf("failed to create temporary file: %w", err)
	}
	temporaryPath := file.Name()
	closed := false
	defer func() {
		if !closed {
			_ = file.Close()
		}
		_ = os.Remove(temporaryPath)
	}()

	if err := copyCoreResponseBody(file, resp, limit); err != nil {
		return fmt.Errorf("failed to write response body: %w", err)
	}
	if err = file.Close(); err != nil {
		return fmt.Errorf("failed to close temporary file: %w", err)
	}
	closed = true
	if err := ctx.Err(); err != nil {
		return err
	}
	if err = os.Rename(temporaryPath, filePath); err != nil {
		return fmt.Errorf("failed to replace destination file: %w", err)
	}
	return nil
}

func copyCoreResponseBody(dst io.Writer, resp *http.Response, limit int64) error {
	if resp.ContentLength > limit {
		return fmt.Errorf("response exceeds %d-byte limit", limit)
	}
	written, err := io.Copy(dst, io.LimitReader(resp.Body, limit))
	if err != nil {
		return err
	}
	if written == limit {
		// Check for more data without writing past the limit or truncating a successful response.
		var extra [1]byte
		if _, err := io.ReadFull(resp.Body, extra[:]); err == nil {
			return fmt.Errorf("response exceeds %d-byte limit", limit)
		} else if err != io.EOF {
			return err
		}
	}
	if resp.ContentLength >= 0 && written != resp.ContentLength {
		return fmt.Errorf("response length mismatch: expected %d bytes, got %d", resp.ContentLength, written)
	}
	return nil
}

func (x *CoreController) getURL(ctx context.Context, url string, outboundTag string, headersJSON string, timeout time.Duration) (*http.Response, error) {
	x.coreMutex.Lock()
	inst := x.coreInstance
	running := x.IsRunning
	x.coreMutex.Unlock()

	if !running || inst == nil {
		return nil, errors.New("core is not running")
	}
	tr := &http.Transport{
		DisableKeepAlives: true,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dest, err := corenet.ParseDestination(fmt.Sprintf("%s:%s", network, addr))
			if err != nil {
				return nil, err
			}
			if outboundTag != "" {
				ctx = coresession.SetForcedOutboundTagToContext(ctx, outboundTag)
			}
			return core.Dial(ctx, inst, dest)
		},
	}
	if timeout > 0 {
		tr.TLSHandshakeTimeout = 5 * time.Second
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}
	if headersJSON != "" {
		headers := make(map[string]string)
		if err := json.Unmarshal([]byte(headersJSON), &headers); err != nil {
			return nil, fmt.Errorf("failed to parse request headers: %w", err)
		}
		applyRequestHeaders(req, headers)
	}

	client := &http.Client{
		Transport:     tr,
		Timeout:       timeout,
		CheckRedirect: checkCoreURLRedirect,
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode < http.StatusOK ||
		resp.StatusCode >= http.StatusMultipleChoices ||
		resp.StatusCode == http.StatusPartialContent {
		resp.Body.Close()
		return nil, fmt.Errorf("invalid status: %s", resp.Status)
	}

	return resp, nil
}

func checkCoreURLRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= 10 {
		return errors.New("stopped after 10 redirects")
	}

	initial := via[0].URL
	target := req.URL
	if initial.Scheme != target.Scheme ||
		!strings.EqualFold(initial.Hostname(), target.Hostname()) ||
		originPort(initial) != originPort(target) {
		// The request may carry credentials in arbitrary subscription headers.
		clear(req.Header)
		req.Host = ""
		req.URL.User = nil
	}
	return nil
}

func originPort(u *url.URL) string {
	if port := u.Port(); port != "" {
		return port
	}
	switch u.Scheme {
	case "http":
		return "80"
	case "https":
		return "443"
	default:
		return ""
	}
}

func applyRequestHeaders(req *http.Request, headers map[string]string) {
	for key, value := range headers {
		if strings.EqualFold(key, "Host") {
			req.Host = value
			continue
		}
		req.Header.Set(key, value)
	}
}

// MeasureOutboundDelay measures the outbound delay for a given configuration and URL
func MeasureOutboundDelay(ConfigureFileContent string, url string) (int64, error) {
	return measureOutboundDelay(context.Background(), ConfigureFileContent, url, http.MethodGet, 2, 12*time.Second)
}

// MeasureDelay runs one individually configured fallback through this controller.
func (c *ProbeController) MeasureDelay(configContent string, url string) (int64, error) {
	ctx, cancel := context.WithTimeout(c.ctx, defaultRealDelayTimeout)
	defer cancel()
	return measureOutboundDelay(ctx, configContent, url, http.MethodHead, 1, defaultRealDelayTimeout)
}

func measureOutboundDelay(
	parentCtx context.Context,
	configContent, url, method string,
	attempts int,
	timeout time.Duration,
) (int64, error) {
	if err := parentCtx.Err(); err != nil {
		return -1, err
	}
	config, err := coreserial.LoadJSONConfig(strings.NewReader(configContent))
	if err != nil {
		return -1, fmt.Errorf("config load error: %w", err)
	}

	// Simplify config for testing
	config.Inbound = nil
	var selectors []string
	for _, app := range config.App {
		if app.Type == "xray.app.router.Config" {
			instance, err := app.GetInstance()
			if err != nil {
				return -1, err
			}
			for _, balancer := range instance.(*corerouter.Config).GetBalancingRule() {
				selectors = append(selectors, balancer.GetOutboundSelector()...)
			}
		}
	}
	var essentialApp []*serial.TypedMessage
	for _, app := range config.App {
		if app.Type == "xray.app.proxyman.OutboundConfig" ||
			app.Type == "xray.app.dispatcher.Config" ||
			app.Type == "xray.app.log.Config" ||
			(len(selectors) > 0 && (app.Type == "xray.app.router.Config" ||
				app.Type == "xray.core.app.observatory.Config" ||
				app.Type == "xray.core.app.observatory.burst.Config")) {
			essentialApp = append(essentialApp, app)
		}
	}
	config.App = essentialApp

	if err := acquireProbeCore(parentCtx); err != nil {
		return -1, err
	}
	defer releaseProbeCore()

	inst, err := core.NewWithContext(parentCtx, config)
	if err != nil {
		return -1, fmt.Errorf("instance creation failed: %w", err)
	}

	if err := inst.Start(); err != nil {
		inst.Close()
		return -1, fmt.Errorf("startup failed: %w", err)
	}
	defer inst.Close()
	if len(selectors) > 0 && inst.GetFeature(coreextension.ObservatoryType()) != nil {
		if err := waitForDelayTestObservations(parentCtx, inst, config, selectors); err != nil {
			return -1, err
		}
	}
	return measureInstDelayWithOptions(parentCtx, inst, url, method, attempts, timeout)
}

// A disposable test has no warm observations. Wait for the first probe round so
// its balancer does not prematurely use a dead fallback or an untested member.
func waitForDelayTestObservations(parentCtx context.Context, inst *core.Instance, config *core.Config, selectors []string) error {
	deadline, err := observationResultDeadline(config)
	if err != nil {
		return err
	}
	observer := inst.GetFeature(coreextension.ObservatoryType()).(coreextension.Observatory)
	manager := inst.GetFeature(coreoutbound.ManagerType()).(coreoutbound.HandlerSelector)
	candidates := manager.Select(selectors)
	ctx, cancel := context.WithTimeout(parentCtx, deadline)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		report, err := observer.GetObservation(ctx)
		if err != nil {
			return err
		}
		result, ok := report.(*coreobservatory.ObservationResult)
		if !ok {
			return errors.New("unexpected delay-test observation report")
		}
		observed := make(map[string]bool, len(result.Status))
		for _, status := range result.Status {
			observed[status.OutboundTag] = true
		}
		complete := true
		for _, candidate := range candidates {
			if !observed[candidate] {
				complete = false
				break
			}
		}
		if complete {
			return nil
		}
		select {
		case <-ctx.Done():
			if parentCtx.Err() != nil {
				return parentCtx.Err()
			}
			// Still measure through the configured fallback if probing timed out.
			return nil
		case <-ticker.C:
		}
	}
}

// measureInstDelay measures the delay for an instance to a given URL
func measureInstDelay(ctx context.Context, inst *core.Instance, url string) (int64, error) {
	return measureInstDelayWithOptions(ctx, inst, url, http.MethodGet, 2, 12*time.Second)
}

func measureInstDelayWithOptions(
	ctx context.Context,
	inst *core.Instance,
	url, method string,
	attempts int,
	timeout time.Duration,
) (int64, error) {
	if inst == nil {
		return -1, errors.New("core instance is nil")
	}

	if url == "" {
		url = "https://www.google.com/generate_204"
	}

	tr := &http.Transport{
		TLSHandshakeTimeout: 6 * time.Second,
		DisableKeepAlives:   false,
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dest, err := corenet.ParseDestination(fmt.Sprintf("%s:%s", network, addr))
			if err != nil {
				return nil, err
			}
			return core.Dial(ctx, inst, dest)
		},
	}

	client := &http.Client{
		Transport: tr,
		Timeout:   timeout,
	}

	var minDuration int64 = -1
	success := false
	var lastErr error

	// Close idle connections to ensure the temporary instance can be closed safely
	defer tr.CloseIdleConnections()

	for i := 0; i < attempts; i++ {
		select {
		case <-ctx.Done():
			// Return immediately when context is canceled
			if !success {
				return -1, ctx.Err()
			}
			return minDuration, nil
		default:
			// Continue execution
		}

		req, err := http.NewRequestWithContext(ctx, method, url, nil)
		if err != nil {
			lastErr = fmt.Errorf("failed to create HTTP request: %w", err)
			continue
		}

		start := time.Now()
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}

		// Read GET bodies so a subsequent attempt may reuse the connection.
		if method == http.MethodGet {
			_, err = io.Copy(io.Discard, resp.Body)
		}
		resp.Body.Close()

		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
			lastErr = fmt.Errorf("invalid status: %s", resp.Status)
			continue
		}

		if err != nil {
			lastErr = fmt.Errorf("failed to read response body: %w", err)
			continue
		}

		duration := time.Since(start).Milliseconds()
		if !success || duration < minDuration {
			minDuration = duration
		}

		success = true
	}
	if !success {
		return -1, lastErr
	}
	return minDuration, nil
}
