package libv2ray

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	coreobservatory "github.com/xtls/xray-core/app/observatory"
	corerouter "github.com/xtls/xray-core/app/router"
	corestats "github.com/xtls/xray-core/app/stats"
	corenet "github.com/xtls/xray-core/common/net"
	"github.com/xtls/xray-core/common/serial"
	core "github.com/xtls/xray-core/core"
	coreserial "github.com/xtls/xray-core/infra/conf/serial"
)

const delayProbeTimeout = 12 * time.Second

// QueryAllOutboundTrafficStats retrieves and resets all outbound traffic counters.
// Returns a single-line text in format: tag,direction,value;tag,direction,value;
// Returns an empty string if the stats manager is not initialized or no counters exist.
func (x *CoreController) QueryAllOutboundTrafficStats() string {
	x.mu.Lock()
	defer x.mu.Unlock()
	if x.stats == nil {
		return ""
	}

	var b strings.Builder

	x.stats.VisitCounters(func(name string, counter corestats.Counter) bool {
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
	x.mu.Lock()
	instance := x.instance
	if instance == nil {
		x.mu.Unlock()
		return -1, errors.New("core instance is nil")
	}
	ctx, cancel := context.WithTimeout(x.probeContext, delayProbeTimeout)
	x.probes.Add(1)
	x.mu.Unlock()
	defer x.probes.Done()
	defer cancel()

	return measureInstDelay(ctx, instance, url)
}

// MeasureOutboundDelay measures the outbound delay for a given configuration and URL
func MeasureOutboundDelay(ConfigureFileContent string, url string) (int64, error) {
	ctx, cancel := context.WithTimeout(context.Background(), delayProbeTimeout)
	inst, config, selectors, err := newProbeInstance(ctx, ConfigureFileContent)
	if err != nil {
		cancel()
		return -1, err
	}
	defer func() {
		cancel()
		inst.Close()
	}()
	if err := ctx.Err(); err != nil {
		return -1, err
	}
	if err := inst.Start(); err != nil {
		return -1, fmt.Errorf("startup failed: %w", err)
	}
	if len(selectors) > 0 && inst.Observatory != nil {
		if err := waitForDelayTestObservations(ctx, inst, config, selectors); err != nil {
			return -1, err
		}
	}
	return measureInstDelay(ctx, inst, url)
}

func newProbeInstance(ctx context.Context, configContent string) (*core.Instance, *core.Config, []string, error) {
	coreInitMu.Lock()
	defer coreInitMu.Unlock()

	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	config, err := coreserial.LoadJSONConfig(strings.NewReader(configContent))
	if err != nil {
		return nil, nil, nil, fmt.Errorf("config load error: %w", err)
	}

	config.Inbound = nil
	var selectors []string
	for _, app := range config.App {
		if app.Type == "xray.app.router.Config" {
			instance, err := app.GetInstance()
			if err != nil {
				return nil, nil, nil, err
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

	if err := ctx.Err(); err != nil {
		return nil, nil, nil, err
	}
	inst, err := core.NewWithContext(ctx, config)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("instance creation failed: %w", err)
	}
	return inst, config, selectors, nil
}

// A disposable test has no warm observations. Wait for the first probe round so
// its balancer does not prematurely use a dead fallback or an untested member.
func waitForDelayTestObservations(parent context.Context, inst *core.Instance, config *core.Config, selectors []string) error {
	deadline, err := observationResultDeadline(config)
	if err != nil {
		return err
	}
	observer := inst.Observatory
	candidates := inst.Outbound.Select(selectors)
	ctx, cancel := context.WithTimeout(parent, deadline)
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
			// Still measure through the configured fallback if probing timed out.
			return nil
		case <-ticker.C:
		}
	}
}

// measureInstDelay measures the delay for an instance to a given URL
func measureInstDelay(ctx context.Context, inst *core.Instance, url string) (int64, error) {
	if url == "" {
		url = "https://www.google.com/generate_204"
	}

	tr := &http.Transport{
		TLSHandshakeTimeout: 6 * time.Second,
		DisableKeepAlives:   false,
		DialContext: func(_ context.Context, network, addr string) (net.Conn, error) {
			// Dials can outlive individual HTTP requests. Bind Xray's
			// connection to the shared probe context.
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			dest, err := corenet.ParseDestination(fmt.Sprintf("%s:%s", network, addr))
			if err != nil {
				return nil, err
			}
			return core.Dial(ctx, inst, dest)
		},
	}

	client := &http.Client{Transport: tr}

	var minDuration int64 = -1
	success := false
	var lastErr error

	defer tr.CloseIdleConnections()

	const attempts = 2
	for i := 0; i < attempts; i++ {
		if ctx.Err() != nil {
			break
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return -1, fmt.Errorf("failed to create HTTP request: %w", err)
		}

		start := time.Now()
		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			continue
		}

		if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
			resp.Body.Close()
			lastErr = fmt.Errorf("invalid status: %s", resp.Status)
			continue
		}

		_, err = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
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
	if err := ctx.Err(); err != nil && (!success || errors.Is(err, context.Canceled)) {
		return -1, err
	}
	if !success {
		return -1, lastErr
	}
	return minDuration, nil
}
