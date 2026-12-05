package libv2ray

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/xtls/xray-core/core"
	"github.com/xtls/xray-core/infra/conf"
	coreserial "github.com/xtls/xray-core/infra/conf/serial"
)

// Translate the previous outbound JSON format at load time. Stored profiles,
// exported configs and Android's generated JSON keep their existing shapes.
func loadAndroidConfig(content string) (*core.Config, error) {
	config, err := coreserial.DecodeJSONConfig(strings.NewReader(content))
	if err != nil {
		return nil, err
	}
	for i := range config.OutboundConfigs {
		outbound := &config.OutboundConfigs[i]
		if err := normalizeOutbound(outbound); err != nil {
			return nil, fmt.Errorf("outbound %d (%s): %w", i+1, outbound.Protocol, err)
		}
	}
	return config.Build()
}

func normalizeOutbound(outbound *conf.OutboundDetourConfig) error {
	protocol := strings.ToLower(outbound.Protocol)
	var legacyKey string
	switch protocol {
	case "vless", "vmess":
		legacyKey = "vnext"
	case "socks", "http", "trojan", "shadowsocks":
		legacyKey = "servers"
	default:
		return nil
	}
	if outbound.Settings == nil {
		return nil
	}
	var settings map[string]json.RawMessage
	if err := json.Unmarshal(*outbound.Settings, &settings); err != nil {
		return err
	}
	if settings == nil {
		return nil
	}
	if len(settings["address"]) == 0 || string(settings["address"]) == "null" {
		if legacy := settings[legacyKey]; legacy != nil {
			if err := flattenLegacyEndpoint(settings, legacyKey, legacy, protocol); err != nil {
				return err
			}
		}
	}
	if (protocol == "vless" || protocol == "vmess") && outbound.LegacyMux != nil {
		if settings["multiplex"] == nil {
			var mux struct {
				Enabled         bool   `json:"enabled"`
				Concurrency     int16  `json:"concurrency"`
				XudpConcurrency int16  `json:"xudpConcurrency"`
				XudpProxyUDP443 string `json:"xudpProxyUDP443"`
			}
			if err := json.Unmarshal(outbound.LegacyMux, &mux); err != nil {
				return err
			}
			if mux.Enabled {
				if mux.Concurrency == 0 {
					mux.Concurrency = 8
				}
				multiplex := conf.MultiplexConfig{
					Concurrency:     max(mux.Concurrency, 0),
					XudpConcurrency: max(mux.XudpConcurrency, 0),
					XudpProxyUDP443: mux.XudpProxyUDP443,
				}
				settings["multiplex"], _ = json.Marshal(multiplex)
			}
		}
		outbound.LegacyMux = nil
	}
	raw, err := json.Marshal(settings)
	if err != nil {
		return err
	}
	*outbound.Settings = raw
	return nil
}

func flattenLegacyEndpoint(settings map[string]json.RawMessage, key string, legacy json.RawMessage, protocol string) error {
	var endpoints []map[string]json.RawMessage
	if err := json.Unmarshal(legacy, &endpoints); err != nil {
		return err
	}
	if len(endpoints) != 1 {
		return fmt.Errorf("%s must contain exactly one endpoint", key)
	}
	endpoint := endpoints[0]
	usesNestedUser := protocol == "vless" || protocol == "vmess" || protocol == "http" || protocol == "socks"
	if usersJSON := endpoint["users"]; usesNestedUser && usersJSON != nil {
		var users []map[string]json.RawMessage
		if err := json.Unmarshal(usersJSON, &users); err != nil {
			return err
		}
		if len(users) > 1 {
			return fmt.Errorf("%s endpoint must contain at most one user", key)
		}
		if len(users) == 1 {
			for field, value := range users[0] {
				if field != "address" && field != "port" && field != "multiplex" {
					settings[field] = value
				}
			}
		}
	}
	for field, value := range endpoint {
		if field != "users" {
			settings[field] = value
		}
	}
	delete(settings, key)
	return nil
}
