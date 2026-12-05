package libv2ray

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/xtls/xray-core/infra/conf"
)

func TestLoadAndroidConfigAcceptsLegacyProxyOutbounds(t *testing.T) {
	for _, tc := range []struct{ protocol, settings string }{
		{"vless", `{"vnext":[{"address":"127.0.0.1","port":443,"users":[{"id":"8a83e8a1-acf0-4ceb-87d6-442b9d34f77e","encryption":"none"}]}]}`},
		{"vmess", `{"vnext":[{"address":"127.0.0.1","port":443,"users":[{"id":"8a83e8a1-acf0-4ceb-87d6-442b9d34f77e","security":"auto"}]}]}`},
		{"socks", `{"servers":[{"address":"127.0.0.1","port":1080,"users":[{"user":"u","pass":"p"}]}]}`},
		{"http", `{"servers":[{"address":"127.0.0.1","port":8080,"users":[{"user":"u","pass":"p"}]}]}`},
		{"trojan", `{"servers":[{"address":"127.0.0.1","port":443,"password":"fixture"}]}`},
		{"shadowsocks", `{"servers":[{"address":"127.0.0.1","port":443,"method":"aes-128-gcm","password":"fixture"}]}`},
	} {
		t.Run(tc.protocol, func(t *testing.T) {
			_, err := loadAndroidConfig(`{/*compatibility fixture*/"outbounds":[{"protocol":"` + tc.protocol + `","settings":` + tc.settings + `}]}`)
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestNormalizeOutboundMux(t *testing.T) {
	for _, tc := range []struct{ name, fields, mux, want string }{
		{"default concurrency", "", `{"enabled":true}`, `{"concurrency":8,"xudpConcurrency":0,"xudpProxyUDP443":""}`},
		{"UDP only", "", `{"enabled":true,"concurrency":-1,"xudpConcurrency":4,"xudpProxyUDP443":"allow"}`, `{"concurrency":0,"xudpConcurrency":4,"xudpProxyUDP443":"allow"}`},
		{"disabled", "", `{"enabled":false,"concurrency":8}`, ""},
		{"explicit setting wins", `,"multiplex":{"concurrency":16}`, `{"enabled":true}`, `{"concurrency":16}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings := json.RawMessage(`{"address":"127.0.0.1"` + tc.fields + `}`)
			outbound := conf.OutboundDetourConfig{Protocol: "vless", Settings: &settings, LegacyMux: json.RawMessage(tc.mux)}
			if err := normalizeOutbound(&outbound); err != nil {
				t.Fatal(err)
			}
			var fields map[string]json.RawMessage
			if err := json.Unmarshal(settings, &fields); err != nil {
				t.Fatal(err)
			}
			if string(fields["multiplex"]) != tc.want || outbound.LegacyMux != nil {
				t.Fatalf("unexpected multiplex settings: %s", fields["multiplex"])
			}
		})
	}
}

func TestLoadAndroidConfigRejectsAmbiguousLegacyEndpoint(t *testing.T) {
	_, err := loadAndroidConfig(`{"outbounds":[{"protocol":"socks","settings":{"servers":[{},{}]}}]}`)
	if err == nil || !strings.Contains(err.Error(), "exactly one endpoint") {
		t.Fatalf("unexpected error: %v", err)
	}
}
