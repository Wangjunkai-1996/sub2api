package config

import (
	"github.com/spf13/viper"
	"strings"
	"testing"
)

func TestNewAPISharedRelayOwnerConfiguration(t *testing.T) {
	const origin = "https://sub.example"
	base := func() NewAPIAttributionConfig {
		return NewAPIAttributionConfig{Origins: []string{origin}, DirectGroupIDs: []int64{7}, SharedRelays: []NewAPISharedRelay{{Namespace: "main", Origin: origin, UserID: 1, APIKeyIDs: []int64{2, 3}}}}
	}
	if err := base().validateRelayOwnership(); err != nil {
		t.Fatal(err)
	}
	for name, change := range map[string]func(*NewAPIAttributionConfig){
		"duplicate_user": func(c *NewAPIAttributionConfig) {
			c.SharedRelays = append(c.SharedRelays, NewAPISharedRelay{Namespace: "second", Origin: origin, UserID: 1, APIKeyIDs: []int64{9}})
		},
		"duplicate_key":      func(c *NewAPIAttributionConfig) { c.SharedRelays[0].APIKeyIDs = []int64{2, 2} },
		"untrusted_origin":   func(c *NewAPIAttributionConfig) { c.SharedRelays[0].Origin = "https://other.example" },
		"unstable_namespace": func(c *NewAPIAttributionConfig) { c.SharedRelays[0].Namespace = " main " },
		"invalid_group":      func(c *NewAPIAttributionConfig) { c.DirectGroupIDs = []int64{0} },
	} {
		t.Run(name, func(t *testing.T) {
			cfg := base()
			change(&cfg)
			if cfg.validateRelayOwnership() == nil {
				t.Fatal("invalid configuration accepted")
			}
		})
	}
}

func TestNewAPISharedRelayYAMLDecoding(t *testing.T) {
	v := viper.New()
	v.SetConfigType("yaml")
	err := v.ReadConfig(strings.NewReader(`gateway:
  newapi_attribution:
    origins: ["https://sub.example"]
    shared_relays:
      - namespace: "newapi-main"
        origin: "https://sub.example"
        user_id: 20
        api_key_ids: [12, 13]
    direct_group_ids: [8]
`))
	if err != nil {
		t.Fatal(err)
	}
	var config Config
	if err = v.Unmarshal(&config); err != nil {
		t.Fatal(err)
	}
	cfg := config.Gateway.NewAPIAttribution
	if len(cfg.SharedRelays) != 1 || cfg.SharedRelays[0].UserID != 20 || len(cfg.SharedRelays[0].APIKeyIDs) != 2 || len(cfg.DirectGroupIDs) != 1 || cfg.DirectGroupIDs[0] != 8 {
		t.Fatalf("mapping not loaded: %+v", cfg)
	}
	if err = cfg.validateRelayOwnership(); err != nil {
		t.Fatal(err)
	}
}
