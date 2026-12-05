package config

import (
	"fmt"
	"slices"
	"strings"
)

// NewAPISharedRelay identifies an authenticated relay principal across channel-key rotations.
type NewAPISharedRelay struct {
	Namespace string  `mapstructure:"namespace"`
	Origin    string  `mapstructure:"origin"`
	UserID    int64   `mapstructure:"user_id"`
	APIKeyIDs []int64 `mapstructure:"api_key_ids"`
}

func (c NewAPIAttributionConfig) validateRelayOwnership() error {
	keys, users, groups := map[int64]bool{}, map[int64]bool{}, map[int64]bool{}
	namespaces := map[string]bool{}
	for _, r := range c.SharedRelays {
		if r.Namespace == "" || strings.TrimSpace(r.Namespace) != r.Namespace || len(r.Namespace) > 128 || namespaces[r.Namespace] || !slices.Contains(c.Origins, r.Origin) || r.Origin == "" || r.UserID <= 0 || users[r.UserID] || len(r.APIKeyIDs) == 0 {
			return fmt.Errorf("gateway.newapi_attribution.shared_relays: invalid or duplicated namespace, origin, user_id or empty api_key_ids")
		}
		users[r.UserID], namespaces[r.Namespace] = true, true
		for _, id := range r.APIKeyIDs {
			if id <= 0 || keys[id] {
				return fmt.Errorf("gateway.newapi_attribution.shared_relays: invalid or duplicate api_key_id %d", id)
			}
			keys[id] = true
		}
	}
	for _, id := range c.DirectGroupIDs {
		if id <= 0 || groups[id] {
			return fmt.Errorf("gateway.newapi_attribution.direct_group_ids: invalid or duplicate group %d", id)
		}
		groups[id] = true
	}
	return nil
}
