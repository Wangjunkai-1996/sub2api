//go:build integration

package repository

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestCodexOAuthConcurrentQuotaSamples(t *testing.T) {
	client := testEntClient(t)
	a := mustCreateAccount(t, client, &service.Account{Name: "concurrent codex samples", Type: service.AccountTypeOAuth})
	start := make(chan struct{})
	errs := make(chan error, 2)
	at := time.Now().UTC()
	var wg sync.WaitGroup
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			writer := newAccountRepositoryWithSQL(client, integrationDB, nil)
			sampled := at.Add(time.Duration(i) * time.Second)
			<-start
			_, err := writer.UpdateCodexUsageIfNewer(context.Background(), a.ID, sampled, map[string]any{
				"codex_usage_updated_at":     sampled.Format(time.RFC3339Nano),
				"codex_primary_used_percent": 10 + i,
			})
			errs <- err
		}()
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
	var value int
	var recorded string
	require.NoError(t, integrationDB.QueryRow("SELECT (extra->>'codex_primary_used_percent')::int, extra->>'codex_usage_updated_at' FROM accounts WHERE id = $1", a.ID).Scan(&value, &recorded))
	require.Equal(t, 11, value)
	require.Equal(t, at.Add(time.Second).Format(time.RFC3339Nano), recorded)
}
