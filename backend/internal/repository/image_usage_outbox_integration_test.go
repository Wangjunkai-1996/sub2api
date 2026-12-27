//go:build integration

package repository

import (
	"fmt"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func imageIntentFixture(t *testing.T) *service.ImageUsageIntent {
	t.Helper()
	client := testEntClient(t)
	user := mustCreateUser(t, client, &service.User{Email: uuid.NewString() + "@example.com", PasswordHash: "hash", Balance: 100})
	key := mustCreateApiKey(t, client, &service.APIKey{UserID: user.ID, Key: "sk-" + uuid.NewString(), Name: "billing", Quota: 10})
	account := mustCreateAccount(t, client, &service.Account{Name: uuid.NewString(), Type: service.AccountTypeAPIKey})
	cmd := service.UsageBillingCommand{
		RequestID: uuid.NewString(), APIKeyID: key.ID, UserID: user.ID,
		AccountID: account.ID, AccountType: service.AccountTypeAPIKey,
		RequestPayloadHash: service.HashUsageRequestPayload([]byte("test")), Model: "gpt-image-2", ImageCount: 2,
		BalanceCost: 1.25, APIKeyQuotaCost: 1.25, APIKeyRateLimitCost: 1.25,
	}
	cmd.Normalize()
	return &service.ImageUsageIntent{
		Version: 1, Platform: service.PlatformOpenAI, Command: cmd,
		Log: service.UsageLog{
			UserID: user.ID, APIKeyID: key.ID, AccountID: account.ID,
			RequestID: cmd.RequestID, Model: cmd.Model, ImageCount: 2,
			ActualCost: 1.25, TotalCost: 1.25, RateMultiplier: 1, CreatedAt: time.Now(),
		},
	}
}

func checkImageSettlement(t *testing.T, item *service.ImageUsageIntent, settled, pending int) {
	t.Helper()
	c := item.Command
	var balance, quota, rate, actual float64
	var claims, rows, images, left int
	require.NoError(t, integrationDB.QueryRow(`SELECT u.balance,k.quota_used,k.usage_5h,
 (SELECT count(*) FROM usage_billing_dedup WHERE request_id=$1 AND api_key_id=k.id),
 (SELECT count(*) FROM private_image_usage_outbox WHERE request_id=$1 AND api_key_id=k.id),
 count(l.id),coalesce(sum(l.image_count),0),coalesce(sum(l.actual_cost),0)
 FROM api_keys k JOIN users u ON u.id=k.user_id LEFT JOIN usage_logs l ON l.api_key_id=k.id AND l.request_id=$1
 WHERE k.id=$2 GROUP BY u.id,k.id`, c.RequestID, c.APIKeyID).Scan(&balance, &quota, &rate, &claims, &left, &rows, &images, &actual))
	require.Equal(t, 100-float64(settled)*c.BalanceCost, balance)
	require.Equal(t, float64(settled)*c.APIKeyQuotaCost, quota)
	require.Equal(t, float64(settled)*c.APIKeyRateLimitCost, rate)
	require.Equal(t, settled, claims)
	require.Equal(t, settled, rows)
	require.Equal(t, settled*c.ImageCount, images)
	require.Equal(t, float64(settled)*item.Log.ActualCost, actual)
	require.Equal(t, pending, left)
}

func TestImageUsageOutboxRollbackAndConcurrentRecovery(t *testing.T) {
	ctx := t.Context()
	repo := &usageBillingRepository{db: integrationDB}
	item := imageIntentFixture(t)
	const workers = 16
	type outcome struct {
		id  int64
		err error
	}
	results := make(chan outcome, workers)
	start := make(chan struct{})
	for range workers {
		go func() {
			<-start
			id, err := repo.EnqueueImageUsage(ctx, item)
			results <- outcome{id, err}
		}()
	}
	close(start)
	var id int64
	for range workers {
		r := <-results
		require.NoError(t, r.err)
		require.Positive(t, r.id)
		if id == 0 {
			id = r.id
		}
		require.Equal(t, id, r.id)
	}
	conflict := *item
	conflict.Command.RequestPayloadHash = service.HashUsageRequestPayload([]byte("different"))
	conflict.Command.RequestFingerprint = ""
	conflict.Command.Normalize()
	_, err := repo.EnqueueImageUsage(ctx, &conflict)
	require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
	checkImageSettlement(t, item, 0, 1)

	// Fail the last operation, after both the charge and the log insert.
	name := fmt.Sprintf("image_fail_%d", id)
	drop := "DROP TRIGGER IF EXISTS " + name + " ON private_image_usage_outbox; DROP FUNCTION IF EXISTS " + name + "()"
	_, err = integrationDB.ExecContext(ctx, fmt.Sprintf(`CREATE FUNCTION %[1]s() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected delete failure'; END $$;
 CREATE TRIGGER %[1]s BEFORE DELETE ON private_image_usage_outbox FOR EACH ROW WHEN (OLD.id=%[2]d) EXECUTE FUNCTION %[1]s()`, name, id))
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = integrationDB.Exec(drop) })
	_, _, err = repo.SettleImageUsage(ctx, id)
	require.ErrorContains(t, err, "injected delete failure")
	checkImageSettlement(t, item, 0, 1)
	var delayed bool
	require.NoError(t, integrationDB.QueryRow("SELECT attempts=1 AND next_attempt_at>now() FROM private_image_usage_outbox WHERE id=$1", id).Scan(&delayed))
	require.True(t, delayed)
	_, err = integrationDB.ExecContext(ctx, drop)
	require.NoError(t, err)
	_, err = integrationDB.ExecContext(ctx, "UPDATE private_image_usage_outbox SET next_attempt_at=now() WHERE id=$1", id)
	require.NoError(t, err)

	start = make(chan struct{})
	for i := range workers {
		go func() {
			<-start
			target := id
			if i%2 == 0 {
				target = 0
			}
			_, result, err := repo.SettleImageUsage(ctx, target)
			var applied int64
			if result != nil && result.Applied {
				applied = 1
			}
			results <- outcome{applied, err}
		}()
	}
	close(start)
	var applied int64
	for range workers {
		r := <-results
		require.NoError(t, r.err)
		applied += r.id
	}
	require.EqualValues(t, 1, applied)
	checkImageSettlement(t, item, 1, 0)

	// Lost ACK, including after the dedup key is archived.
	for _, archive := range []bool{false, true} {
		if archive {
			_, err = integrationDB.ExecContext(ctx, `WITH moved AS (DELETE FROM usage_billing_dedup WHERE request_id=$1 AND api_key_id=$2 RETURNING request_id,api_key_id,request_fingerprint,created_at)
 INSERT INTO usage_billing_dedup_archive(request_id,api_key_id,request_fingerprint,created_at) SELECT * FROM moved`, item.Command.RequestID, item.Command.APIKeyID)
			require.NoError(t, err)
		}
		duplicate, err := repo.EnqueueImageUsage(ctx, item)
		require.NoError(t, err)
		require.Zero(t, duplicate)
		_, err = repo.EnqueueImageUsage(ctx, &conflict)
		require.ErrorIs(t, err, service.ErrUsageBillingRequestConflict)
	}
}

func TestImageUsageOutboxSubscriptionAndFree(t *testing.T) {
	ctx := t.Context()
	repo := &usageBillingRepository{db: integrationDB}
	require.NoError(t, repo.CheckImageUsageReady(ctx))
	client := testEntClient(t)
	for _, free := range []bool{false, true} {
		item := imageIntentFixture(t)
		c := &item.Command
		group := mustCreateGroup(t, client, &service.Group{Name: uuid.NewString(), Platform: service.PlatformOpenAI, SubscriptionType: service.SubscriptionTypeSubscription})
		sub := mustCreateSubscription(t, client, &service.UserSubscription{UserID: c.UserID, GroupID: group.ID})
		c.SubscriptionID = &sub.ID
		c.SubscriptionCost = c.BalanceCost
		c.BalanceCost = 0
		c.BillingType = service.BillingTypeSubscription
		item.Log.GroupID = &group.ID
		item.Log.SubscriptionID = &sub.ID
		item.Log.BillingType = c.BillingType
		if free {
			c.SubscriptionCost, c.APIKeyQuotaCost, c.APIKeyRateLimitCost = 0, 0, 0
			item.Log.RateMultiplier, item.Log.ActualCost = 0, 0
		}
		c.RequestFingerprint = ""
		c.Normalize()
		id, err := repo.EnqueueImageUsage(ctx, item)
		require.NoError(t, err)
		checkImageSettlement(t, item, 0, 1)
		_, result, err := repo.SettleImageUsage(ctx, id)
		require.NoError(t, err)
		require.True(t, result.Applied)
		dup, err := repo.EnqueueImageUsage(ctx, item)
		require.NoError(t, err)
		require.Zero(t, dup)
		checkImageSettlement(t, item, 1, 0)
		var daily float64
		require.NoError(t, integrationDB.QueryRow("SELECT daily_usage_usd FROM user_subscriptions WHERE id=$1", sub.ID).Scan(&daily))
		require.Equal(t, c.SubscriptionCost, daily)
	}
}

func TestImageUsageOutboxRejectsInconsistentEvidence(t *testing.T) {
	ctx := t.Context()
	repo := &usageBillingRepository{db: integrationDB}
	item := imageIntentFixture(t)
	id, err := repo.EnqueueImageUsage(ctx, item)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = integrationDB.Exec("DELETE FROM private_image_usage_outbox WHERE id=$1", id) })
	_, err = integrationDB.ExecContext(ctx, `UPDATE private_image_usage_outbox SET payload=jsonb_set(payload,'{Log,ActualCost}','0') WHERE id=$1`, id)
	require.NoError(t, err)
	_, _, err = repo.SettleImageUsage(ctx, id)
	require.Error(t, err)
	checkImageSettlement(t, item, 0, 1)
}

func TestImageUsageOutbox8KAndMixedSettlement(t *testing.T) {
	ctx := t.Context()
	repo := &usageBillingRepository{db: integrationDB}
	for _, size := range []string{"8K", "mixed"} {
		t.Run(size, func(t *testing.T) {
			item := imageIntentFixture(t)
			mode := string(service.BillingModeImage)
			item.Log.ImageSize, item.Log.BillingMode = &size, &mode
			id, err := repo.EnqueueImageUsage(ctx, item)
			require.NoError(t, err)
			require.Positive(t, id)
			checkImageSettlement(t, item, 0, 1)
			_, result, err := repo.SettleImageUsage(ctx, id)
			require.NoError(t, err)
			require.NotNil(t, result)
			require.True(t, result.Applied)
			checkImageSettlement(t, item, 1, 0)
			var stored string
			require.NoError(t, integrationDB.QueryRowContext(ctx, "SELECT image_size FROM usage_logs WHERE request_id=$1 AND api_key_id=$2",
				item.Command.RequestID, item.Command.APIKeyID).Scan(&stored))
			require.Equal(t, size, stored)
			duplicate, err := repo.EnqueueImageUsage(ctx, item)
			require.NoError(t, err)
			require.Zero(t, duplicate)
			checkImageSettlement(t, item, 1, 0)
		})
	}
}
