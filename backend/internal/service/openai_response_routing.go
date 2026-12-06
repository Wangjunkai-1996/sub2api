package service

import (
	"context"
	"encoding/json"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"go.uber.org/zap"
)

// bindOpenAIResponseRouting persists the account and, when available, the
// selected egress route for a Responses/WebSocket continuation. The helper is
// intentionally best effort: response delivery must not fail because a
// durable affinity marker could not be written.
func (s *OpenAIGatewayService) bindOpenAIResponseRouting(
	ctx context.Context,
	c *gin.Context,
	account *Account,
	responseID string,
	bindingID string,
	connID string,
) {
	if s == nil || account == nil || account.ID <= 0 {
		return
	}
	responseID = strings.TrimSpace(responseID)
	if responseID == "" {
		return
	}
	if t := currentCodexTurn(c); t != nil && account.IsOpenAIOAuth() {
		if t.receipt != nil {
			if t.owner == "" {
				return
			}
			responseID = t.routingID(responseID)
		} else if t.registered || !t.direct {
			return
		}
	}
	store := s.getOpenAIWSStateStore()
	if store == nil {
		return
	}
	ttl := s.openAIWSResponseStickyTTL()
	_ = bindOpenAIWSResponseRoutingPair(
		store,
		ctx,
		getOpenAIGroupIDFromContext(c),
		responseID,
		account.ID,
		strings.TrimSpace(bindingID),
		ttl,
	)
	if connID = strings.TrimSpace(connID); connID != "" {
		store.BindResponseConn(responseID, connID, ttl)
	}
}

// A registered relay's API-key turn keeps ordinary provider routing. Publish
// its caller-specific owner only when the provider returns a completed response.
func (s *OpenAIGatewayService) recordSharedAPIKeyCompletion(ctx context.Context, c *gin.Context, account *Account, event string, payload []byte) bool {
	if event != "response.completed" && event != "response.done" && event != "json" {
		return false
	}
	t := currentCodexTurn(c)
	if !t.signedSharedRelay() || account == nil || !account.IsOpenAIApiKey() {
		return false
	}
	// A request signature authenticates the current caller. A legacy parent
	// lacks that provenance, so its descendants cannot mint signed receipts.
	if t.previous != "" && t.apiKeyParent == nil {
		return false
	}
	response := gjson.GetBytes(payload, "response")
	if event == "json" {
		response = gjson.ParseBytes(payload)
	}
	id := response.Get("id").String()
	status := response.Get("status").String()
	if id == "" || len(id) > 512 || (status != "" && status != "completed") || response.Get("error").Type != gjson.Null {
		return false
	}
	store := s.codexState()
	if store == nil {
		return false
	}
	egress := codexEgressForAccount(account)
	receipt, err := json.Marshal(codexReceipt{Egress: &egress, AccountType: AccountTypeAPIKey, Owner: t.owner, Account: account.ID})
	if err == nil {
		durable, cancel := context.WithTimeout(context.WithoutCancel(ctx), openAIWSStateStoreRedisTimeout)
		defer cancel()
		err = store.CommitCodexState(durable, t.nodeKey(id), string(receipt), "", "", "", s.openAIWSResponseStickyTTL())
	}
	if err != nil {
		logger.FromContext(ctx).Warn("openai.shared_api_key_response_owner_write_failed", zap.Int64("account_id", account.ID), zap.Error(err))
	}
	return err == nil
}
