package service

func isOpenAIQuotaOAuthAccount(a *Account) bool {
	return a != nil && a.IsOpenAIOAuth() && !a.IsShadow()
}

// Unmanaged follow-ups have no route swap to check the shared account
// state. A failure here never certifies delivery or authorizes a replay.
func (s *OpenAIGatewayService) checkUnmanagedWSAccount(account *Account) error {
	if !isOpenAIQuotaOAuthAccount(account) {
		return nil
	}
	state := s.peekOpenAIAccountRuntimeBlock(account)
	if state.blocked || state.localBlocked || state.cyberPending {
		return ErrOpenAIWSReconnectRejected
	}
	return nil
}
