// Codex uses the same stream budget after falling back to SSE. Keep one
// reconnect for transient failures on either transport.
export const CODEX_WS_TRANSPORT = `supports_websockets = true
stream_max_retries = 1`
