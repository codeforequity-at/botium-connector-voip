const CALL_SETUP = 'setup'
const CALL_CONNECTED = 'connected'
const CALL_TERMINAL = 'terminal'

const TERMINAL_REASONS = new Set([
  'peer_hangup',
  'worker_error',
  'ws_closed',
  'stop_requested',
  'setup_failed'
])

function mapDisconnectReason (reason) {
  if (reason === 'peer_hangup') return 'bot_hangup'
  if (reason === 'worker_error') return 'connector_disconnect'
  if (reason === 'ws_closed') return 'connector_disconnect'
  if (reason === 'stop_requested') return 'connector_disconnect'
  return 'connector_disconnect'
}

function createCallSessionState () {
  let phase = CALL_SETUP
  let terminalReason = null
  let terminalAtMs = null
  let terminalPromise = null
  let resolveTerminal = null

  const ensureTerminalPromise = () => {
    if (!terminalPromise) {
      terminalPromise = new Promise((resolve) => {
        resolveTerminal = resolve
      })
    }
    return terminalPromise
  }

  return {
    CALL_SETUP,
    CALL_CONNECTED,
    CALL_TERMINAL,
    markConnected () {
      if (phase === CALL_TERMINAL) return
      phase = CALL_CONNECTED
    },
    markTerminal (reason, detail = {}) {
      if (phase === CALL_TERMINAL) {
        return {
          alreadyTerminal: true,
          reason: terminalReason,
          disconnectReason: mapDisconnectReason(terminalReason)
        }
      }
      const normalized = TERMINAL_REASONS.has(reason) ? reason : 'worker_error'
      phase = CALL_TERMINAL
      terminalReason = normalized
      terminalAtMs = Date.now()
      const payload = {
        phase,
        reason: normalized,
        disconnectReason: mapDisconnectReason(normalized),
        atMs: terminalAtMs,
        ...detail
      }
      if (resolveTerminal) resolveTerminal(payload)
      return payload
    },
    isTerminal () {
      return phase === CALL_TERMINAL
    },
    getCallState () {
      return {
        phase,
        terminalReason,
        terminalAtMs,
        isTerminal: phase === CALL_TERMINAL
      }
    },
    whenTerminal () {
      if (phase === CALL_TERMINAL) {
        return Promise.resolve({
          phase: CALL_TERMINAL,
          reason: terminalReason,
          disconnectReason: mapDisconnectReason(terminalReason),
          atMs: terminalAtMs
        })
      }
      return ensureTerminalPromise()
    }
  }
}

module.exports = {
  createCallSessionState,
  mapDisconnectReason,
  CALL_SETUP,
  CALL_CONNECTED,
  CALL_TERMINAL
}