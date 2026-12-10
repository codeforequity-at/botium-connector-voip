const { test } = require('node:test')
const assert = require('node:assert/strict')
const { createCallSessionState, mapDisconnectReason } = require('../src/call-session-state')

test('call session transitions setup connected terminal once', async () => {
  const session = createCallSessionState()
  assert.equal(session.getCallState().phase, 'setup')
  session.markConnected()
  assert.equal(session.getCallState().phase, 'connected')
  const t1 = session.markTerminal('peer_hangup')
  assert.equal(t1.disconnectReason, 'bot_hangup')
  assert.equal(session.isTerminal(), true)
  const t2 = session.markTerminal('worker_error')
  assert.equal(t2.alreadyTerminal, true)
  const waited = await session.whenTerminal()
  assert.equal(waited.reason, 'peer_hangup')
})

test('mapDisconnectReason maps worker errors to connector_disconnect', () => {
  assert.equal(mapDisconnectReason('worker_error'), 'connector_disconnect')
  assert.equal(mapDisconnectReason('peer_hangup'), 'bot_hangup')
})