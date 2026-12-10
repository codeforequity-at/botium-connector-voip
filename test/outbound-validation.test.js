const { test } = require('node:test')
const assert = require('node:assert/strict')
const Module = require('node:module')

const originalLoad = Module._load
let BotiumConnectorVoip
try {
  Module._load = function (request, parent, isMain) {
    if (request === 'onnxruntime-node') return {}
    return originalLoad.call(this, request, parent, isMain)
  }
  BotiumConnectorVoip = require('../src/connector')
} finally {
  Module._load = originalLoad
}

const makeHarness = (overrides = {}) => {
  const h = Object.create(BotiumConnectorVoip.prototype)
  Object.assign(h, {
    sessionId: 'outbound-test',
    _botCommitGeneration: 1,
    _dtmfIntentToken: 0,
    _voiceIntentToken: 0,
    _lastWiredDtmf: null,
    _meTurnAudioOrdinal: null,
    _callSession: { isTerminal: () => false },
    ...overrides
  })
  return h
}

test('stale bot commit generation discards scripted reply without preWireCheck', async () => {
  const h = makeHarness({ _botCommitGeneration: 3 })
  const msg = { _botCommitSnap: 1 }
  await assert.rejects(
    () => h._runOutboundValidation({
      msg,
      inputType: 'dtmf',
      userSaysStartedAt: Date.now() - 100,
      holdDisposition: 'unchanged',
      isDtmfWire: true,
      digitsForDupCheck: '3'
    }),
    (err) => {
      assert.equal(err.voipOutboundDisposition, 'stale_discarded')
      return true
    }
  )
})

test('superseded DTMF intent never wires', async () => {
  const h = makeHarness({ _dtmfIntentToken: 2 })
  await assert.rejects(
    () => h._runOutboundValidation({
      msg: { _botCommitSnap: 1 },
      inputType: 'dtmf',
      userSaysStartedAt: Date.now(),
      intentModality: 'dtmf',
      intentToken: 1,
      isDtmfWire: true,
      digitsForDupCheck: '3'
    }),
    (err) => err.voipOutboundDisposition === 'superseded'
  )
})

test('duplicate DTMF for same generation is suppressed', async () => {
  const h = makeHarness({
    _lastWiredDtmf: { digits: '3', generation: 1 },
    _botCommitGeneration: 1,
    _dtmfIntentToken: 1
  })
  await assert.rejects(
    () => h._runOutboundValidation({
      msg: { _botCommitSnap: 1 },
      inputType: 'dtmf',
      userSaysStartedAt: Date.now(),
      intentModality: 'dtmf',
      intentToken: 1,
      isDtmfWire: true,
      digitsForDupCheck: '3'
    }),
    (err) => err.voipOutboundDisposition === 'duplicate_suppressed'
  )
})

test('same digits after generation bump may wire again', async () => {
  const h = makeHarness({
    _lastWiredDtmf: { digits: '3', generation: 1 },
    _botCommitGeneration: 2,
    _dtmfIntentToken: 1
  })
  await h._runOutboundValidation({
    msg: { _botCommitSnap: 2 },
    inputType: 'dtmf',
    userSaysStartedAt: Date.now(),
    intentModality: 'dtmf',
    intentToken: 1,
    isDtmfWire: true,
    digitsForDupCheck: '3'
  })
})

test('releaseHeldInboundOnWire publishes held bot lines instead of dropping', () => {
  const published = []
  const h = makeHarness()
  h.queueBotSays = (m) => published.push(m.messageText)
  h._inboundHeldForGate = [
    { messageText: 'press 3' },
    { messageText: 'press 5' }
  ]
  const count = h._releaseHeldInboundOnWire()
  assert.equal(count, 2)
  assert.deepEqual(published, ['press 3', 'press 5'])
  assert.equal(h._inboundHeldForGate.length, 0)
})

test('finishUserSaysOnCallEnded resolves without throwing', async () => {
  const h = makeHarness({
    _callSession: { isTerminal: () => true }
  })
  const msg = {}
  await new Promise((resolve, reject) => {
    h._finishUserSaysOnCallEnded(resolve, { meTurnIndex: 2, trigger: 'test', msg })
    setTimeout(() => reject(new Error('should resolve sync')), 20)
  })
  assert.equal(msg.voipAgent.skippedCallEnded, true)
  assert.equal(msg.voipAgent.suppressionReason, 'call_ended')
})

test('terminal call blocks outbound validation', async () => {
  const h = makeHarness({
    _callSession: { isTerminal: () => true }
  })
  await assert.rejects(
    () => h._runOutboundValidation({
      msg: { _botCommitSnap: 0 },
      inputType: 'text',
      userSaysStartedAt: Date.now()
    }),
    (err) => err.voipOutboundDisposition === 'terminal_blocked'
  )
})

test('preWireCheck stale verdict discards before wire', async () => {
  const h = makeHarness({ _botCommitGeneration: 1 })
  const err = new Error('fold')
  err.bargeInDiscarded = true
  const msg = {
    _botCommitSnap: 1,
    preWireCheck: async () => ({ stale: true, error: err })
  }
  await assert.rejects(
    () => h._runOutboundValidation({
      msg,
      inputType: 'dtmf',
      userSaysStartedAt: Date.now(),
      holdDisposition: 'unchanged',
      isDtmfWire: true,
      digitsForDupCheck: '1'
    }),
    (e) => e === err
  )
})