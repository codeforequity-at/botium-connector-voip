const { test } = require('node:test')
const assert = require('node:assert/strict')
const { waitForOutboundAllowed } = require('../src/inbound/outbound-gate')

class FakeLane {
  constructor () {
    this._speechActive = false
    this._silentSince = Date.now()
    this._schedule = []
  }

  at (offsetMs, speechActive) {
    this._schedule.push({ offsetMs, speechActive })
    return this
  }

  start () {
    const t0 = Date.now()
    for (const { offsetMs, speechActive } of this._schedule) {
      setTimeout(() => {
        this._speechActive = speechActive
        if (!speechActive) this._silentSince = Date.now()
      }, offsetMs)
    }
    this._t0 = t0
  }

  get speechActive () {
    return this._speechActive
  }

  msSinceSpeechSilent () {
    if (this._speechActive) return 0
    return Date.now() - this._silentSince
  }

  blocksOutbound ({ hasSttPartials }) {
    if (hasSttPartials) return true
    return this._speechActive
  }
}

test('DTMF gate holds across inter-clause speech gaps then allows at inbound_quiet', async () => {
  const lane = new FakeLane()
    .at(0, true)
    .at(3500, false)
    .at(7500, true)
    .at(11000, false)
  lane.start()

  const gate = await waitForOutboundAllowed({
    inboundLane: lane,
    quietMs: 6000,
    softMaxWaitMs: 30000,
    hardMaxWaitMs: 30000,
    refuseWhenBlocked: true,
    pollMs: 40,
    hasRecentSttPartial: () => false
  })

  assert.equal(gate.allowed, true)
  assert.equal(gate.reason, 'inbound_quiet')
  assert.ok(gate.waitedMs >= 16000, `expected wait through gaps, got ${gate.waitedMs}ms`)
  assert.ok(lane.msSinceSpeechSilent() >= 6000)
})

test('DTMF gate suppresses when lane never reaches quiet window', async () => {
  const lane = {
    speechActive: true,
    msSinceSpeechSilent: () => 0,
    blocksOutbound: () => true
  }

  const gate = await waitForOutboundAllowed({
    inboundLane: lane,
    quietMs: 6000,
    softMaxWaitMs: 200,
    hardMaxWaitMs: 200,
    refuseWhenBlocked: true,
    pollMs: 25,
    hasRecentSttPartial: () => false
  })

  assert.equal(gate.allowed, false)
  assert.equal(gate.reason, 'blocked_at_deadline')
  assert.equal(gate.sttOrSpeechActive, true)
})