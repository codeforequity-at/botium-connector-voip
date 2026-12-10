const sleep = (ms) => new Promise(resolve => setTimeout(resolve, ms))

/**
 * Wait until inbound speech (and optional STT partials) allow agent playout.
 * softMaxWaitMs: reply-budget wire reserve (may be ~800ms). hardMaxWaitMs: absolute
 * ceiling (VOIP_OUTBOUND_GATE_MAX_WAIT_MS) while STT partials or TEN VAD speech block.
 */
function resolveMaxMs (primary, fallback, defaultMs) {
  if (Number.isFinite(primary)) return Math.max(0, primary)
  if (Number.isFinite(fallback)) return Math.max(0, fallback)
  return defaultMs
}

async function waitForOutboundAllowed ({
  inboundLane,
  sceneClassifier,
  quietMs,
  softMaxWaitMs,
  hardMaxWaitMs,
  maxWaitMs,
  pollMs = 50,
  hasRecentSttPartial = () => false,
  refuseWhenBlocked = false,
  shouldAbort = () => false
}) {
  const quiet = Math.max(0, Number(quietMs) || 430)
  const soft = Math.max(quiet, resolveMaxMs(softMaxWaitMs, maxWaitMs, 5000))
  const hard = Math.max(soft, resolveMaxMs(hardMaxWaitMs, maxWaitMs, soft))
  const start = Date.now()
  const hardDeadline = start + hard

  const isBlocked = () => {
    if (!inboundLane) return false
    const musicDominant = sceneClassifier && sceneClassifier.isMusicDominant
      ? sceneClassifier.isMusicDominant()
      : false
    return inboundLane.blocksOutbound({
      musicDominant,
      hasSttPartials: hasRecentSttPartial()
    })
  }

  while (Date.now() < hardDeadline) {
    if (shouldAbort()) {
      return { waitedMs: Date.now() - start, allowed: false, reason: 'aborted', sttOrSpeechActive: isBlocked() }
    }
    if (!inboundLane) {
      return { waitedMs: Date.now() - start, allowed: true, reason: 'no_lane' }
    }
    const blocked = isBlocked()
    if (!blocked && inboundLane.msSinceSpeechSilent() >= quiet) {
      return { waitedMs: Date.now() - start, allowed: true, reason: 'inbound_quiet' }
    }
    await sleep(pollMs)
  }

  const sttOrSpeechActive = isBlocked()
  if (refuseWhenBlocked && sttOrSpeechActive) {
    return {
      waitedMs: Date.now() - start,
      allowed: false,
      reason: 'blocked_at_deadline',
      sttOrSpeechActive: true
    }
  }
  return {
    waitedMs: Date.now() - start,
    allowed: true,
    reason: 'max_wait',
    ...(sttOrSpeechActive ? { sttOrSpeechActive: true } : {})
  }
}

/**
 * Bot turns committed while a reply is held for the outbound gate.
 */
function gateHoldDisposition (gate) {
  if (!gate || typeof gate.allowed !== 'boolean') return 'unchanged'
  return gate.allowed ? 'absorb' : 'publish'
}

module.exports = { waitForOutboundAllowed, gateHoldDisposition }