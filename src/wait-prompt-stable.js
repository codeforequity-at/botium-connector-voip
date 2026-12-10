const sleep = (ms) => new Promise(resolve => setTimeout(resolve, ms))

/**
 * Wait until inbound prompt assembly looks stable for DTMF (no new STT final, no VAD speech).
 */
async function waitForPromptStable ({
  stableMs,
  deadlineMs,
  pollMs = 40,
  getSnapshot,
  shouldAbort = () => false
}) {
  const stable = Math.max(0, Number(stableMs) || 0)
  if (stable <= 0) {
    return { waitedMs: 0, stable: true, reason: 'disabled' }
  }
  const start = Date.now()
  const deadline = start + Math.max(stable, Number(deadlineMs) || stable)

  while (Date.now() < deadline) {
    if (shouldAbort()) {
      return { waitedMs: Date.now() - start, stable: false, reason: 'aborted' }
    }
    const snap = typeof getSnapshot === 'function' ? getSnapshot() : null
    if (snap && snap.callTerminal) {
      return { waitedMs: Date.now() - start, stable: false, reason: 'terminal' }
    }
    const assembly = snap && snap.assemblyState
    const sinceCommit = snap && Number.isFinite(snap.msSinceLastCommit) ? snap.msSinceLastCommit : null
    const sinceFinal = snap && Number.isFinite(snap.msSinceLastSttFinal) ? snap.msSinceLastSttFinal : null
    const vadActive = !!(snap && snap.vadSpeechActive)
    const assemblyOk = assembly === 'committed' || assembly === 'soft_ended'
    const quietOk = !vadActive &&
      (sinceFinal == null || sinceFinal >= stable) &&
      (sinceCommit == null || sinceCommit >= stable)
    if (assemblyOk && quietOk) {
      return { waitedMs: Date.now() - start, stable: true, reason: 'stable' }
    }
    await sleep(pollMs)
  }
  return { waitedMs: Date.now() - start, stable: false, reason: 'deadline' }
}

module.exports = { waitForPromptStable }