const { test } = require('node:test')
const assert = require('node:assert/strict')
const { waitForPromptStable } = require('../src/wait-prompt-stable')

test('waitForPromptStable succeeds when committed and quiet for stableMs', async () => {
  const t0 = Date.now()
  let snap = {
    assemblyState: 'committed',
    msSinceLastCommit: 0,
    msSinceLastSttFinal: 0,
    vadSpeechActive: false
  }
  const tick = setInterval(() => {
    const elapsed = Date.now() - t0
    snap = {
      ...snap,
      msSinceLastCommit: elapsed,
      msSinceLastSttFinal: elapsed
    }
  }, 20)
  try {
    const result = await waitForPromptStable({
      stableMs: 80,
      deadlineMs: 500,
      pollMs: 15,
      getSnapshot: () => snap
    })
    assert.equal(result.stable, true)
    assert.equal(result.reason, 'stable')
  } finally {
    clearInterval(tick)
  }
})

test('waitForPromptStable times out while VAD speech stays active', async () => {
  const result = await waitForPromptStable({
    stableMs: 200,
    deadlineMs: 120,
    pollMs: 20,
    getSnapshot: () => ({
      assemblyState: 'committed',
      msSinceLastCommit: 500,
      msSinceLastSttFinal: 500,
      vadSpeechActive: true
    })
  })
  assert.equal(result.stable, false)
  assert.equal(result.reason, 'deadline')
})

test('waitForPromptStable disabled when stableMs is zero', async () => {
  const result = await waitForPromptStable({
    stableMs: 0,
    getSnapshot: () => ({ assemblyState: 'open', vadSpeechActive: true })
  })
  assert.equal(result.reason, 'disabled')
  assert.equal(result.stable, true)
})