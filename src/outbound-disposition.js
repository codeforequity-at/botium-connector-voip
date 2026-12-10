function makeVoipOutboundError (code, message, extra = {}) {
  const err = new Error(message)
  err.voipOutboundDisposition = code
  if (code === 'stale_discarded' || code === 'superseded' || code === 'terminal_blocked') {
    err.bargeInDiscarded = true
    err.receiptStale = true
  }
  Object.assign(err, extra)
  return err
}

function makeStaleReplyError (detail = {}) {
  return makeVoipOutboundError(
    'stale_discarded',
    detail.message || 'Reply discarded before wire: newer bot turn committed during outbound gate',
    detail
  )
}

function makeSupersededError () {
  return makeVoipOutboundError('superseded', 'Outbound intent superseded by a newer reply')
}

function makeDuplicateSuppressedError () {
  const err = makeVoipOutboundError('duplicate_suppressed', 'Duplicate DTMF suppressed for the same prompt generation')
  err.voipDuplicateSuppressed = true
  err.bargeInDiscarded = true
  err.receiptStale = true
  return err
}

function makeTerminalBlockedError () {
  return makeVoipOutboundError('terminal_blocked', 'Call ended before outbound reply could be sent')
}

function makeStabilityExpiredError () {
  return makeStaleReplyError({
    message: 'Reply discarded: prompt did not reach stability before wire deadline',
    voipPromptStabilityExpired: true
  })
}

module.exports = {
  makeVoipOutboundError,
  makeStaleReplyError,
  makeSupersededError,
  makeDuplicateSuppressedError,
  makeTerminalBlockedError,
  makeStabilityExpiredError
}