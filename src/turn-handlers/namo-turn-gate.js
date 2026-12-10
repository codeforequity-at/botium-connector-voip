const { computeMaxWaitRemainingMs } = require('../reply-budget')
const DIGIT_ONLY_RE = /^[\d\s.,#-]+$/
const READBACK_PREFIX_RE = /^(?:to confirm|confirming)\s+[\d\s.,#-]+$/i

function isIncompleteReadbackChunk (lastText, joinedText) {
  const last = String(lastText || '').trim()
  const joined = String(joinedText || '').trim()
  if (!last) return false
  if (/\?\s*$/.test(joined)) return false
  if (DIGIT_ONLY_RE.test(last)) return true
  if (READBACK_PREFIX_RE.test(last)) return true
  return false
}
const TURN_BUFFERING = 'buffering'
const TURN_SOFT_ENDED = 'soft_ended'
const DEFAULT_MEDIAN_GAP_MS = 400
const MAX_GAP_SAMPLES = 12
const HANDLING_EOU = 'EOU'
const QUESTION_FRAGMENT_DENY_RE = /^how can i\??$/i

const numberCapability = (caps, name, fallback, { min = 0, max = Number.MAX_SAFE_INTEGER } = {}) => {
  const parsed = Number(caps[name])
  return Number.isFinite(parsed) && parsed >= min && parsed <= max ? parsed : fallback
}

const booleanCapability = (caps, name, fallback = false) => {
  const value = caps[name]
  if (value === true || value === 1) return true
  if (value === false || value === 0) return false
  if (typeof value === 'string') {
    const normalized = value.trim().toLowerCase()
    if (normalized === 'true' || normalized === '1' || normalized === 'yes') return true
    if (normalized === 'false' || normalized === '0' || normalized === 'no') return false
  }
  return fallback
}

const sourceDataParts = message => {
  if (!message || message.sourceData == null) return []
  return Array.isArray(message.sourceData) ? message.sourceData : [message.sourceData]
}

class NamoTurnGate {
  constructor ({
    caps,
    Capabilities,
    detector,
    getMessages,
    commitFlush,
    getVadSpeechActive,
    getVadEnabled,
    getLastVadSpeechEndAt,
    setLastVadSpeechEndAt,
    getSpeechEndAtMs,
    getReplyConnectorDeadlineAtMs,
    getSmartTurnAudio,
    smartTurnDetector,
    eventEmitter,
    sessionId,
    _info,
    onInferenceError
  }) {
    this.caps = caps
    this.Capabilities = Capabilities
    this.detector = detector
    this._getMessages = getMessages
    this._commitFlush = commitFlush
    this._getVadSpeechActive = getVadSpeechActive
    this._getVadEnabled = getVadEnabled
    this._getLastVadSpeechEndAt = getLastVadSpeechEndAt
    this._setLastVadSpeechEndAt = setLastVadSpeechEndAt
    this._getSpeechEndAtMs = getSpeechEndAtMs || (() => null)
    this._getReplyConnectorDeadlineAtMs = getReplyConnectorDeadlineAtMs || (() => null)
    this._getSmartTurnAudio = getSmartTurnAudio || (() => null)
    this.smartTurnDetector = smartTurnDetector || null
    this.smartTurnThreshold = numberCapability(caps, Capabilities.VOIP_SMART_TURN_THRESHOLD, 0.5, { min: 0, max: 1 })
    this.smartTurnEnabled = booleanCapability(caps, Capabilities.VOIP_SMART_TURN_ENABLE, true) &&
      !!this.smartTurnDetector
    this._turnJoinActive = false
    this._smartTurnInitPromise = null
    this.eventEmitter = eventEmitter
    this.sessionId = sessionId
    this._info = _info
    this._onInferenceError = onInferenceError

    this.threshold = numberCapability(caps, Capabilities.VOIP_NAMO_EOU_THRESHOLD, 0.85, { min: 0, max: 1 })
    this.minWaitMs = numberCapability(caps, Capabilities.VOIP_NAMO_MIN_WAIT_MS, 250, { min: 0 })
    this.maxWaitMs = numberCapability(caps, Capabilities.VOIP_NAMO_MAX_WAIT_MS, 8000, { min: 1 })
    this.questionFlushMs = numberCapability(caps, Capabilities.VOIP_NAMO_QUESTION_FLUSH_MS, 2000, { min: 0 })
    this.emitStableMs = numberCapability(caps, Capabilities.VOIP_NAMO_EMIT_STABLE_MS, 600, { min: 0 })
    this.gapOutlierFactor = numberCapability(caps, Capabilities.VOIP_NAMO_GAP_OUTLIER_FACTOR, 2.5, { min: 1 })
    this.reopenMs = numberCapability(caps, Capabilities.VOIP_NAMO_REOPEN_MS, 800, { min: 0 })
    this.reopenFastMs = numberCapability(caps, Capabilities.VOIP_NAMO_REOPEN_FAST_MS, 250, { min: 0 })
    this.reopenFastEou = numberCapability(caps, Capabilities.VOIP_NAMO_REOPEN_FAST_EOU, 0.99, { min: 0, max: 1 })
    this.reopenAdaptiveEnable = booleanCapability(caps, Capabilities.VOIP_NAMO_REOPEN_ADAPTIVE_ENABLE, true)
    this.reopenAdaptiveFactor = numberCapability(caps, Capabilities.VOIP_NAMO_REOPEN_ADAPTIVE_FACTOR, 0.75, { min: 0.1, max: 1 })
    this.reopenAdaptiveMinSamples = numberCapability(caps, Capabilities.VOIP_NAMO_REOPEN_ADAPTIVE_MIN_SAMPLES, 2, { min: 1, max: MAX_GAP_SAMPLES })
    this.questionMinChars = numberCapability(caps, Capabilities.VOIP_NAMO_QUESTION_MIN_CHARS, 28, { min: 0 })
    this.minSegmentChars = numberCapability(caps, Capabilities.VOIP_NAMO_MIN_SEGMENT_CHARS, 12, { min: 0 })
    this.maxWaitVadExtensionMs = numberCapability(caps, Capabilities.VOIP_NAMO_MAX_WAIT_VAD_EXTENSION_MS, 1500, { min: 0 })
    this.joinedQuestionFlushEnable = booleanCapability(caps, Capabilities.VOIP_NAMO_JOINED_QUESTION_FLUSH_ENABLE, true)
    this.joinedQuestionMinConfidence = numberCapability(caps, Capabilities.VOIP_NAMO_JOINED_QUESTION_FLUSH_MIN_CONFIDENCE, 0.85, { min: 0, max: 1 })
    this.joinedQuestionMaxChunks = numberCapability(caps, Capabilities.VOIP_NAMO_JOINED_QUESTION_MAX_CHUNKS, 2, { min: 2, max: 8 })
    this.dtmfEchoMs = numberCapability(caps, Capabilities.VOIP_NAMO_DTMF_ECHO_MS, 600, { min: 0 })
    this.shortSegmentMergeMs = numberCapability(caps, Capabilities.VOIP_NAMO_VAD_SHORT_SEGMENT_MERGE_MS, 250, { min: 0 })
    this.delimiter = caps[Capabilities.VOIP_STT_MESSAGE_HANDLING_DELIMITER] || '. '
    this.vadEnabled = booleanCapability(caps, Capabilities.VOIP_NAMO_VAD_ENABLE, true)

    this.pendingStartedAt = null
    this.candidateVersion = 0
    this._failed = false
    this.decisionTimer = null
    this.maxWaitTimer = null
    this.questionFlushTimer = null
    this.emitStableTimer = null
    this.emitStableVersion = 0
    this.reopenTimer = null
    this.finalGaps = []
    this.speechTimelineGaps = []
    this._lastSpeechEndSec = null
    this.lastFinalAt = null
    this.lastCommittedAt = null
    this.lastAgentDtmfAt = null
    this.turnId = 1
    this.revision = 0
    this.turnState = null
    this.decisionChain = Promise.resolve()
    this.pendingVadFlush = false
    this.pendingVadResult = null
    this.pendingVadReason = null
    this.emitStableSatisfiedAt = null
    this.lastDecisionComplete = false
    this.lastEouProbability = null
    this.maxWaitExtended = false
  }

  get _messages () { return this._getMessages() || [] }

  get turnJoinActive () {
    return !!(this.turnState || this.timersActive)
  }

  _syncTurnJoinActive () {
    const active = this.turnJoinActive
    if (active === this._turnJoinActive) return
    this._turnJoinActive = active
    if (!this.eventEmitter) return
    try {
      this.eventEmitter.emit('voip.turnJoinActive', {
        sessionId: this.sessionId,
        active,
        turnState: this.turnState,
        bufferedChunks: this._messages.length
      })
    } catch (_) {}
  }

  _smartTurnSkippableReason (reason) {
    const r = String(reason || '')
    return r === 'force_flush' || r === 'namo_failed'
  }

  async _awaitSmartTurnReady () {
    if (!this.smartTurnEnabled || !this._smartTurnInitPromise) return true
    try {
      await this._smartTurnInitPromise
    } catch (_) {
      /* disable handled in init().catch */
    }
    return !!(this.smartTurnDetector && this.smartTurnEnabled)
  }

  async _guardSmartTurnThenFlush (reason, result) {
    if (this._failed || !this._messages.length) return
    if (this._smartTurnSkippableReason(reason) || !this.smartTurnEnabled) {
      this._flushPending(reason, result)
      return
    }
    const smartTurnReady = await this._awaitSmartTurnReady()
    if (!smartTurnReady) {
      this._flushPending(reason, result)
      return
    }
    const audio = this._getSmartTurnAudio()
    if (!audio || audio.length === 0) {
      this._flushPending(reason, result)
      return
    }
    try {
      const prediction = await this.smartTurnDetector.predict(audio)
      const complete = Number(prediction.probability) >= this.smartTurnThreshold
      this._info('smart_turn_commit_check', {
        sessionId: this.sessionId,
        reason,
        probability: Number(prediction.probability.toFixed(6)),
        threshold: this.smartTurnThreshold,
        complete,
        inferenceMs: prediction.inferenceMs,
        skipped: prediction.skipped || null,
        bufferedChunks: this._messages.length
      })
      if (complete) {
        this._flushPending(reason, result)
        return
      }
      this._info('smart_turn_hold_commit', {
        sessionId: this.sessionId,
        reason,
        probability: Number(prediction.probability.toFixed(6)),
        threshold: this.smartTurnThreshold,
        bufferedChunks: this._messages.length,
        turnState: this.turnState
      })
      if (this.turnState === TURN_SOFT_ENDED) {
        this._reopenTurn('smart_turn_incomplete')
      } else if (!this.turnState) {
        this._openTurnIfNeeded()
      } else {
        this.turnState = TURN_BUFFERING
      }
      this.pendingVadFlush = false
      this.pendingVadResult = result || this.pendingVadResult
      this.pendingVadReason = reason
      this._startMaxWaitClockIfNeeded('smart_turn_hold')
      this._scheduleDecision()
      this._syncTurnJoinActive()
    } catch (err) {
      this._info('smart_turn_commit_check_error', {
        sessionId: this.sessionId,
        error: err && err.message
      })
      this._flushPending(reason, result)
    }
  }

  _enqueueFlush (reason, result) {
    this.decisionChain = this.decisionChain
      .then(() => this._guardSmartTurnThenFlush(reason, result))
      .catch(err => this._handleInferenceError(err))
  }

  _shouldDeferMaxWaitClock () {
    if (this.pendingStartedAt != null) return false
    if (this._messages.length !== 1) return false
    const last = this._lastSegmentText()
    if (!last || last.length >= this.minSegmentChars) return false
    if (/\?\s*$/.test(last)) return false
    return true
  }

  _maxWaitAnchorMs () {
    const speechEndAt = this._getSpeechEndAtMs()
    return Number.isFinite(speechEndAt) ? speechEndAt : Date.now()
  }

  _reanchorMaxWaitClock (reason) {
    if (this.pendingStartedAt == null || !this._messages.length) return
    const speechEndAt = this._getSpeechEndAtMs()
    if (!Number.isFinite(speechEndAt) || speechEndAt <= this.pendingStartedAt) return
    this.pendingStartedAt = speechEndAt
    this._info('namo_max_wait_reanchor', {
      sessionId: this.sessionId,
      reason,
      speechEndAtMs: speechEndAt,
      bufferedChunks: this._messages.length
    })
    this._armMaxWaitTimer(reason)
  }

  _startMaxWaitClockIfNeeded (reason) {
    if (this.pendingStartedAt != null) return
    if (!this._messages.length) return
    this.pendingStartedAt = this._maxWaitAnchorMs()
    this.maxWaitExtended = false
    this._armMaxWaitTimer(reason)
  }

  _getEffectiveReplyDeadlineAtMs () {
    if (this._hasPacedDeliveryRhythm() &&
        (this._messages.length === 1 || this.turnState === TURN_SOFT_ENDED)) {
      return null
    }
    return this._getReplyConnectorDeadlineAtMs()
  }

  _maxWaitRemainingMs () {
    if (this.pendingStartedAt == null) return null
    const { remainingMs } = computeMaxWaitRemainingMs({
      anchorMs: this.pendingStartedAt,
      maxWaitMs: this.maxWaitMs,
      maxWaitExtended: this.maxWaitExtended,
      vadExtensionMs: this.maxWaitVadExtensionMs,
      deadlineAtMs: this._getEffectiveReplyDeadlineAtMs(),
      now: Date.now()
    })
    return remainingMs
  }

  _segmentSpeechEndSec (message) {
    if (!message) return null
    for (const sd of sourceDataParts(message)) {
      if (!sd) continue
      const raw = (sd.data && sd.data.speechEndSec) != null ? sd.data.speechEndSec : sd.speechEndSec
      const v = Number(raw)
      if (Number.isFinite(v)) return v
    }
    return null
  }

  _recordSpeechTimelineGap () {
    const last = this._messages[this._messages.length - 1]
    const end = this._segmentSpeechEndSec(last)
    if (!Number.isFinite(end)) return
    if (this._lastSpeechEndSec != null) {
      const gapMs = Math.round((end - this._lastSpeechEndSec) * 1000)
      if (gapMs > 0 && gapMs < 120000) {
        this.speechTimelineGaps.push(gapMs)
        if (this.speechTimelineGaps.length > MAX_GAP_SAMPLES) {
          this.speechTimelineGaps.shift()
        }
      }
    }
    this._lastSpeechEndSec = end
  }

  _medianSpeechGapMs () {
    if (!this.speechTimelineGaps.length) return DEFAULT_MEDIAN_GAP_MS
    const sorted = [...this.speechTimelineGaps].sort((a, b) => a - b)
    const mid = Math.floor(sorted.length / 2)
    return sorted.length % 2 === 0
      ? (sorted[mid - 1] + sorted[mid]) / 2
      : sorted[mid]
  }

  _pacedDeliveryMedianMs () {
    const wallMed = this.finalGaps.length >= this.reopenAdaptiveMinSamples
      ? this._medianGapMs()
      : 0
    const speechMed = this.speechTimelineGaps.length >= this.reopenAdaptiveMinSamples
      ? this._medianSpeechGapMs()
      : 0
    return Math.max(wallMed, speechMed)
  }

  _hasPacedDeliveryRhythm () {
    if (!this.reopenAdaptiveEnable) return false
    const med = this._pacedDeliveryMedianMs()
    if (med <= this.reopenFastMs * 2) return false
    const samples = Math.max(this.finalGaps.length, this.speechTimelineGaps.length)
    return samples >= this.reopenAdaptiveMinSamples
  }

  _shouldDeferPacedReopenCommit () {
    if (!this.reopenAdaptiveEnable) return false
    if (this._messages.length !== 1) return false
    return this._hasPacedDeliveryRhythm()
  }

  _applyAdaptiveReopenFloor (baseDelay, median) {
    if (!this.reopenAdaptiveEnable) return baseDelay
    if (this.finalGaps.length < this.reopenAdaptiveMinSamples &&
        this.speechTimelineGaps.length < this.reopenAdaptiveMinSamples) {
      return baseDelay
    }
    if (this._messages.length !== 1) return baseDelay
    const med = median ?? this._pacedDeliveryMedianMs()
    if (med <= baseDelay) return baseDelay
    const rhythm = Math.round(med * this.reopenAdaptiveFactor)
    let delay = Math.max(baseDelay, rhythm)
    delay = Math.min(delay, this.maxWaitMs)
    if (delay > baseDelay) {
      this._info('namo_reopen_delay_adaptive', {
        sessionId: this.sessionId,
        baseDelay,
        delay,
        medianGapMs: Number(med.toFixed(1)),
        factor: this.reopenAdaptiveFactor
      })
    }
    return delay
  }

  _resolveReopenDelay (result) {
    const hasRhythm = this._hasPacedDeliveryRhythm()
    const median = hasRhythm ? this._pacedDeliveryMedianMs() : null
    let base = this.reopenMs
    const eou = result && result.eouProbability
    if (Number.isFinite(eou) && eou >= this.reopenFastEou && !this._shouldHoldForVad()) {
      base = Math.min(this.reopenMs, this.reopenFastMs)
      // Paced IVR menus: inter-final gaps are much longer than fast reopen — wait
      // toward the observed rhythm so the next vad/stt chunk can reopen instead.
      if (median != null && median > base * 2) {
        base = this.reopenMs
      }
    }
    return this._applyAdaptiveReopenFloor(base, median)
  }

  _shouldSkipReopenAfterEmitStable (_result) {
    // Emit-stable only means this sentence has sat still. A high end-of-utterance
    // score means the sentence is finished ("press 1."), not that an IVR menu is
    // finished. Skipping reopen here committed each option before the next one
    // started (~0.7s later). Always keep the reopen window.
    return false
  }

  noteAgentDtmf () {
    this.lastAgentDtmfAt = Date.now()
    this._info('namo_agent_dtmf', { sessionId: this.sessionId, echoWindowMs: this.dtmfEchoMs })
  }

  shouldSuppressSttText (text) {
    if (this.dtmfEchoMs <= 0 || this.lastAgentDtmfAt == null) return false
    if (Date.now() - this.lastAgentDtmfAt >= this.dtmfEchoMs) return false
    const trimmed = String(text || '').trim()
    return trimmed.length > 0 && DIGIT_ONLY_RE.test(trimmed)
  }

  onVadSpeechStart () {
    this._info('namo_vad_speech_start', {
      sessionId: this.sessionId,
      bufferedChunks: this._messages.length,
      turnState: this.turnState,
      pendingVadFlush: this.pendingVadFlush
    })
    this._clearEmitStableTimer()
    if (!this._messages.length) return
    if (this.turnState === TURN_SOFT_ENDED) {
      this._reopenTurn('vad_speech_start')
      return
    }
    this._clearQuestionFlushTimer()
    this._clearReopenTimer()
    this._startMaxWaitClockIfNeeded('vad_speech_start')
  }

  onVadSpeechEnd () {
    const now = Date.now()
    const previousEndAt = this._getLastVadSpeechEndAt()
    this._setLastVadSpeechEndAt(now)
    this._info('namo_vad_speech_end', {
      sessionId: this.sessionId,
      bufferedChunks: this._messages.length,
      turnState: this.turnState,
      pendingVadFlush: this.pendingVadFlush
    })
    if (
      this._messages.length &&
      this.turnState &&
      this.shortSegmentMergeMs > 0 &&
      previousEndAt != null &&
      now - previousEndAt < this.shortSegmentMergeMs
    ) {
      this._reopenTurn('vad_short_segment_merge')
      return
    }
    if (this.pendingVadFlush) {
      const result = this.pendingVadResult
      const reason = this.pendingVadReason || 'model_complete_vad'
      this.pendingVadFlush = false
      this._softEndTurn(reason, result)
      return
    }
    if (this._messages.length) {
      this._startMaxWaitClockIfNeeded('vad_speech_end')
      this._armEmitStableTimer()
      this.decisionChain = this.decisionChain
        .then(() => this._scheduleDecision())
        .catch(err => this._onInferenceError(err))
    }
  }

  onSpeechResumed () {
    if (this.turnState === TURN_SOFT_ENDED && this._messages.length) {
      this._reopenTurn('speech_resumed')
    }
  }

  onFinalBuffered () {
    if (this._failed) return
    const gapMs = this._recordFinalGap()
    this._recordSpeechTimelineGap()
    if (this.turnState === TURN_SOFT_ENDED) this._reopenTurn('stt_final')
    this._maybeSplitOnOutlierGap(gapMs)
    this._openTurnIfNeeded()
    this.candidateVersion++
    if (this._shouldDeferMaxWaitClock()) {
      this._info('namo_max_wait_deferred', {
        sessionId: this.sessionId,
        bufferedChunks: this._messages.length,
        preview: this._lastSegmentText().substring(0, 80),
        minSegmentChars: this.minSegmentChars
      })
    } else {
      this._startMaxWaitClockIfNeeded('stt_final')
    }
    this._reanchorMaxWaitClock('stt_final')
    const text = this._joinedText()
    this._info('namo_candidate_received', {
      sessionId: this.sessionId,
      candidateVersion: this.candidateVersion,
      turnId: this.turnId,
      revision: this.revision,
      turnState: this.turnState,
      bufferedChunks: this._messages.length,
      textLength: text.length,
      ...(gapMs != null ? { gapMs, medianGapMs: Number(this._medianGapMs().toFixed(1)) } : {}),
      preview: text.substring(0, 160)
    })
    this._clearEmitStableTimer()
    this._scheduleDecision()
    this._armQuestionFlushTimer()
    const joinedText = this._joinedText()
    const lastSegmentText = this._lastSegmentText()
    if (this._shouldFlushJoinedQuestionStt(joinedText, lastSegmentText)) {
      this.decisionChain = this.decisionChain
        .then(() => this._tryCohesionEmit(Date.now()))
        .catch(err => this._handleInferenceError(err))
    } else {
      this._armEmitStableTimer()
    }
    this._syncTurnJoinActive()
  }

  forceFlush (reason) {
    this._flushPending(reason || 'force_flush', null)
  }

  clearTimers () {
    this._clearDecisionTimer()
    this._clearMaxWaitTimer()
    this._clearQuestionFlushTimer()
    this._clearEmitStableTimer()
    this._clearReopenTimer()
  }

  reset () {
    this.clearTimers()
    this.candidateVersion++
    this.turnState = null
    this.pendingVadFlush = false
    this.pendingVadResult = null
    this.pendingVadReason = null
    this.emitStableSatisfiedAt = null
    this.lastDecisionComplete = false
    this.lastEouProbability = null
    this.maxWaitExtended = false
    this.pendingStartedAt = null
    this._syncTurnJoinActive()
  }

  /** Terminal failure: invalidate in-flight predicts and block further commits. */
  failClosed () {
    this._failed = true
    this.clearTimers()
    this.candidateVersion++
    this.decisionChain = Promise.resolve()
    this.turnState = null
    this.pendingVadFlush = false
    this.pendingVadResult = null
    this.pendingVadReason = null
    this.emitStableSatisfiedAt = null
    this.lastDecisionComplete = false
    this.lastEouProbability = null
    this.maxWaitExtended = false
    this.pendingStartedAt = null
    this._syncTurnJoinActive()
  }

  get timersActive () {
    return !!(this.decisionTimer || this.maxWaitTimer || this.questionFlushTimer || this.emitStableTimer || this.reopenTimer)
  }

  _openTurnIfNeeded () {
    if (this.turnState) return
    this.turnState = TURN_BUFFERING
    this.revision = 0
    this._syncTurnJoinActive()
  }

  _reopenTurn (reason) {
    if (!this._messages.length) return
    this.revision += 1
    this.turnState = TURN_BUFFERING
    this.pendingVadFlush = false
    this._clearReopenTimer()
    this._clearEmitStableTimer()
    this._clearQuestionFlushTimer()
    this.emitStableSatisfiedAt = null
    this._info('namo_turn_reopen', {
      reason,
      turnId: this.turnId,
      revision: this.revision,
      bufferedChunks: this._messages.length
    })
    if (this.pendingStartedAt != null) {
      this._armMaxWaitTimer()
    }
    this._syncTurnJoinActive()
  }

  _softEndTurn (reason, result) {
    if (!this._messages.length) return
    if (!this._vadGateActive()) {
      this._enqueueFlush(reason, result)
      return
    }
    if (this.turnState === TURN_SOFT_ENDED) {
      if (!this.reopenTimer) this._armReopenTimer()
      return
    }
    this.turnState = TURN_SOFT_ENDED
    this.pendingVadFlush = false
    this.pendingVadResult = result || this.pendingVadResult
    this.pendingVadReason = reason
    this._info('namo_turn_soft_end', {
      reason,
      turnId: this.turnId,
      revision: this.revision,
      reopenMs: this.reopenMs,
      bufferedChunks: this._messages.length
    })
    this._armReopenTimer()
    this._syncTurnJoinActive()
  }

  _vadGateActive () {
    return this.vadEnabled && this._getVadEnabled()
  }

  _shouldHoldForVad () {
    return this._vadGateActive() && this._getVadSpeechActive()
  }

  _requestSemanticFlush (reason, result) {
    if (this._shouldHoldForVad()) {
      this.pendingVadFlush = true
      this.pendingVadResult = result
      this.pendingVadReason = reason === 'model_complete' ? 'model_complete_vad' : reason
      this.turnState = TURN_BUFFERING
      this._info('namo_vad_hold', {
        reason,
        bufferedChunks: this._messages.length,
        vadSpeechActive: true
      })
      return
    }
    if (this._vadGateActive()) {
      this._softEndTurn(reason === 'model_complete' ? 'model_complete' : reason, result)
      return
    }
    this._enqueueFlush(reason, result)
  }

  _clearDecisionTimer () {
    if (this.decisionTimer) {
      clearTimeout(this.decisionTimer)
      this.decisionTimer = null
    }
  }

  _clearMaxWaitTimer () {
    if (this.maxWaitTimer) {
      clearTimeout(this.maxWaitTimer)
      this.maxWaitTimer = null
    }
  }

  _clearQuestionFlushTimer () {
    if (this.questionFlushTimer) {
      clearTimeout(this.questionFlushTimer)
      this.questionFlushTimer = null
    }
  }

  _clearEmitStableTimer () {
    if (this.emitStableTimer) {
      clearTimeout(this.emitStableTimer)
      this.emitStableTimer = null
    }
    this.emitStableVersion++
  }

  _clearReopenTimer () {
    if (this.reopenTimer) {
      clearTimeout(this.reopenTimer)
      this.reopenTimer = null
    }
  }

  _armReopenTimer () {
    this._clearReopenTimer()
    if (!this._messages.length) return
    if (this._shouldDeferPacedReopenCommit()) {
      this._info('namo_reopen_defer_paced', {
        sessionId: this.sessionId,
        turnId: this.turnId,
        medianWallGapMs: this.finalGaps.length
          ? Number(this._medianGapMs().toFixed(1))
          : null,
        medianSpeechGapMs: this.speechTimelineGaps.length
          ? Number(this._medianSpeechGapMs().toFixed(1))
          : null,
        bufferedChunks: this._messages.length
      })
      return
    }
    const result = this.pendingVadResult
    const delay = this._resolveReopenDelay(result)
    const armedAt = Date.now()
    const finish = () => {
      this.reopenTimer = null
      if (this.turnState !== TURN_SOFT_ENDED || !this._messages.length) return
      if (this._shouldHoldForVad()) {
        this._info('namo_reopen_hold', { reason: 'vad_speech_active', turnId: this.turnId })
        return
      }
      this._info('namo_reopen_commit', {
        reopenMs: this.reopenMs,
        reopenMsUsed: delay,
        actualWaitMs: Date.now() - armedAt,
        turnId: this.turnId,
        revision: this.revision,
        bufferedChunks: this._messages.length
      })
      this._enqueueFlush(this.pendingVadReason || 'model_complete', this.pendingVadResult)
    }
    if (delay <= 0) {
      finish()
      return
    }
    this.reopenTimer = setTimeout(finish, delay)
    this._syncTurnJoinActive()
  }

  _medianGapMs () {
    if (!this.finalGaps.length) return DEFAULT_MEDIAN_GAP_MS
    const sorted = [...this.finalGaps].sort((a, b) => a - b)
    const mid = Math.floor(sorted.length / 2)
    return sorted.length % 2 === 0
      ? (sorted[mid - 1] + sorted[mid]) / 2
      : sorted[mid]
  }

  _isOutlierGap (gapMs) {
    if (!Number.isFinite(gapMs) || gapMs <= 0) return false
    if (this.emitStableMs > 0 && gapMs < this.emitStableMs) return false
    if (this.finalGaps.length < 2) return false
    return gapMs > this._medianGapMs() * this.gapOutlierFactor
  }

  _armEmitStableTimer () {
    if (this.emitStableMs <= 0 || !this._messages.length) return
    this._clearEmitStableTimer()
    const version = this.emitStableVersion
    const armedAt = Date.now()
    this.emitStableTimer = setTimeout(() => {
      if (version !== this.emitStableVersion) return
      this.emitStableTimer = null
      this.emitStableSatisfiedAt = Date.now()
      this.decisionChain = this.decisionChain
        .then(() => this._tryCohesionEmit(armedAt))
        .catch(err => this._handleInferenceError(err))
    }, this.emitStableMs)
  }

  _maybeSplitOnOutlierGap (gapMs) {
    if (this.turnState === TURN_BUFFERING || this.turnState === TURN_SOFT_ENDED) {
      return false
    }
    if (!this._isOutlierGap(gapMs)) return false
    // After a committed turn there is nothing left to flush. Record the outlier
    // so a large post-commit gap is treated as a new turn, not a split of the last one.
    this._info('namo_gap_outlier_new_turn', {
      gapMs,
      medianGapMs: Number(this._medianGapMs().toFixed(1)),
      gapOutlierFactor: this.gapOutlierFactor
    })
    return false
  }

  _recordFinalGap () {
    const now = Date.now()
    const referenceAt = this.turnState ? this.lastFinalAt : this.lastCommittedAt
    if (referenceAt != null && !this.turnState) {
      const gapFromCommit = now - this.lastCommittedAt
      if (gapFromCommit > 0) {
        this.finalGaps.push(gapFromCommit)
        if (this.finalGaps.length > MAX_GAP_SAMPLES) {
          this.finalGaps.shift()
        }
      }
      this.lastFinalAt = now
      return gapFromCommit
    }
    if (this.lastFinalAt != null) {
      const gapMs = now - this.lastFinalAt
      this.finalGaps.push(gapMs)
      if (this.finalGaps.length > MAX_GAP_SAMPLES) {
        this.finalGaps.shift()
      }
      this.lastFinalAt = now
      return gapMs
    }
    this.lastFinalAt = now
    return null
  }

  _armQuestionFlushTimer () {
    this._clearQuestionFlushTimer()
    if (this.questionFlushMs <= 0 || !this._messages.length) return

    const joinedText = this._joinedText()
    const lastText = this._lastSegmentText()
    if (!this._looksLikeQuestionCandidate(joinedText, lastText)) return

    const elapsed = this.pendingStartedAt == null ? 0 : Date.now() - this.pendingStartedAt
    const remaining = Math.max(0, this.questionFlushMs - elapsed)
    const armedAt = Date.now()
    this.questionFlushTimer = setTimeout(() => {
      if (!this._messages.length) return
      const currentJoined = this._joinedText()
      const currentLast = this._lastSegmentText()
      if (!this._looksLikeQuestionCandidate(currentJoined, currentLast)) return
      this._info('namo_question_flush_fired', {
        questionFlushMs: this.questionFlushMs,
        actualWaitMs: Date.now() - armedAt,
        bufferedChunks: this._messages.length,
        preview: currentJoined.substring(0, 160)
      })
      this._requestSemanticFlush('question_heuristic')
    }, remaining)
  }

  _joinedText () {
    return this._messages.map(message => message.messageText).join(this.delimiter)
  }

  _lastSegmentText () {
    const last = this._messages[this._messages.length - 1]
    return last && typeof last.messageText === 'string' ? last.messageText.trim() : ''
  }

  _isIncompleteReadbackChunk (lastText, joinedText) {
    return isIncompleteReadbackChunk(lastText, joinedText)
  }

  _lastSegmentSttConfidence () {
    const last = this._messages[this._messages.length - 1]
    if (!last || last.sourceData == null) return null
    const sd = last.sourceData
    const raw = sd.sttConfidence ?? sd.confidence
    const parsed = Number(raw)
    return Number.isFinite(parsed) ? parsed : null
  }

  _shouldFlushJoinedQuestionStt (joinedText, lastSegmentText) {
    if (!this.joinedQuestionFlushEnable) return false
    const chunks = this._messages.length
    if (chunks < 2 || chunks > this.joinedQuestionMaxChunks) return false
    if (this._shouldHoldForVad()) return false
    const last = String(lastSegmentText || '').trim()
    if (!last || QUESTION_FRAGMENT_DENY_RE.test(last)) return false
    if (!/\?\s*$/.test(last)) return false
    const conf = this._lastSegmentSttConfidence()
    if (conf == null || conf < this.joinedQuestionMinConfidence) return false
    const joined = String(joinedText || '').trim()
    if (!joined.includes(last)) return false
    return true
  }

  _looksLikeQuestionSegment (text) {
    const trimmed = String(text || '').trim()
    if (!trimmed) return false
    if (/\?\s*$/.test(trimmed)) return true
    if (/\b(yes or no|say yes or no)\b/i.test(trimmed)) return true
    if (/\b(what you are calling about|how can i assist|what is the issue|which one do you want)\b/i.test(trimmed)) {
      return true
    }
    return false
  }

  _looksLikeQuestionCandidate (joinedText, lastSegmentText) {
    const joined = String(joinedText || '').trim()
    const last = String(lastSegmentText || '').trim()
    if (QUESTION_FRAGMENT_DENY_RE.test(last)) return false
    if (/\?\s*$/.test(joined)) return true
    if (last.length >= this.questionMinChars) {
      return this._looksLikeQuestionSegment(last)
    }
    return false
  }

  async _tryCohesionEmit (armedAt = Date.now()) {
    if (!this._messages.length) return false

    if (this._shouldHoldForVad()) {
      this._info('namo_cohesion_hold', {
        reason: 'vad_speech_active',
        bufferedChunks: this._messages.length
      })
      return false
    }

    const joinedText = this._joinedText()
    const lastText = this._lastSegmentText()
    if (!lastText) return false

    const version = this.candidateVersion
    const joinedResult = await this.detector.predict(joinedText)
    const segmentResult = lastText === joinedText
      ? joinedResult
      : await this.detector.predict(lastText)

    if (this._failed || version !== this.candidateVersion) {
      this._info('namo_cohesion_stale', {
        evaluatedVersion: version,
        currentVersion: this.candidateVersion,
        failed: this._failed,
        bufferedChunks: this._messages.length
      })
      return false
    }

    const joinedComplete = joinedResult.eouProbability >= this.threshold
    const segmentComplete = segmentResult.eouProbability >= this.threshold
    const bufferedMs = this.pendingStartedAt == null ? 0 : Date.now() - this.pendingStartedAt
    const looksLikeCompleteQuestion = this._looksLikeQuestionCandidate(joinedText, lastText)
    const forceQuestionFlush = !joinedComplete &&
      looksLikeCompleteQuestion &&
      this.questionFlushMs > 0 &&
      bufferedMs >= this.questionFlushMs

    this._info('namo_cohesion_eval', {
      bufferedChunks: this._messages.length,
      bufferedMs,
      emitStableMs: this.emitStableMs,
      actualStableMs: Date.now() - armedAt,
      joinedComplete,
      segmentComplete,
      joinedEouProbability: Number(joinedResult.eouProbability.toFixed(6)),
      segmentEouProbability: Number(segmentResult.eouProbability.toFixed(6)),
      forceQuestionFlush,
      preview: joinedText.substring(0, 160)
    })

    if (segmentComplete && !joinedComplete && this._messages.length > 1) {
      this._info('namo_cohesion_hold', {
        reason: 'segment_complete_joined_incomplete',
        bufferedChunks: this._messages.length,
        preview: joinedText.substring(0, 160)
      })
      return false
    }

    if (!joinedComplete && this._shouldFlushJoinedQuestionStt(joinedText, lastText)) {
      this._info('namo_joined_question_stt_flush', {
        bufferedChunks: this._messages.length,
        sttConfidence: this._lastSegmentSttConfidence(),
        preview: joinedText.substring(0, 160)
      })
      this._enqueueFlush('model_complete', joinedResult)
      return true
    }

    if (joinedComplete || forceQuestionFlush) {
      if (this._isIncompleteReadbackChunk(lastText, joinedText)) {
        this._info('namo_cohesion_hold', {
          reason: 'incomplete_readback_chunk',
          bufferedChunks: this._messages.length,
          preview: joinedText.substring(0, 160)
        })
        return false
      }
      const reason = forceQuestionFlush ? 'question_heuristic' : 'model_complete'
      this._requestSemanticFlush(reason, joinedResult)
      return true
    }

    if (segmentComplete && this._messages.length === 1) {
      if (this._isIncompleteReadbackChunk(lastText, joinedText)) {
        this._info('namo_cohesion_hold', {
          reason: 'incomplete_readback_chunk',
          bufferedChunks: this._messages.length,
          preview: joinedText.substring(0, 160)
        })
        return false
      }
      this._requestSemanticFlush('model_complete', segmentResult)
      return true
    }

    return false
  }

  _armMaxWaitTimer (armReason) {
    this._clearMaxWaitTimer()
    const now = Date.now()
    const deadlineAtMs = this._getEffectiveReplyDeadlineAtMs()
    const { remainingMs, cappedByDeadline } = computeMaxWaitRemainingMs({
      anchorMs: this.pendingStartedAt,
      maxWaitMs: this.maxWaitMs,
      maxWaitExtended: this.maxWaitExtended,
      vadExtensionMs: this.maxWaitVadExtensionMs,
      deadlineAtMs,
      now
    })
    if (cappedByDeadline) {
      this._info('namo_max_wait_deadline_cap', {
        sessionId: this.sessionId,
        remainingMs,
        deadlineAtMs,
        bufferedChunks: this._messages.length
      })
    }
    const armedAt = now
    const finishMaxWait = () => {
      this._info('namo_max_wait_forced', {
        sessionId: this.sessionId,
        maxWaitMs: this.maxWaitMs,
        remainingMs,
        actualWaitMs: Date.now() - armedAt,
        bufferedChunks: this._messages.length,
        vadSpeechActive: this._getVadSpeechActive(),
        lastDecisionComplete: this.lastDecisionComplete,
        lastEouProbability: this.lastEouProbability,
        preview: this._joinedText().substring(0, 160),
        action: 'flush',
        ...(cappedByDeadline ? { cappedByDeadline: true } : {})
      })
      this._enqueueFlush('max_wait')
    }
    if (remainingMs <= 0) {
      finishMaxWait()
      return
    }
    this.maxWaitTimer = setTimeout(() => {
      const replyDeadline = this._getEffectiveReplyDeadlineAtMs()
      if (Number.isFinite(replyDeadline) && Date.now() >= replyDeadline) {
        finishMaxWait()
        return
      }
      const shouldExtend = !this.maxWaitExtended &&
        this.maxWaitVadExtensionMs > 0 &&
        this._shouldHoldForVad() &&
        !(Number.isFinite(replyDeadline) && Date.now() >= replyDeadline)
      if (shouldExtend) {
        this.maxWaitExtended = true
        this._info('namo_max_wait_extended', {
          sessionId: this.sessionId,
          extensionMs: this.maxWaitVadExtensionMs,
          vadSpeechActive: this._getVadSpeechActive(),
          lastDecisionComplete: this.lastDecisionComplete,
          bufferedChunks: this._messages.length
        })
        this._armMaxWaitTimer(armReason)
        return
      }
      finishMaxWait()
    }, remainingMs)

    this._info('namo_max_wait_armed', {
      maxWaitMs: this.maxWaitMs,
      remainingMs,
      bufferedChunks: this._messages.length,
      armedAt
    })
    if (this.eventEmitter) {
      this.eventEmitter.emit('voip.namoTimerArmed', {
        maxWaitMs: this.maxWaitMs,
        remainingMs,
        bufferedChunks: this._messages.length,
        armedAt
      })
      // Preserve compatibility with the existing VoipWaitTracker until it
      // learns the semantic gate event explicitly.
      this.eventEmitter.emit('voip.psstTimerArmed', {
        joinTimeoutMs: this.maxWaitMs,
        remainingMs,
        bufferedChunks: this._messages.length,
        armedAt,
        strategy: HANDLING_EOU
      })
    }
    this._syncTurnJoinActive()
  }

  _scheduleDecision () {
    this._clearDecisionTimer()
    const version = this.candidateVersion
    this.decisionTimer = setTimeout(() => {
      this.decisionTimer = null
      this.decisionChain = this.decisionChain
        .then(() => this._evaluateCandidate(version))
        .catch(err => this._handleInferenceError(err))
    }, this.minWaitMs)
  }

  async _evaluateCandidate (version) {
    if (this._failed || !this._messages.length || version !== this.candidateVersion) return
    const text = this._joinedText()
    const result = await this.detector.predict(text)

    if (this._failed || version !== this.candidateVersion) {
      this._info('namo_decision_stale', {
        evaluatedVersion: version,
        currentVersion: this.candidateVersion,
        failed: this._failed,
        inferenceMs: result.inferenceMs
      })
      return
    }

    const complete = result.eouProbability >= this.threshold
    this.lastDecisionComplete = complete
    this.lastEouProbability = result.eouProbability
    const bufferedMs = this.pendingStartedAt == null ? 0 : Date.now() - this.pendingStartedAt
    const lastText = this._lastSegmentText()
    const looksLikeCompleteQuestion = this._looksLikeQuestionCandidate(text, lastText)
    const forceQuestionFlush = !complete &&
      looksLikeCompleteQuestion &&
      this.questionFlushMs > 0 &&
      bufferedMs >= this.questionFlushMs
    const decision = (complete || forceQuestionFlush) ? 'complete' : 'incomplete'
    const vadSpeechActive = this._getVadSpeechActive()
    this._info('namo_decision', {
      candidateVersion: version,
      decision,
      eouProbability: Number(result.eouProbability.toFixed(6)),
      incompleteProbability: Number(result.incompleteProbability.toFixed(6)),
      threshold: this.threshold,
      inferenceMs: result.inferenceMs,
      bufferedChunks: this._messages.length,
      bufferedMs,
      action: (complete || forceQuestionFlush) ? (this._shouldHoldForVad() ? 'vad_hold' : 'flush') : 'hold',
      vadSpeechActive,
      preview: text.substring(0, 160),
      ...(forceQuestionFlush ? { questionFlushMs: this.questionFlushMs } : {})
    })
    if (this.eventEmitter) {
      this.eventEmitter.emit('voip.namoDecision', {
        decision,
        eouProbability: result.eouProbability,
        incompleteProbability: result.incompleteProbability,
        threshold: this.threshold,
        inferenceMs: result.inferenceMs,
        bufferedChunks: this._messages.length,
        vadSpeechActive
      })
    }
    if (complete) {
      if (this._isIncompleteReadbackChunk(lastText, text)) {
        this._info('namo_cohesion_hold', {
          reason: 'incomplete_readback_chunk',
          bufferedChunks: this._messages.length,
          preview: text.substring(0, 160)
        })
        return
      }
      if (this.vadEnabled && this._messages.length === 1 && !this._shouldHoldForVad()) {
        if (this.emitStableMs <= 0) {
          this._requestSemanticFlush('model_complete', result)
        } else {
          this._armEmitStableTimer()
        }
      } else {
        this._requestSemanticFlush('model_complete', result)
      }
    } else if (forceQuestionFlush) {
      this._requestSemanticFlush('question_heuristic', result)
    }
  }

  _vadGateMetadata () {
    if (!this.vadEnabled) return {}
    return {
      vadEnabled: true,
      vadSpeechActive: this._getVadSpeechActive(),
      vadSegmentEndedAt: this._getLastVadSpeechEndAt()
    }
  }

  _namoGateDecision (reason, result) {
    if (result && Number.isFinite(result.eouProbability)) {
      return result.eouProbability >= this.threshold ? 'complete' : 'incomplete'
    }
    if (reason === 'model_complete' || reason === 'question_heuristic' || reason === 'model_complete_vad') {
      return 'complete'
    }
    if (String(reason || '').includes('incomplete')) return 'incomplete'
    return 'complete'
  }

  _joinedMessage (reason, result) {
    const first = this._messages[0]
    const sourceData = this._messages.flatMap(sourceDataParts)
    const decision = this._namoGateDecision(reason, result)
    const message = {
      ...first,
      messageText: this._joinedText(),
      sourceData: sourceData.length === 1 ? sourceData[0] : sourceData,
      namoGate: {
        reason,
        decision,
        complete: decision === 'complete',
        incomplete: decision === 'incomplete',
        committed: true,
        turnId: this.turnId,
        revision: this.revision,
        bufferedChunks: this._messages.length,
        bufferedMs: this.pendingStartedAt == null ? 0 : Date.now() - this.pendingStartedAt,
        threshold: this.threshold,
        ...this._vadGateMetadata(),
        ...(result
          ? {
            eouProbability: result.eouProbability,
            incompleteProbability: result.incompleteProbability,
            inferenceMs: result.inferenceMs
          }
          : {})
      }
    }
    return message
  }

  _flushPending (reason, result) {
    if (this._failed || !this._messages.length) return
    this.pendingVadFlush = false
    this.pendingVadResult = null
    this.pendingVadReason = null
    this._clearDecisionTimer()
    this._clearMaxWaitTimer()
    this._clearQuestionFlushTimer()
    this._clearEmitStableTimer()
    this._clearReopenTimer()
    const message = this._joinedMessage(reason, result)
    const chunkCount = this._messages.length
    this._info('namo_flush', {
      sessionId: this.sessionId,
      reason,
      turnId: this.turnId,
      revision: this.revision,
      committed: true,
      bufferedChunks: chunkCount,
      bufferedMs: message.namoGate.bufferedMs,
      textLength: message.messageText.length,
      eouProbability: result && Number(result.eouProbability.toFixed(6)),
      vadSpeechActive: message.namoGate.vadSpeechActive,
      preview: message.messageText.substring(0, 160)
    })
    if (this.eventEmitter) {
      try {
        this.eventEmitter.emit('ivr.turn.committed', {
          sessionId: this.sessionId,
          turnHandler: HANDLING_EOU,
          reason,
          bufferedChunks: chunkCount
        })
      } catch (_) {}
    }
    this.pendingStartedAt = null
    this.emitStableSatisfiedAt = null
    this.maxWaitExtended = false
    this.lastDecisionComplete = false
    this.lastEouProbability = null
    this.candidateVersion++
    this.lastCommittedAt = Date.now()
    this._setLastVadSpeechEndAt(null)
    this.turnState = null
    this.turnId += 1
    this.revision = 0
    this.pendingVadFlush = false
    this.pendingVadResult = null
    this.pendingVadReason = null
    this._commitFlush(message)
    this._syncTurnJoinActive()
  }

  _handleInferenceError (err) {
    this._onInferenceError(err)
  }

  getPromptAssemblySnapshot () {
    let assemblyState = 'committed'
    if (this.turnState === TURN_BUFFERING) assemblyState = 'open'
    else if (this.turnState === TURN_SOFT_ENDED) assemblyState = 'soft_ended'
    return {
      turnId: this.turnId,
      revision: this.revision,
      assemblyState,
      lastCommitAtMs: this.lastCommittedAt
    }
  }
}

module.exports = { NamoTurnGate, TURN_BUFFERING, TURN_SOFT_ENDED, HANDLING_EOU, isIncompleteReadbackChunk }
