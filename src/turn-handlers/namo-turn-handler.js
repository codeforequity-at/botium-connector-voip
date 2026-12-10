const { NamoDetector, DEFAULT_MODEL_ID, DEFAULT_MODEL_REVISION } = require('../namo-detector')
const {
  SmartTurnDetector,
  DEFAULT_MODEL_ID: SMART_TURN_MODEL_ID,
  DEFAULT_MODEL_REVISION: SMART_TURN_MODEL_REVISION,
  DEFAULT_MODEL_FILENAME: SMART_TURN_MODEL_FILENAME
} = require('../smart-turn-detector')
const { NamoTurnGate } = require('./namo-turn-gate')

class NamoTurnHandler {
  constructor (ctx) {
    this.ctx = ctx
    this.namoEnabled = true
    this._failed = false
    this._lastVadSpeechEndAt = null
    this.detector = new NamoDetector({
      modelId: ctx.caps[ctx.Capabilities.VOIP_NAMO_MODEL_ID] || DEFAULT_MODEL_ID,
      revision: ctx.caps[ctx.Capabilities.VOIP_NAMO_MODEL_REVISION] || DEFAULT_MODEL_REVISION,
      modelPath: ctx.caps[ctx.Capabilities.VOIP_NAMO_MODEL_PATH] || null,
      cacheDir: ctx.caps[ctx.Capabilities.VOIP_NAMO_CACHE_DIR] || process.env.BOTIUM_NAMO_CACHE_DIR,
      log: (event, data) => ctx._info(event, { sessionId: ctx.sessionId, ...data })
    })
    const smartTurnOff = ctx.caps[ctx.Capabilities.VOIP_SMART_TURN_ENABLE] === false ||
      ctx.caps[ctx.Capabilities.VOIP_SMART_TURN_ENABLE] === 'false'
    this.smartTurnDetector = smartTurnOff
      ? null
      : new SmartTurnDetector({
        modelId: ctx.caps[ctx.Capabilities.VOIP_SMART_TURN_MODEL_ID] || SMART_TURN_MODEL_ID,
        revision: ctx.caps[ctx.Capabilities.VOIP_SMART_TURN_MODEL_REVISION] || SMART_TURN_MODEL_REVISION,
        modelFilename: ctx.caps[ctx.Capabilities.VOIP_SMART_TURN_MODEL_FILENAME] || SMART_TURN_MODEL_FILENAME,
        modelPath: ctx.caps[ctx.Capabilities.VOIP_SMART_TURN_MODEL_PATH] || null,
        cacheDir: ctx.caps[ctx.Capabilities.VOIP_SMART_TURN_CACHE_DIR] || process.env.BOTIUM_SMART_TURN_CACHE_DIR,
        minAudioMs: Number(ctx.caps[ctx.Capabilities.VOIP_SMART_TURN_MIN_AUDIO_MS]) || 200,
        log: (event, data) => ctx._info(event, { sessionId: ctx.sessionId, ...data })
      })
    this.gate = new NamoTurnGate({
      caps: ctx.caps,
      Capabilities: ctx.Capabilities,
      detector: this.detector,
      getMessages: () => ctx.botMsgs,
      commitFlush: (message) => ctx.commitNamoFlush(message),
      getVadSpeechActive: () => !!(ctx.inboundLane && ctx.inboundLane.speechActive),
      getVadEnabled: () => {
        const off = ctx.caps[ctx.Capabilities.VOIP_NAMO_VAD_ENABLE] === false ||
          ctx.caps[ctx.Capabilities.VOIP_NAMO_VAD_ENABLE] === 'false'
        return !off && !!(ctx.inboundLane && !ctx.inboundLane._loadError)
      },
      getLastVadSpeechEndAt: () => this._lastVadSpeechEndAt,
      setLastVadSpeechEndAt: (v) => { this._lastVadSpeechEndAt = v },
      getSpeechEndAtMs: () => (ctx.getSpeechEndAtMs ? ctx.getSpeechEndAtMs() : null),
      getReplyConnectorDeadlineAtMs: () => (ctx.getReplyConnectorDeadlineAtMs ? ctx.getReplyConnectorDeadlineAtMs() : null),
      getSmartTurnAudio: () => {
        if (!ctx.inboundLane || typeof ctx.inboundLane.getSmartTurnAudioWindow !== 'function') return null
        return ctx.inboundLane.getSmartTurnAudioWindow()
      },
      smartTurnDetector: this.smartTurnDetector,
      eventEmitter: ctx.eventEmitter,
      sessionId: ctx.sessionId,
      _info: (event, data) => ctx._info(event, { sessionId: ctx.sessionId, ...data }),
      onInferenceError: (err) => this._onInferenceError(err)
    })
  }

  get silenceTimerActive () {
    if (!this.namoEnabled) return false
    return this.gate.timersActive
  }

  async init () {
    if (!this.namoEnabled) return
    try {
      await this.detector.init()
      // Do not block SIP/worker setup on Smart Turn model I/O (HF download can take
      // several seconds). The gate awaits this promise only when a commit needs it.
      if (this.smartTurnDetector) {
        this.gate._smartTurnInitPromise = this.smartTurnDetector.init()
          .catch((err) => {
            const { _info, sessionId } = this.ctx
            _info('smart_turn_init_failed', {
              sessionId,
              error: err && err.message,
              action: 'disable_smart_turn'
            })
            this.smartTurnDetector = null
            this.gate.smartTurnDetector = null
            this.gate.smartTurnEnabled = false
            return null
          })
      } else {
        this.gate._smartTurnInitPromise = null
      }
      const { caps, Capabilities, _info, sessionId } = this.ctx
      _info('namo_mode_enabled', {
        sessionId,
        threshold: this.gate.threshold,
        reopenMs: this.gate.reopenMs,
        maxWaitMs: this.gate.maxWaitMs,
        vadEnabled: this.gate.vadEnabled,
        smartTurnEnabled: this.gate.smartTurnEnabled,
        smartTurnThreshold: this.gate.smartTurnThreshold,
        modelId: caps[Capabilities.VOIP_NAMO_MODEL_ID] || DEFAULT_MODEL_ID
      })
    } catch (err) {
      throw this._failNamo('initialization', err)
    }
  }

  _failNamo (phase, err) {
    const { _info, sessionId } = this.ctx
    this.namoEnabled = false
    this._failed = true
    this.gate.failClosed()
    if (typeof this.ctx.onNamoFailed === 'function') {
      this.ctx.onNamoFailed({ phase })
    }
    const detail = (err && err.message) || String(err || 'unknown error')
    const message = `EOU/Namo turn detection failed (${phase}): ${detail}`
    _info('namo_model_error', {
      sessionId,
      phase,
      error: detail,
      action: 'fail'
    })
    return new Error(message)
  }

  _onInferenceError (err) {
    const failure = this._failNamo('inference', err)
    if (typeof this.ctx.queueBotError === 'function') {
      this.ctx.queueBotError(failure)
    }
  }

  shouldSuppressSttFinal (text) {
    if (!this.namoEnabled) return false
    if (this.gate.shouldSuppressSttText(text)) {
      this.ctx._info('namo_dtmf_echo_suppressed', {
        sessionId: this.ctx.sessionId,
        preview: String(text).substring(0, 160)
      })
      return true
    }
    return false
  }

  noteAgentDtmf () {
    if (this.namoEnabled) this.gate.noteAgentDtmf()
  }

  onInboundVadSpeechStart () {
    if (this.namoEnabled) this.gate.onVadSpeechStart()
  }

  onInboundVadSpeechEnd () {
    if (this.namoEnabled) this.gate.onVadSpeechEnd()
  }

  onFinalBuffered () {
    if (!this.namoEnabled) return
    this.gate.onFinalBuffered()
  }

  onSpeechResumed (withinCap) {
    if (!this.namoEnabled) return
    if (withinCap) this.gate.onSpeechResumed()
  }

  onPartialNewUtterance () {
    // Namo gate does not re-arm on partials
  }

  forceFlush (reason) {
    // Terminal Namo failure: never emit uncommitted buffer via Stop/disconnect flush.
    if (this._failed) return
    if (this.namoEnabled) {
      this.gate.forceFlush(reason)
    } else if (this.ctx.botMsgs && this.ctx.botMsgs.length > 0) {
      if (typeof this.ctx.realFlush === 'function') {
        this.ctx.realFlush()
      } else {
        this.ctx.flushBufferedBotMsgs()
      }
    }
  }

  clearTimer (reason) {
    if (!this.namoEnabled) return
    this.gate.clearTimers()
  }

  reset () {
    if (!this.namoEnabled) return
    this.gate.reset()
  }

  onAudioChunk () {}
}

module.exports = { NamoTurnHandler }
