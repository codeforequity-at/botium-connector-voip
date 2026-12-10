const { test } = require('node:test')
const assert = require('node:assert/strict')
const { createTurnHandler } = require('../src/turn-handlers/create-turn-handler')
const { NamoTurnHandler } = require('../src/turn-handlers/namo-turn-handler')
const { PsstTurnHandler } = require('../src/turn-handlers/psst-turn-handler')
const { getTurnAudioFloat32, pcm16ToFloat32 } = require('../src/turn-handlers/turn-audio')
const {
  bundledModelPath,
  TEN_VAD_DOWNLOAD_URL,
  ONNX_FILENAME: TEN_VAD_FILENAME,
  parseTenVadMetadata
} = require('../src/turn-handlers/ten-vad-model')

const Capabilities = {
  VOIP_STT_TURN_HANDLER: 'VOIP_STT_TURN_HANDLER',
  VOIP_STT_MESSAGE_HANDLING: 'VOIP_STT_MESSAGE_HANDLING',
  VOIP_NAMO_EOU_THRESHOLD: 'VOIP_NAMO_EOU_THRESHOLD',
  VOIP_NAMO_MODEL_ID: 'VOIP_NAMO_MODEL_ID',
  VOIP_NAMO_MODEL_REVISION: 'VOIP_NAMO_MODEL_REVISION',
  VOIP_NAMO_MODEL_PATH: 'VOIP_NAMO_MODEL_PATH',
  VOIP_NAMO_CACHE_DIR: 'VOIP_NAMO_CACHE_DIR',
  VOIP_NAMO_FALLBACK_HANDLING: 'VOIP_NAMO_FALLBACK_HANDLING',
  VOIP_NAMO_VAD_ENABLE: 'VOIP_NAMO_VAD_ENABLE',
  VOIP_STT_MESSAGE_HANDLING_DELIMITER: 'VOIP_STT_MESSAGE_HANDLING_DELIMITER'
}

const baseCtx = (caps) => ({
  botMsgs: [],
  caps,
  sessionId: 's1',
  eventEmitter: null,
  Capabilities,
  _info: () => {},
  debug: () => {},
  markReplyTrace: () => {},
  commitNamoFlush: () => {},
  flushBufferedBotMsgs: () => {},
  isJoinMethod: () => true
})

test('createTurnHandler returns NamoTurnHandler for EOU', () => {
  const caps = {
    [Capabilities.VOIP_STT_TURN_HANDLER]: 'EOU',
    [Capabilities.VOIP_STT_MESSAGE_HANDLING]: 'EOU'
  }
  const handler = createTurnHandler(caps, Capabilities, baseCtx(caps))
  assert.ok(handler instanceof NamoTurnHandler)
})

test('createTurnHandler returns PsstTurnHandler when MESSAGE_HANDLING is PSST', () => {
  // UI historically always wrote TURN_HANDLER=EOU; honour PSST handling.
  const caps = {
    [Capabilities.VOIP_STT_TURN_HANDLER]: 'EOU',
    [Capabilities.VOIP_STT_MESSAGE_HANDLING]: 'PSST'
  }
  const handler = createTurnHandler(caps, Capabilities, baseCtx(caps))
  assert.ok(handler instanceof PsstTurnHandler)
})

test('createTurnHandler returns PsstTurnHandler when TURN_HANDLER is PSST', () => {
  const caps = {
    [Capabilities.VOIP_STT_TURN_HANDLER]: 'PSST',
    [Capabilities.VOIP_STT_MESSAGE_HANDLING]: 'PSST'
  }
  const handler = createTurnHandler(caps, Capabilities, baseCtx(caps))
  assert.ok(handler instanceof PsstTurnHandler)
})

test('createTurnHandler returns PsstTurnHandler for JOIN', () => {
  const caps = {
    [Capabilities.VOIP_STT_TURN_HANDLER]: 'EOU',
    [Capabilities.VOIP_STT_MESSAGE_HANDLING]: 'JOIN'
  }
  const handler = createTurnHandler(caps, Capabilities, baseCtx(caps))
  assert.ok(handler instanceof PsstTurnHandler)
})

test('createTurnHandler skips Namo for ORIGINAL / SPLIT', () => {
  for (const handling of ['ORIGINAL', 'SPLIT', 'EXPAND', ' original ']) {
    const caps = {
      [Capabilities.VOIP_STT_TURN_HANDLER]: 'EOU',
      [Capabilities.VOIP_STT_MESSAGE_HANDLING]: handling
    }
    const handler = createTurnHandler(caps, Capabilities, baseCtx(caps))
    assert.ok(handler instanceof PsstTurnHandler, `expected Psst for ${handling}`)
  }
})

test('createTurnHandler accepts lowercase / padded PSST', () => {
  const caps = {
    [Capabilities.VOIP_STT_TURN_HANDLER]: 'EOU',
    [Capabilities.VOIP_STT_MESSAGE_HANDLING]: ' psst '
  }
  const handler = createTurnHandler(caps, Capabilities, baseCtx(caps))
  assert.ok(handler instanceof PsstTurnHandler)
})

test('NamoTurnHandler.init fails hard (no PSST fallback) on model error', async () => {
  const caps = {
    [Capabilities.VOIP_STT_TURN_HANDLER]: 'EOU',
    [Capabilities.VOIP_STT_MESSAGE_HANDLING]: 'EOU',
    [Capabilities.VOIP_NAMO_MODEL_PATH]: '/nonexistent/namo-model'
  }
  const events = []
  const ctx = {
    ...baseCtx(caps),
    _info: (event, data) => { events.push({ event, data }) }
  }
  const handler = new NamoTurnHandler(ctx)
  await assert.rejects(
    () => handler.init(),
    (err) => {
      assert.match(err.message, /EOU\/Namo turn detection failed \(initialization\)/)
      return true
    }
  )
  assert.equal(handler.namoEnabled, false)
  const failEvt = events.find(e => e.event === 'namo_model_error')
  assert.ok(failEvt)
  assert.equal(failEvt.data.action, 'fail')
})

test('NamoTurnHandler inference error queues bot error without PSST fallback', () => {
  const caps = {
    [Capabilities.VOIP_STT_TURN_HANDLER]: 'EOU',
    [Capabilities.VOIP_STT_MESSAGE_HANDLING]: 'EOU'
  }
  const queued = []
  const events = []
  let namoFailed = false
  const flushed = []
  const ctx = {
    ...baseCtx(caps),
    botMsgs: [{ messageText: 'should not flush' }],
    _info: (event, data) => { events.push({ event, data }) },
    queueBotError: (err) => { queued.push(err) },
    onNamoFailed: () => { namoFailed = true },
    realFlush: () => { flushed.push('real') },
    flushBufferedBotMsgs: () => { flushed.push('buffered') }
  }
  const handler = new NamoTurnHandler(ctx)
  handler._onInferenceError(new Error('onnx blew up'))
  assert.equal(handler.namoEnabled, false)
  assert.equal(handler._failed, true)
  assert.equal(namoFailed, true)
  assert.equal(queued.length, 1)
  assert.match(queued[0].message, /EOU\/Namo turn detection failed \(inference\)/)
  const failEvt = events.find(e => e.event === 'namo_model_error')
  assert.equal(failEvt.data.action, 'fail')
  handler.forceFlush('flush:stop')
  assert.deepEqual(flushed, [])
})

test('pcm16ToFloat32 scales samples', () => {
  const pcm = Buffer.alloc(4)
  pcm.writeInt16LE(16384, 0)
  pcm.writeInt16LE(-16384, 2)
  const f = pcm16ToFloat32(pcm, 1)
  assert.equal(f.length, 2)
  assert.ok(Math.abs(f[0] - 0.5) < 0.01)
})

test('getTurnAudioFloat32 slices stream by STT bounds', () => {
  const sampleRate = 8000
  const pcm = Buffer.alloc(8000 * 2)
  for (let i = 0; i < pcm.length; i += 2) {
    pcm.writeInt16LE(1000, i)
  }
  const audioStream = {
    format: { sampleRate, channels: 1, bitsPerSample: 16 },
    pcmParts: [pcm],
    totalBytes: pcm.length
  }
  const botMsgs = [{ sourceData: { data: { start: 0, end: 0.5 } } }]
  const audio = getTurnAudioFloat32(audioStream, botMsgs, 0.5)
  assert.ok(audio)
  assert.equal(audio.sampleRate, 8000)
  assert.ok(audio.samples.length > 0)
})

test('ten-vad bundles sherpa int8 onnx with attributed download URL', () => {
  assert.equal(TEN_VAD_FILENAME, 'ten-vad.int8.onnx')
  assert.ok(TEN_VAD_DOWNLOAD_URL.includes('sherpa-onnx/releases/download/asr-models/ten-vad.int8.onnx'))
  const modelPath = bundledModelPath()
  assert.ok(modelPath.includes('assets/models/ten-vad.int8.onnx'))
  assert.ok(require('fs').existsSync(modelPath))
})

test('parseTenVadMetadata reads sherpa-packaged model vectors', () => {
  const modelPath = bundledModelPath()
  if (!require('fs').existsSync(modelPath)) return
  const meta = parseTenVadMetadata(modelPath)
  assert.equal(meta.mean.length, 41)
  assert.equal(meta.window.length, 768)
})
