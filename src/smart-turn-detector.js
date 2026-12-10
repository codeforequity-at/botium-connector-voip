const fs = require('fs')
const path = require('path')
const { Readable } = require('stream')
const { pipeline } = require('stream/promises')
const { AutoFeatureExtractor } = require('@huggingface/transformers')
const ort = require('onnxruntime-node')

const { trackSession } = require('./onnx-lifecycle')
const { namoSessionOptions } = require('./onnx-session-options')
const { resolveModelCacheDir } = require('./model-cache-dir')

const DEFAULT_MODEL_ID = 'pipecat-ai/smart-turn-v3'
const DEFAULT_MODEL_REVISION = 'main'
const DEFAULT_MODEL_FILENAME = 'smart-turn-v3.2-cpu.onnx'
const SAMPLE_RATE = 16000
const WINDOW_SAMPLES = SAMPLE_RATE * 8

const sharedModels = new Map()

const safePathPart = value => String(value).replace(/[^a-zA-Z0-9._-]+/g, '--')

const truncateAudioToLastNSamples = (audio, nSamples = WINDOW_SAMPLES) => {
  const input = audio instanceof Float32Array ? audio : Float32Array.from(audio || [])
  if (input.length >= nSamples) return input.subarray(input.length - nSamples)
  const padded = new Float32Array(nSamples)
  padded.set(input, nSamples - input.length)
  return padded
}

const downloadModel = async ({ modelId, revision, filename, cacheDir, log }) => {
  const modelDir = path.join(cacheDir, safePathPart(modelId), safePathPart(revision))
  const modelPath = path.join(modelDir, filename)
  if (fs.existsSync(modelPath)) return modelPath

  await fs.promises.mkdir(modelDir, { recursive: true })
  const url = `https://huggingface.co/${modelId}/resolve/${revision}/${filename}`
  const tempPath = `${modelPath}.${process.pid}.${Date.now()}.tmp`
  log('smart_turn_model_download_started', { modelId, revision, destination: modelPath })

  try {
    const response = await fetch(url)
    if (!response.ok || !response.body) {
      throw new Error(`HTTP ${response.status} ${response.statusText}`)
    }
    await pipeline(Readable.fromWeb(response.body), fs.createWriteStream(tempPath))
    try {
      await fs.promises.rename(tempPath, modelPath)
    } catch (err) {
      if (!fs.existsSync(modelPath)) throw err
      await fs.promises.rm(tempPath, { force: true })
    }
    const stat = await fs.promises.stat(modelPath)
    log('smart_turn_model_download_finished', { modelId, revision, bytes: stat.size })
    return modelPath
  } catch (err) {
    await fs.promises.rm(tempPath, { force: true })
    throw new Error(`Downloading Smart Turn model failed: ${err.message}`)
  }
}

const loadModel = async (options) => {
  const startedAt = Date.now()
  const {
    modelId,
    revision,
    modelFilename,
    modelPath: configuredModelPath,
    cacheDir,
    log
  } = options

  log('smart_turn_model_loading', {
    modelId,
    revision,
    modelFilename,
    modelSource: configuredModelPath ? 'local' : 'huggingface',
    cacheDir
  })

  const modelPath = configuredModelPath
    ? path.resolve(configuredModelPath)
    : await downloadModel({ modelId, revision, filename: modelFilename, cacheDir, log })

  if (!fs.existsSync(modelPath)) {
    throw new Error(`Smart Turn model does not exist at ${modelPath}`)
  }

  const [featureExtractor, session] = await Promise.all([
    AutoFeatureExtractor.from_pretrained('openai/whisper-tiny', { chunk_length: 8 }),
    ort.InferenceSession.create(modelPath, namoSessionOptions({ graphOptimizationLevel: 'all' }))
      .then(s => trackSession(s))
  ])

  log('smart_turn_model_ready', {
    modelId,
    revision,
    modelPath,
    loadMs: Date.now() - startedAt,
    inputs: session.inputNames,
    outputs: session.outputNames
  })

  return { featureExtractor, session, ort }
}

class SmartTurnDetector {
  constructor ({
    modelId = DEFAULT_MODEL_ID,
    revision = DEFAULT_MODEL_REVISION,
    modelFilename = DEFAULT_MODEL_FILENAME,
    modelPath = null,
    cacheDir = resolveModelCacheDir('smart-turn', 'BOTIUM_SMART_TURN_CACHE_DIR'),
    minAudioMs = 200,
    log = () => {}
  } = {}) {
    this.options = { modelId, revision, modelFilename, modelPath, cacheDir, minAudioMs, log }
    this.model = null
    this.minAudioSamples = Math.max(1, Math.round((minAudioMs / 1000) * SAMPLE_RATE))
  }

  async init () {
    const key = JSON.stringify({
      modelId: this.options.modelId,
      revision: this.options.revision,
      modelFilename: this.options.modelFilename,
      modelPath: this.options.modelPath,
      cacheDir: this.options.cacheDir
    })
    if (!sharedModels.has(key)) {
      const loading = loadModel(this.options).catch(err => {
        sharedModels.delete(key)
        throw err
      })
      sharedModels.set(key, loading)
    }
    this.model = await sharedModels.get(key)
  }

  async predict (audioArray) {
    if (!this.model) throw new Error('Smart Turn model is not initialized')
    const startedAt = Date.now()
    const window = truncateAudioToLastNSamples(audioArray)
    if (!window || window.length < this.minAudioSamples) {
      return {
        probability: 1,
        complete: true,
        inferenceMs: 0,
        skipped: 'short_audio'
      }
    }

    const features = await this.model.featureExtractor(window, {
      sampling_rate: SAMPLE_RATE,
      return_tensors: 'np',
      padding: 'max_length',
      max_length: WINDOW_SAMPLES,
      truncation: true,
      do_normalize: true
    })
    const raw = features.input_features.data
      ? Float32Array.from(features.input_features.data)
      : new Float32Array(features.input_features)
    const inputFeatures = new this.model.ort.Tensor('float32', raw, [1, 80, 800])
    const outputs = await this.model.session.run({ input_features: inputFeatures })
    const probability = Number(outputs.logits.data[0])

    return {
      probability,
      complete: probability >= 0.5,
      inferenceMs: Date.now() - startedAt
    }
  }
}

module.exports = {
  SmartTurnDetector,
  DEFAULT_MODEL_ID,
  DEFAULT_MODEL_REVISION,
  DEFAULT_MODEL_FILENAME,
  SAMPLE_RATE: SAMPLE_RATE,
  WINDOW_SAMPLES,
  truncateAudioToLastNSamples
}