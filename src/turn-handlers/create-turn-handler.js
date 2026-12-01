const { NamoTurnHandler } = require('./namo-turn-handler')
const { PsstTurnHandler } = require('./psst-turn-handler')
const { HANDLING_EOU, normalizeHandling } = require('../stt-message-handling')

/**
 * Select turn handler from caps.
 * - PSST / JOIN / CONCAT → silence-timer PsstTurnHandler
 * - ORIGINAL / SPLIT / EXPAND → PsstTurnHandler (idle; no Namo load)
 * - EOU → NamoTurnHandler; Namo failures raise errors (no PSST fallback)
 */
const createTurnHandler = (caps, Capabilities, ctx) => {
  const turnKey = normalizeHandling((caps && caps[Capabilities.VOIP_STT_TURN_HANDLER]) || HANDLING_EOU)
  const handlingKey = normalizeHandling(caps && caps[Capabilities.VOIP_STT_MESSAGE_HANDLING])

  const usePsst = turnKey === 'PSST' ||
    handlingKey === 'PSST' ||
    handlingKey === 'JOIN' ||
    handlingKey === 'CONCAT'

  if (usePsst) {
    if (turnKey !== 'PSST') {
      ctx._info('voip_turn_handler_from_handling', {
        sessionId: ctx.sessionId,
        turnHandler: turnKey,
        handling: handlingKey,
        to: 'PSST'
      })
    }
    return new PsstTurnHandler(ctx)
  }

  // Immediate-output modes never use the semantic gate — skip Namo entirely.
  if (handlingKey === 'ORIGINAL' || handlingKey === 'SPLIT' || handlingKey === 'EXPAND') {
    return new PsstTurnHandler(ctx)
  }

  if (turnKey === 'SMART_TURN' || turnKey === 'NAMO') {
    ctx._info('voip_turn_handler_legacy_mapped', {
      sessionId: ctx.sessionId,
      from: turnKey,
      to: HANDLING_EOU
    })
  }
  return new NamoTurnHandler(ctx)
}

module.exports = { createTurnHandler }
