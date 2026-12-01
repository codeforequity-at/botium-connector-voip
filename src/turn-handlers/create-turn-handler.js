const { NamoTurnHandler } = require('./namo-turn-handler')
const { PsstTurnHandler } = require('./psst-turn-handler')
const { HANDLING_EOU } = require('../stt-message-handling')

/**
 * Select turn handler from caps.
 * - PSST / JOIN / CONCAT (message handling or turn handler) → silence-timer PsstTurnHandler
 * - EOU (default) → NamoTurnHandler; Namo failures raise errors (no PSST fallback)
 */
const createTurnHandler = (caps, Capabilities, ctx) => {
  const turnKey = String((caps && caps[Capabilities.VOIP_STT_TURN_HANDLER]) || HANDLING_EOU).toUpperCase()
  const handlingKey = String((caps && caps[Capabilities.VOIP_STT_MESSAGE_HANDLING]) || '').toUpperCase()

  // UI historically sets TURN_HANDLER=EOU always; honour MESSAGE_HANDLING=PSST/JOIN.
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
