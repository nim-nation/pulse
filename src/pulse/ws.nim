## pulse/ws — RFC 6455 over any `Reader`/`Writer`.
##
## The core knows no HTTP server and no WebSocket pair: a reader and a writer
## are separate halves, so a runtime can park one and wake the other.

import ./ws/types
import ./ws/frame
import ./ws/codec
import ./ws/handshake

export types.Role, types.Opcode, types.Kind, types.Frame, types.FrameHeader,
       types.WsHeader, types.WsHeaders, types.wscNormal, types.wscGoingAway,
       types.wscProtocolError, types.wscUnsupported, types.wscNoStatus,
       types.wscAbnormal, types.wscInvalidPayload, types.wscPolicy,
       types.wscTooBig, types.wscExtension, types.wscInternalError,
       types.wscTryAgain, types.wscTlsError, types.DefaultMaxMessage,
       types.WsVersion,
       types.isValidUtf8, types.isSendableCloseCode, types.get, types.has,
       types.add
export frame.applyMask, frame.parseFrameHeader, frame.frameHeader,
       frame.frameHeaderLen, frame.fillHeader, frame.fillFrame
export codec.FrameReader, codec.FrameWriter, codec.initFrameReader,
       codec.initFrameWriter, codec.readFrame, codec.recv, codec.sendFrame,
       codec.send, codec.flush, codec.close, codec.abort, codec.safeClose,
       codec.renew,
       codec.buffered, codec.lastError, codec.deadline, codec.renew
export handshake.HandshakeRequest, handshake.Handshake, handshake.HandshakeError,
       handshake.heOk, handshake.heMethod, handshake.heVersion,
       handshake.heUpgrade, handshake.heConnection, handshake.heVersionHeader,
       handshake.heKey,
       handshake.negotiate, handshake.responseHeaders, handshake.statusFor,
       handshake.messageFor, handshake.hasToken, handshake.acceptValue,
       handshake.isValidKey
