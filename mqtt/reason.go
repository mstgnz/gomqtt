package mqtt

import (
	"errors"
	"fmt"
	"slices"
)

// Reason codes of MQTT 5, section 2.4. From 0x80 on they report an error.
const (
	ReasonSuccess                 = 0x00 // also a normal disconnection and granted QoS 0
	ReasonGrantedQoS1             = 0x01
	ReasonGrantedQoS2             = 0x02
	ReasonDisconnectWithWill      = 0x04
	ReasonNoMatchingSubscribers   = 0x10
	ReasonNoSubscriptionExisted   = 0x11
	ReasonContinueAuthentication  = 0x18
	ReasonReauthenticate          = 0x19
	ReasonUnspecifiedError        = 0x80
	ReasonMalformedPacket         = 0x81
	ReasonProtocolError           = 0x82
	ReasonImplementationError     = 0x83
	ReasonUnsupportedVersion      = 0x84
	ReasonClientIDNotValid        = 0x85
	ReasonBadUsernameOrPassword   = 0x86
	ReasonNotAuthorized           = 0x87
	ReasonServerUnavailable       = 0x88
	ReasonServerBusy              = 0x89
	ReasonBanned                  = 0x8A
	ReasonServerShuttingDown      = 0x8B
	ReasonBadAuthMethod           = 0x8C
	ReasonKeepAliveTimeout        = 0x8D
	ReasonSessionTakenOver        = 0x8E
	ReasonTopicFilterInvalid      = 0x8F
	ReasonTopicNameInvalid        = 0x90
	ReasonPacketIDInUse           = 0x91
	ReasonPacketIDNotFound        = 0x92
	ReasonReceiveMaximumExceeded  = 0x93
	ReasonTopicAliasInvalid       = 0x94
	ReasonPacketTooLarge          = 0x95
	ReasonMessageRateTooHigh      = 0x96
	ReasonQuotaExceeded           = 0x97
	ReasonAdministrativeAction    = 0x98
	ReasonPayloadFormatInvalid    = 0x99
	ReasonRetainNotSupported      = 0x9A
	ReasonQoSNotSupported         = 0x9B
	ReasonUseAnotherServer        = 0x9C
	ReasonServerMoved             = 0x9D
	ReasonSharedNotSupported      = 0x9E
	ReasonConnectionRateExceeded  = 0x9F
	ReasonMaximumConnectTime      = 0xA0
	ReasonSubscriptionIDsDisabled = 0xA1
	ReasonWildcardsNotSupported   = 0xA2
)

// reasonsOf lists the codes that each packet may carry (table 2-6).
var reasonsOf = map[byte][]byte{
	CONNACK: {
		ReasonSuccess, ReasonUnspecifiedError, ReasonMalformedPacket, ReasonProtocolError, ReasonImplementationError,
		ReasonUnsupportedVersion, ReasonClientIDNotValid, ReasonBadUsernameOrPassword, ReasonNotAuthorized,
		ReasonServerUnavailable, ReasonServerBusy, ReasonBanned, ReasonBadAuthMethod, ReasonTopicNameInvalid,
		ReasonPacketTooLarge, ReasonQuotaExceeded, ReasonPayloadFormatInvalid, ReasonRetainNotSupported,
		ReasonQoSNotSupported, ReasonUseAnotherServer, ReasonServerMoved, ReasonConnectionRateExceeded,
	},
	PUBACK:  publishReasons,
	PUBREC:  publishReasons,
	PUBREL:  {ReasonSuccess, ReasonPacketIDNotFound},
	PUBCOMP: {ReasonSuccess, ReasonPacketIDNotFound},
	SUBACK: {
		ReasonSuccess, ReasonGrantedQoS1, ReasonGrantedQoS2, ReasonUnspecifiedError, ReasonImplementationError,
		ReasonNotAuthorized, ReasonTopicFilterInvalid, ReasonPacketIDInUse, ReasonQuotaExceeded,
		ReasonSharedNotSupported, ReasonSubscriptionIDsDisabled, ReasonWildcardsNotSupported,
	},
	UNSUBACK: {
		ReasonSuccess, ReasonNoSubscriptionExisted, ReasonUnspecifiedError, ReasonImplementationError,
		ReasonNotAuthorized, ReasonTopicFilterInvalid, ReasonPacketIDInUse,
	},
	DISCONNECT: {
		ReasonSuccess, ReasonDisconnectWithWill, ReasonUnspecifiedError, ReasonMalformedPacket, ReasonProtocolError,
		ReasonImplementationError, ReasonNotAuthorized, ReasonServerBusy, ReasonServerShuttingDown, ReasonBadAuthMethod,
		ReasonKeepAliveTimeout, ReasonSessionTakenOver, ReasonTopicFilterInvalid, ReasonTopicNameInvalid,
		ReasonReceiveMaximumExceeded, ReasonTopicAliasInvalid, ReasonPacketTooLarge, ReasonMessageRateTooHigh,
		ReasonQuotaExceeded, ReasonAdministrativeAction, ReasonPayloadFormatInvalid, ReasonRetainNotSupported,
		ReasonQoSNotSupported, ReasonUseAnotherServer, ReasonServerMoved, ReasonSharedNotSupported,
		ReasonConnectionRateExceeded, ReasonMaximumConnectTime, ReasonSubscriptionIDsDisabled, ReasonWildcardsNotSupported,
	},
	AUTH: {ReasonSuccess, ReasonContinueAuthentication, ReasonReauthenticate},
}

var publishReasons = []byte{
	ReasonSuccess, ReasonNoMatchingSubscribers, ReasonUnspecifiedError, ReasonImplementationError, ReasonNotAuthorized,
	ReasonTopicNameInvalid, ReasonPacketIDInUse, ReasonQuotaExceeded, ReasonPayloadFormatInvalid,
}

func validReason(packetType, code byte) bool { return slices.Contains(reasonsOf[packetType], code) }

// connectReason translates a CONNACK code of MQTT 3.1.1.
func connectReason(code byte) byte {
	switch code {
	case ConnAccepted:
		return ReasonSuccess
	case ConnRefusedUnacceptableProtocol:
		return ReasonUnsupportedVersion
	case ConnRefusedIdentifierRejected:
		return ReasonClientIDNotValid
	case ConnRefusedServerUnavailable:
		return ReasonServerUnavailable
	case ConnRefusedBadUsernameOrPassword:
		return ReasonBadUsernameOrPassword
	case ConnRefusedNotAuthorized:
		return ReasonNotAuthorized
	default:
		return ReasonUnspecifiedError
	}
}

// reasonError is an error with the code that an MQTT 5 client gets for it.
type reasonError struct {
	code byte
	err  error
}

func (e *reasonError) Error() string { return e.err.Error() }
func (e *reasonError) Unwrap() error { return e.err }

// connectErrorV5 marks a wrong CONNECT of MQTT 5. That client gets an answer, others do not.
type connectErrorV5 struct{ err error }

func (e *connectErrorV5) Error() string { return e.err.Error() }
func (e *connectErrorV5) Unwrap() error { return e.err }

// protocolError reports a packet that can be read but breaks a rule.
func protocolError(reason string) error {
	return &reasonError{ReasonProtocolError, fmt.Errorf("%w: %s", ErrInvalidPacket, reason)}
}

// reasonOf returns the code for an error of the packet reader or of a handler.
func reasonOf(err error) byte {
	if e, ok := errors.AsType[*reasonError](err); ok {
		return e.code
	}
	switch {
	case errors.Is(err, ErrPacketTooLarge):
		return ReasonPacketTooLarge
	case errors.Is(err, ErrInvalidPacket):
		return ReasonMalformedPacket
	default:
		return ReasonUnspecifiedError
	}
}
