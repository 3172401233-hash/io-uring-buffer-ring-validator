"""Exception types used by the ring protocol and acceptance gates."""


class IoRingValidatorError(RuntimeError):
    """Base class for all validator/protocol failures."""


class CapacityExceeded(IoRingValidatorError):
    """A registry, ring or memory ledger reached its configured hard limit."""


class RingFullError(CapacityExceeded):
    """A fixed-capacity ring has no free logical sequence slot."""


class RingEmptyError(IoRingValidatorError):
    """A ring pop was requested while it had no entries."""


class InvalidProtocolError(IoRingValidatorError):
    """A ring, identity or lifecycle transition violated the protocol."""


class UnknownRequestError(InvalidProtocolError):
    """A completion referenced a request that no longer exists."""


class BufferOwnershipError(InvalidProtocolError):
    """A buffer incarnation or lease did not match the current owner."""


class RequestAlreadyTerminalError(InvalidProtocolError):
    """A second effective terminal transition was attempted."""


class ShutdownInProgressError(IoRingValidatorError):
    """A new operation was submitted after runtime shutdown started."""
