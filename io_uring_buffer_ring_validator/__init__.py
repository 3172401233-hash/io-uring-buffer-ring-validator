"""Deterministic io_uring registered-buffer-ring safety validator.

The package is a zero-dependency reference model of the failure domain described
in the task: shared submission/completion rings, a registered buffer ring,
cancellation, worker exit and ring wrap.  It also contains an intentionally
unsafe legacy runtime used by the acceptance campaign to prove that the
validator can reproduce the target failure classes.
"""

from .models import Limits, RequestStatus, BufferStatus, CancellationStatus
from .runtime import SafeIoUring, RequestHandle, CancelResult
from .scenario import (
    CampaignResult,
    run_canonical_campaign,
    run_ring_wrap_campaign,
    run_thread_stress,
    run_memory_pressure,
    run_all_scenarios,
)
from .naive import run_naive_control
from .acceptance import run_acceptance

__version__ = "1.0.0"

__all__ = [
    "Limits",
    "RequestStatus",
    "BufferStatus",
    "CancellationStatus",
    "SafeIoUring",
    "RequestHandle",
    "CancelResult",
    "CampaignResult",
    "run_canonical_campaign",
    "run_ring_wrap_campaign",
    "run_thread_stress",
    "run_memory_pressure",
    "run_all_scenarios",
    "run_naive_control",
    "run_acceptance",
    "__version__",
]
