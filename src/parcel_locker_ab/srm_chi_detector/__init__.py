"""M4: Sample Ratio Mismatch (SRM) chi-square detector with stable LogSumExp/Softmax."""

from parcel_locker_ab.srm_chi_detector.contracts import (
    BucketSrmDiagnostic,
    SrmAuditResult,
    SrmStatus,
    SrmThresholds,
)
from parcel_locker_ab.srm_chi_detector.service import (
    SrmChiDetectorService,
    chi_square_survival_p_value,
    stable_logsumexp,
    stable_softmax,
)

__all__ = [
    "BucketSrmDiagnostic",
    "SrmAuditResult",
    "SrmChiDetectorService",
    "SrmStatus",
    "SrmThresholds",
    "chi_square_survival_p_value",
    "stable_logsumexp",
    "stable_softmax",
]
