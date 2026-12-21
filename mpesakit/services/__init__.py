"""Service facades, imported on first access (PEP 562)."""

from importlib import import_module
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .b2b import B2BService, AsyncB2BService
    from .b2c import B2CService, AsyncB2CService
    from .b2p import B2PService, AsyncB2PService
    from .balance import BalanceService, AsyncBalanceService
    from .bill import BillService, AsyncBillService
    from .c2b import C2BService, AsyncC2BService
    from .dynamic_qr import DynamicQRCodeService, AsyncDynamicQRCodeService
    from .express import StkPushService, AsyncStkPushService
    from .imsi import IMSIService, AsyncIMSIService
    from .lipa_na_bonga import BongaService, AsyncBongaService
    from .ratiba import RatibaService, AsyncRatibaService
    from .reversal import ReversalService, AsyncReversalService
    from .swap import SwapService, AsyncSwapService
    from .tax import TaxService, AsyncTaxService
    from .transaction import TransactionService, AsyncTransactionService

_MODULES = {
    "B2BService": "b2b",
    "AsyncB2BService": "b2b",
    "B2CService": "b2c",
    "AsyncB2CService": "b2c",
    "B2PService": "b2p",
    "AsyncB2PService": "b2p",
    "BalanceService": "balance",
    "AsyncBalanceService": "balance",
    "BillService": "bill",
    "AsyncBillService": "bill",
    "C2BService": "c2b",
    "AsyncC2BService": "c2b",
    "DynamicQRCodeService": "dynamic_qr",
    "AsyncDynamicQRCodeService": "dynamic_qr",
    "StkPushService": "express",
    "AsyncStkPushService": "express",
    "IMSIService": "imsi",
    "AsyncIMSIService": "imsi",
    "BongaService": "lipa_na_bonga",
    "AsyncBongaService": "lipa_na_bonga",
    "RatibaService": "ratiba",
    "AsyncRatibaService": "ratiba",
    "ReversalService": "reversal",
    "AsyncReversalService": "reversal",
    "SwapService": "swap",
    "AsyncSwapService": "swap",
    "TaxService": "tax",
    "AsyncTaxService": "tax",
    "TransactionService": "transaction",
    "AsyncTransactionService": "transaction",
}

__all__ = [
    "B2BService",
    "AsyncB2BService",
    "B2CService",
    "AsyncB2CService",
    "B2PService",
    "AsyncB2PService",
    "BalanceService",
    "AsyncBalanceService",
    "BillService",
    "AsyncBillService",
    "C2BService",
    "AsyncC2BService",
    "DynamicQRCodeService",
    "AsyncDynamicQRCodeService",
    "IMSIService",
    "AsyncIMSIService",
    "BongaService",
    "AsyncBongaService",
    "StkPushService",
    "AsyncStkPushService",
    "RatibaService",
    "AsyncRatibaService",
    "ReversalService",
    "AsyncReversalService",
    "SwapService",
    "AsyncSwapService",
    "TaxService",
    "AsyncTaxService",
    "TransactionService",
    "AsyncTransactionService",
]


def __getattr__(name: str):
    """Import a facade class, or a facade submodule, when first asked for."""
    if name in _MODULES:
        value = getattr(import_module(f".{_MODULES[name]}", __name__), name)
    elif name in _MODULES.values():
        value = import_module(f".{name}", __name__)
    else:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
