"""MpesaClient: A unified client for M-PESA services."""

from functools import cached_property
from typing import TYPE_CHECKING

from mpesakit.auth import TokenManager, AsyncTokenManager
from mpesakit.http_client import MpesaHttpClient, MpesaAsyncHttpClient
from mpesakit.http_client._retry import DEFAULT_MAX_RETRIES

if TYPE_CHECKING:
    from mpesakit.services.b2b import AsyncB2BService, B2BService
    from mpesakit.services.b2c import AsyncB2CService, B2CService
    from mpesakit.services.b2p import AsyncB2PService, B2PService
    from mpesakit.services.balance import AsyncBalanceService, BalanceService
    from mpesakit.services.bill import AsyncBillService, BillService
    from mpesakit.services.c2b import AsyncC2BService, C2BService
    from mpesakit.services.dynamic_qr import (
        AsyncDynamicQRCodeService,
        DynamicQRCodeService,
    )
    from mpesakit.services.express import AsyncStkPushService, StkPushService
    from mpesakit.services.imsi import AsyncIMSIService, IMSIService
    from mpesakit.services.lipa_na_bonga import AsyncBongaService, BongaService
    from mpesakit.services.ratiba import AsyncRatibaService, RatibaService
    from mpesakit.services.reversal import AsyncReversalService, ReversalService
    from mpesakit.services.swap import AsyncSwapService, SwapService
    from mpesakit.services.tax import AsyncTaxService, TaxService
    from mpesakit.services.transaction import (
        AsyncTransactionService,
        TransactionService,
    )


class MpesaCallbackMixin:
    """Mixin providing callback payload validation helpers.

    Shared by :class:`MpesaClient` and :class:`AsyncMpesaClient`.
    """

    def process_stk_callback(self, payload):
        """Process STK Push callback payload.

        Validates and parses STK Push simulation callback data.
        """
        from mpesakit.mpesa_express.schemas import StkPushSimulateCallback

        return StkPushSimulateCallback.model_validate(payload)

    def process_stk_query_callback(self, payload):
        """Process STK Push query response payload.

        Validates and parses STK Push query response data.
        """
        from mpesakit.mpesa_express.schemas import StkPushQueryResponse

        return StkPushQueryResponse.model_validate(payload)

    def process_account_balance_callback(self, payload):
        """Process account balance callback payload.

        Validates and parses account balance query result callback.
        """
        from mpesakit.account_balance.schemas import AccountBalanceResultCallback

        return AccountBalanceResultCallback.model_validate(payload)

    def process_account_balance_timeout(self, payload):
        """Process account balance timeout callback payload.

        Validates and parses account balance query timeout notification.
        """
        from mpesakit.account_balance.schemas import AccountBalanceTimeoutCallback

        return AccountBalanceTimeoutCallback.model_validate(payload)

    def process_b2c_callback(self, payload):
        """Process B2C (Business-to-Customer callback payload.

        Validates and parses B2C payment result callback.
        """
        from mpesakit.b2c.schemas import B2CResultCallback

        return B2CResultCallback.model_validate(payload)

    def process_b2p_callback(self, payload):
        """Validate and parse a B2Pochi payment result callback."""
        from mpesakit.b2p.schemas import B2PResultCallback

        return B2PResultCallback.model_validate(payload)

    def process_b2p_timeout(self, payload):
        """Validate and parse a B2Pochi timeout notification."""
        from mpesakit.b2p.schemas import B2PTimeoutCallback

        return B2PTimeoutCallback.model_validate(payload)

    def process_b2b_callback(self, payload):
        """Process B2B Express Checkout callback payload.

        Validates and parses B2B Express Checkout response data.
        """
        from mpesakit.b2b_express_checkout.schemas import B2BExpressCheckoutCallback

        return B2BExpressCheckoutCallback.model_validate(payload)

    def process_transactions_callback(self, payload):
        """Process transaction status callback payload.

        Validates and parses transaction status query result callback.
        """
        from mpesakit.transaction_status.schemas import TransactionStatusResultCallback

        return TransactionStatusResultCallback.model_validate(payload)

    def process_bill_manager_callback(self, payload):
        """Process bill manager callback payload.

        Validates and parses bill manager payment notification.
        """
        from mpesakit.bill_manager.schemas import BillManagerPaymentNotificationRequest

        return BillManagerPaymentNotificationRequest.model_validate(payload)

    def process_tax_remittance_callback(self, payload):
        """Process tax remittance callback payload.

        Validates and parses tax remittance result callback.
        """
        from mpesakit.tax_remittance.schemas import TaxRemittanceResultCallback

        return TaxRemittanceResultCallback.model_validate(payload)

    def process_dynamic_qr_code_callback(self, payload):
        """Process dynamic QR code callback payload.

        Validates and parses dynamic QR code generation response.
        """
        from mpesakit.dynamic_qr_code.schemas import DynamicQRGenerateResponse

        return DynamicQRGenerateResponse.model_validate(payload)

    def process_ratiba_service_callback(self, payload):
        """Process Ratiba (Standing Order) callback payload.

        Validates and parses M-PESA Ratiba services callback.
        """
        from mpesakit.mpesa_ratiba.schemas import StandingOrderCallback

        return StandingOrderCallback.model_validate(payload)

    def process_reversal_callback(self, payload):
        """Process transaction reversal callback payload.

        Validates and parses transaction reversal result callback.
        """
        from mpesakit.reversal.schemas import ReversalResultCallback

        return ReversalResultCallback.model_validate(payload)


class MpesaClient(MpesaCallbackMixin):
    """Unified client for all M-PESA services."""

    def __init__(
        self,
        consumer_key: str,
        consumer_secret: str,
        environment: str = "sandbox",
        use_session: bool = False,
        max_retries: int = DEFAULT_MAX_RETRIES,
    ) -> None:
        """Initialize the client. Service facades are created on first use."""
        self.http_client = MpesaHttpClient(
            env=environment, use_session=use_session, max_retries=max_retries
        )
        self.token_manager = TokenManager(
            http_client=self.http_client,
            consumer_key=consumer_key,
            consumer_secret=consumer_secret,
        )

    @cached_property
    def express(self) -> "StkPushService":
        """M-PESA STK Push."""
        from mpesakit.services.express import StkPushService

        return StkPushService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def stk_push(self):
        """Alias for ``express.push``."""
        return self.express.push

    @cached_property
    def stk_query(self):
        """Alias for ``express.query``."""
        return self.express.query

    @cached_property
    def b2c(self) -> "B2CService":
        """M-PESA Business to Customer services."""
        from mpesakit.services.b2c import B2CService

        return B2CService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def b2p(self) -> "B2PService":
        """M-PESA Business to Pochi services."""
        from mpesakit.services.b2p import B2PService

        return B2PService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def b2b(self) -> "B2BService":
        """M-PESA Business to Business services."""
        from mpesakit.services.b2b import B2BService

        return B2BService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def transactions(self) -> "TransactionService":
        """M-PESA Transaction status services."""
        from mpesakit.services.transaction import TransactionService

        return TransactionService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def tax(self) -> "TaxService":
        """M-PESA Tax services."""
        from mpesakit.services.tax import TaxService

        return TaxService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def balance(self) -> "BalanceService":
        """M-PESA Account balance services."""
        from mpesakit.services.balance import BalanceService

        return BalanceService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def reversal(self) -> "ReversalService":
        """M-PESA Transaction reversal services."""
        from mpesakit.services.reversal import ReversalService

        return ReversalService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def bill(self) -> "BillService":
        """M-PESA Bill services."""
        from mpesakit.services.bill import BillService

        return BillService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def dynamic_qr(self) -> "DynamicQRCodeService":
        """M-PESA Dynamic QR services."""
        from mpesakit.services.dynamic_qr import DynamicQRCodeService

        return DynamicQRCodeService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def c2b(self) -> "C2BService":
        """M-PESA Customer to Business services."""
        from mpesakit.services.c2b import C2BService

        return C2BService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def ratiba(self) -> "RatibaService":
        """M-PESA Ratiba services."""
        from mpesakit.services.ratiba import RatibaService

        return RatibaService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def imsi(self) -> "IMSIService":
        """M-PESA IMSI services."""
        from mpesakit.services.imsi import IMSIService

        return IMSIService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def swap(self) -> "SwapService":
        """M-PESA Swap services."""
        from mpesakit.services.swap import SwapService

        return SwapService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def bonga(self) -> "BongaService":
        """M-PESA Lipa Na Bonga loyalty point services."""
        from mpesakit.services.lipa_na_bonga import BongaService

        return BongaService(
            http_client=self.http_client, token_manager=self.token_manager
        )


class AsyncMpesaClient(MpesaCallbackMixin):
    """Unified async client for all M-PESA services."""

    def __init__(
        self,
        consumer_key: str,
        consumer_secret: str,
        environment: str = "sandbox",
        max_retries: int = DEFAULT_MAX_RETRIES,
    ) -> None:
        """Initialize the client. Service facades are created on first use."""
        self.http_client = MpesaAsyncHttpClient(
            env=environment, max_retries=max_retries
        )
        self.token_manager = AsyncTokenManager(
            http_client=self.http_client,
            consumer_key=consumer_key,
            consumer_secret=consumer_secret,
        )

    @cached_property
    def express(self) -> "AsyncStkPushService":
        """M-PESA STK Push."""
        from mpesakit.services.express import AsyncStkPushService

        return AsyncStkPushService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def stk_push(self):
        """Alias for ``express.push``."""
        return self.express.push

    @cached_property
    def stk_query(self):
        """Alias for ``express.query``."""
        return self.express.query

    @cached_property
    def b2c(self) -> "AsyncB2CService":
        """M-PESA Business to Customer services."""
        from mpesakit.services.b2c import AsyncB2CService

        return AsyncB2CService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def b2p(self) -> "AsyncB2PService":
        """M-PESA Business to Pochi services."""
        from mpesakit.services.b2p import AsyncB2PService

        return AsyncB2PService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def b2b(self) -> "AsyncB2BService":
        """M-PESA Business to Business services."""
        from mpesakit.services.b2b import AsyncB2BService

        return AsyncB2BService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def transactions(self) -> "AsyncTransactionService":
        """M-PESA Transaction status services."""
        from mpesakit.services.transaction import AsyncTransactionService

        return AsyncTransactionService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def tax(self) -> "AsyncTaxService":
        """M-PESA Tax services."""
        from mpesakit.services.tax import AsyncTaxService

        return AsyncTaxService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def balance(self) -> "AsyncBalanceService":
        """M-PESA Account balance services."""
        from mpesakit.services.balance import AsyncBalanceService

        return AsyncBalanceService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def reversal(self) -> "AsyncReversalService":
        """M-PESA Transaction reversal services."""
        from mpesakit.services.reversal import AsyncReversalService

        return AsyncReversalService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def bill(self) -> "AsyncBillService":
        """M-PESA Bill services."""
        from mpesakit.services.bill import AsyncBillService

        return AsyncBillService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def dynamic_qr(self) -> "AsyncDynamicQRCodeService":
        """M-PESA Dynamic QR services."""
        from mpesakit.services.dynamic_qr import AsyncDynamicQRCodeService

        return AsyncDynamicQRCodeService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def c2b(self) -> "AsyncC2BService":
        """M-PESA Customer to Business services."""
        from mpesakit.services.c2b import AsyncC2BService

        return AsyncC2BService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def ratiba(self) -> "AsyncRatibaService":
        """M-PESA Ratiba services."""
        from mpesakit.services.ratiba import AsyncRatibaService

        return AsyncRatibaService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def imsi(self) -> "AsyncIMSIService":
        """M-PESA IMSI services."""
        from mpesakit.services.imsi import AsyncIMSIService

        return AsyncIMSIService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def swap(self) -> "AsyncSwapService":
        """M-PESA Swap services."""
        from mpesakit.services.swap import AsyncSwapService

        return AsyncSwapService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    @cached_property
    def bonga(self) -> "AsyncBongaService":
        """M-PESA Lipa Na Bonga loyalty point services."""
        from mpesakit.services.lipa_na_bonga import AsyncBongaService

        return AsyncBongaService(
            http_client=self.http_client, token_manager=self.token_manager
        )

    async def __aenter__(self):
        await self.http_client.__aenter__()
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.http_client.__aexit__(exc_type, exc_val, exc_tb)

    async def aclose(self) -> None:
        """Close the underlying HTTP client connection pool."""
        await self.http_client.aclose()
