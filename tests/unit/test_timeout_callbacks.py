"""Every QueueTimeOutURL schema must accept the payload Safaricom sends (issue #23)."""

import pytest

from mpesakit.account_balance import (
    AccountBalanceTimeoutCallback,
    AccountBalanceTimeoutCallbackResponse,
)
from mpesakit.b2c import B2CTimeoutCallback, B2CTimeoutCallbackResponse
from mpesakit.b2c_account_top_up import (
    B2CAccountTopUpTimeoutCallback,
    B2CAccountTopUpTimeoutCallbackResponse,
)
from mpesakit.business_buy_goods import (
    BusinessBuyGoodsTimeoutCallback,
    BusinessBuyGoodsTimeoutCallbackResponse,
)
from mpesakit.business_paybill import (
    BusinessPayBillTimeoutCallback,
    BusinessPayBillTimeoutCallbackResponse,
)
from mpesakit.reversal import ReversalTimeoutCallback, ReversalTimeoutCallbackResponse
from mpesakit.tax_remittance import (
    TaxRemittanceTimeoutCallback,
    TaxRemittanceTimeoutCallbackResponse,
)
from mpesakit.transaction_status import (
    TransactionStatusTimeoutCallback,
    TransactionStatusTimeoutCallbackResponse,
)

SCHEMAS = [
    (AccountBalanceTimeoutCallback, AccountBalanceTimeoutCallbackResponse),
    (B2CTimeoutCallback, B2CTimeoutCallbackResponse),
    (B2CAccountTopUpTimeoutCallback, B2CAccountTopUpTimeoutCallbackResponse),
    (BusinessBuyGoodsTimeoutCallback, BusinessBuyGoodsTimeoutCallbackResponse),
    (BusinessPayBillTimeoutCallback, BusinessPayBillTimeoutCallbackResponse),
    (ReversalTimeoutCallback, ReversalTimeoutCallbackResponse),
    (TaxRemittanceTimeoutCallback, TaxRemittanceTimeoutCallbackResponse),
    (TransactionStatusTimeoutCallback, TransactionStatusTimeoutCallbackResponse),
]
IDS = [callback.__name__ for callback, _ in SCHEMAS]


def timeout_payload(result_code):
    """Build the timeout notification Safaricom posts to QueueTimeOutURL."""
    return {
        "Result": {
            "ResultType": 1,
            "ResultCode": result_code,
            "ResultDesc": "The service request timed out.",
            "OriginatorConversationID": "16917-22577599-3",
            "ConversationID": "AG_20200206_00005e091a8ec6b9eac5",
        }
    }


@pytest.mark.parametrize("result_code", [1, "1"], ids=["numeric", "text"])
@pytest.mark.parametrize("callback,_response", SCHEMAS, ids=IDS)
def test_timeout_callback_accepts_numeric_and_text_result_code(
    callback, _response, result_code
):
    """A timeout payload is accepted whether ResultCode is a number or text."""
    parsed = callback.model_validate(timeout_payload(result_code))

    assert str(parsed.Result.ResultCode) == "1"
    assert parsed.Result.OriginatorConversationID == "16917-22577599-3"


@pytest.mark.parametrize("callback,_response", SCHEMAS, ids=IDS)
def test_timeout_callback_example_describes_a_timeout(callback, _response):
    """The documented example shows a timeout, not a successful result."""
    example = callback.model_config["json_schema_extra"]["example"]["Result"]

    assert callback.model_validate({"Result": example})
    assert example["ResultType"] == 1
    assert "timed out" in example["ResultDesc"]


@pytest.mark.parametrize("callback,response", SCHEMAS, ids=IDS)
def test_timeout_response_acknowledges_by_default(callback, response):
    """The default reply to Safaricom is a success acknowledgement."""
    ack = response()

    assert ack.ResultCode == 0
    assert "Timeout notification received" in ack.ResultDesc
