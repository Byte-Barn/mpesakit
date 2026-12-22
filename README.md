# mpesakit

Python SDK for Safaricom's M-Pesa Daraja API. Sync and async clients for every service, with typed requests and callbacks, automatic token handling and retries.

[![Python 3.10+](https://img.shields.io/badge/python-3.10+-blue.svg)](https://www.python.org/downloads/)
[![PyPI version](https://img.shields.io/pypi/v/mpesakit.svg)](https://pypi.org/project/mpesakit)
[![Downloads](https://pepy.tech/badge/mpesakit)](https://pepy.tech/project/mpesakit)
[![Tests](https://github.com/Byte-Barn/mpesakit/actions/workflows/tests.yml/badge.svg)](https://github.com/Byte-Barn/mpesakit/actions/workflows/tests.yml)
[![License: Apache 2.0](https://img.shields.io/badge/License-Apache%202.0-green.svg)](https://opensource.org/licenses/Apache-2.0)

## Install

```bash
pip install mpesakit
```

## Quick start

Get a consumer key and secret from the [Daraja portal](https://mpesakit.bytebarn.org/getting-credentials), then set your credentials:

```bash
export MPESA_CONSUMER_KEY="your_consumer_key"
export MPESA_CONSUMER_SECRET="your_consumer_secret"
export MPESA_SHORTCODE="your_shortcode"
export MPESA_PASSKEY="your_lipa_na_mpesa_passkey"
export MPESA_PHONE_NUMBER="254712345678"
```

Send an STK Push, which asks the customer to enter their M-Pesa PIN:

```python
import os
from mpesakit import MpesaClient
from mpesakit.mpesa_express import TransactionType

client = MpesaClient(
    consumer_key=os.getenv("MPESA_CONSUMER_KEY"),
    consumer_secret=os.getenv("MPESA_CONSUMER_SECRET"),
    environment="sandbox",  # use "production" when you go live
)

response = client.stk_push(
    business_short_code=int(os.getenv("MPESA_SHORTCODE")),
    passkey=os.getenv("MPESA_PASSKEY"),
    transaction_type=TransactionType.CUSTOMER_PAYBILL_ONLINE,
    amount=250,
    party_a=os.getenv("MPESA_PHONE_NUMBER"),
    party_b=os.getenv("MPESA_SHORTCODE"),
    phone_number=os.getenv("MPESA_PHONE_NUMBER"),
    callback_url="https://yourdomain.com/mpesa/callback",
    account_reference="Order-001",
    transaction_desc="Payment for order",
)

if response.is_successful:
    print("Request accepted:", response.CheckoutRequestID)
else:
    print("Error:", response.ResponseDescription)
```

Safaricom reports the result of the payment to your `callback_url`. Validate it into a typed object with `process_stk_callback`:

```python
from fastapi import FastAPI, Request

app = FastAPI()


@app.post("/mpesa/callback")
async def mpesa_callback(request: Request):
    callback = client.process_stk_callback(await request.json())

    if callback.is_successful:
        print("Payment confirmed:", callback.Body.stkCallback.CallbackMetadata)
    else:
        print("Payment failed:", callback.Body.stkCallback.ResultDesc)

    return {"ResultCode": 0, "ResultDesc": "Accepted"}
```

Every callback type has a matching `process_*` method. See [Webhooks](https://mpesakit.bytebarn.org/webhooks-best-practices).

## Errors

```python
from mpesakit.errors import MpesaApiException

try:
    response = client.stk_push(...)
except MpesaApiException as e:
    print(e.error.error_code, e.error.error_message, e.error.status_code)
```

## Async

Use `AsyncMpesaClient` and `await` each call. As an async context manager it closes the connection pool for you:

```python
import asyncio
import os
from mpesakit import AsyncMpesaClient


async def main():
    async with AsyncMpesaClient(
        consumer_key=os.getenv("MPESA_CONSUMER_KEY"),
        consumer_secret=os.getenv("MPESA_CONSUMER_SECRET"),
        environment="sandbox",
    ) as client:
        response = await client.stk_push(...)  # same arguments as above


asyncio.run(main())
```

In a long-running app, create the client once at startup and call `await client.aclose()` on shutdown.

## Supported APIs

Each API has a sync and an async client.

| API | What it does |
|-----|--------------|
| **STK Push** and **STK Query** | Ask a customer to pay with their M-Pesa PIN, then check the result |
| **C2B** | Receive payments from customers on a paybill or till |
| **B2C** and **B2C Account Top-up** | Send money to customers or staff, and top up the account that pays them |
| **B2Pochi** | Pay a customer's Pochi La Biashara wallet ([guide](https://mpesakit.bytebarn.org/b2p)) |
| **B2B Express Checkout** | Pay another merchant, approved by a USSD push to them |
| **Business Paybill** and **Business Buy Goods** | Pay another business's paybill or till |
| **Account Balance** | Check your account balance |
| **Transaction Status** | Look up any past transaction |
| **Transaction Reversal** | Reverse a transaction made in error |
| **Dynamic QR** | Generate payment QR codes |
| **Tax Remittance** | Pay taxes to KRA |
| **Bill Manager** | Send invoices and receive payment notifications |
| **Ratiba** | Create standing orders (recurring payments) |
| **IMSI** and **Swap** | Detect recent SIM swaps before approving a payment |
| **Lipa na Bonga** | Pay with a customer's Bonga points |

Token handling is automatic, and failed network calls are retried (`max_retries`, default 3).

## Documentation

Full guides and examples for every API: **[mpesakit.bytebarn.org](https://mpesakit.bytebarn.org)**

- [Getting credentials](https://mpesakit.bytebarn.org/getting-credentials)
- [Going to production](https://mpesakit.bytebarn.org/production)
- [Webhooks and callback security](https://mpesakit.bytebarn.org/webhooks-best-practices)

## Contributing

```bash
git clone https://github.com/Byte-Barn/mpesakit.git
cd mpesakit
pip install -e ".[dev]"
pytest tests/unit
```

- Report a bug: [GitHub Issues](https://github.com/Byte-Barn/mpesakit/issues)
- Suggest a feature: [GitHub Discussions](https://github.com/Byte-Barn/mpesakit/discussions)
- Open a pull request: include tests, and update the docs for any API change
- Chat: [Discord](https://discord.gg/hNxTew523E)

Please follow PEP 8 and add type hints to new code. Questions: johnmkagunda@gmail.com

## License

[Apache 2.0](LICENSE)

## Acknowledgements

Made for the Kenyan developer community, and built on the shoulders of [`Arlus/mpesa-py`](https://github.com/Arlus/mpesa-py).
