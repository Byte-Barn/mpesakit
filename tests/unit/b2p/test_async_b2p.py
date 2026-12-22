"""Async B2Pochi request, facade and unified client regression tests."""

import asyncio

import pytest
from pydantic import ValidationError

from mpesakit import AsyncMpesaClient, MpesaClient
from mpesakit.b2p import (
    AsyncB2P,
    B2PRequest,
    B2PResponse,
    B2PResultCallback,
    B2PTimeoutCallback,
)
from mpesakit.services import AsyncB2PService, B2PService


@pytest.fixture
def payment():
    """Return synthetic facade arguments without real payment credentials."""
    return {
        "originator_conversation_id": "test-b2p-request",
        "initiator_name": "testapi",
        "security_credential": "synthetic-credential",
        "amount": 10,
        "party_a": "600992",
        "party_b": "0700000000",
        "remarks": "Test payment",
        "queue_timeout_url": "https://example.com/timeout",
        "result_url": "https://example.com/result",
    }


@pytest.fixture
def acknowledgement():
    """Return a synthetic Daraja request acknowledgement."""
    return {
        "OriginatorConversationID": "test-b2p-request",
        "ConversationID": "test-conversation",
        "ResponseCode": "0",
        "ResponseDescription": "Accept the service request successfully.",
    }


@pytest.fixture
def async_b2p(mock_async_http_client, mock_async_token_manager):
    """Construct the async client with isolated transport and token mocks."""
    return AsyncB2P(
        http_client=mock_async_http_client,
        token_manager=mock_async_token_manager,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("occasion", [None, "Invoice payment"])
async def test_async_facade_sends_validated_payment(
    mock_async_http_client, mock_async_token_manager, payment, acknowledgement, occasion
):
    """Await authentication and transport and preserve Daraja field spelling."""
    service = AsyncB2PService(mock_async_http_client, mock_async_token_manager)
    mock_async_http_client.post.return_value = acknowledgement

    result = await service.send_payment(
        **payment, occasion=occasion, unexpected_field="ignored"
    )

    assert isinstance(result, B2PResponse)
    assert result.is_successful
    mock_async_token_manager.get_token.assert_awaited_once_with()
    payload = mock_async_http_client.post.call_args.kwargs["json"]
    assert payload["PartyB"] == 254700000000
    assert payload["PartyA"] == 600992
    assert payload["CommandID"] == "BusinessPayToPochi"
    assert "unexpected_field" not in payload
    if occasion is None:
        assert "Occassion" not in payload
    else:
        assert payload["Occassion"] == occasion
    mock_async_http_client.post.assert_awaited_once_with(
        "/mpesa/b2pochi/v1/paymentrequest",
        json=payload,
        headers={
            "Authorization": "Bearer test_token",
            "Content-Type": "application/json",
        },
    )


@pytest.mark.asyncio
async def test_async_direct_client_returns_acknowledgement(
    async_b2p, mock_async_http_client, acknowledgement
):
    """Support the direct request-model API as well as the facade."""
    request = B2PRequest.model_validate(
        B2PRequest.model_config["json_schema_extra"]["example"]
    )
    mock_async_http_client.post.return_value = acknowledgement
    result = await async_b2p.send_payment(request)
    assert result.ConversationID == "test-conversation"
    assert mock_async_http_client.post.call_args.kwargs["json"] == request.model_dump(
        by_alias=True, exclude_none=True
    )


@pytest.mark.asyncio
async def test_async_auth_failure_does_not_submit_payment(
    mock_async_http_client, mock_async_token_manager, payment
):
    """Stop before payment submission when token acquisition fails."""
    mock_async_token_manager.get_token.side_effect = RuntimeError("Token unavailable")
    service = AsyncB2PService(mock_async_http_client, mock_async_token_manager)
    with pytest.raises(RuntimeError, match="Token unavailable"):
        await service.send_payment(**payment)
    mock_async_http_client.post.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "error", [RuntimeError("Transport failed"), asyncio.CancelledError()]
)
async def test_async_submission_propagates_failure(
    mock_async_http_client, mock_async_token_manager, payment, error
):
    """Propagate transport failures and cancellation without facade retries."""
    mock_async_http_client.post.side_effect = error
    service = AsyncB2PService(mock_async_http_client, mock_async_token_manager)
    with pytest.raises(type(error)):
        await service.send_payment(**payment)
    mock_async_http_client.post.assert_awaited_once()


@pytest.mark.asyncio
async def test_async_invalid_request_never_reaches_transport(
    mock_async_http_client, mock_async_token_manager, payment
):
    """Apply the synchronous request validation before any async I/O."""
    payment["party_b"] = "invalid"
    service = AsyncB2PService(mock_async_http_client, mock_async_token_manager)
    with pytest.raises(ValidationError):
        await service.send_payment(**payment)
    mock_async_token_manager.get_token.assert_not_awaited()
    mock_async_http_client.post.assert_not_awaited()


@pytest.mark.asyncio
async def test_async_invalid_response_is_rejected(
    mock_async_http_client, mock_async_token_manager, payment
):
    """Reject malformed provider acknowledgements instead of reporting success."""
    mock_async_http_client.post.return_value = {}
    service = AsyncB2PService(mock_async_http_client, mock_async_token_manager)
    with pytest.raises(ValidationError):
        await service.send_payment(**payment)


@pytest.mark.parametrize(
    ("client_type", "service_type"),
    [(MpesaClient, B2PService), (AsyncMpesaClient, AsyncB2PService)],
)
def test_unified_b2p_service_is_lazy_cached_and_shares_dependencies(
    client_type, service_type
):
    """Preserve upstream lazy loading and reuse each client's token and transport."""
    client = client_type("synthetic-key", "synthetic-secret")
    assert "b2p" not in client.__dict__
    service = client.b2p
    assert isinstance(service, service_type)
    assert client.b2p is service
    assert service.http_client is client.http_client
    assert service.token_manager is client.token_manager


@pytest.mark.parametrize("client_type", [MpesaClient, AsyncMpesaClient])
def test_unified_clients_parse_b2p_callbacks(client_type):
    """Expose result and timeout parsing on both clients without HTTP requests."""
    client = client_type("synthetic-key", "synthetic-secret")
    result_payload = B2PResultCallback.model_config["json_schema_extra"]["example"]
    timeout_payload = B2PTimeoutCallback.model_config["json_schema_extra"]["example"]
    assert isinstance(client.process_b2p_callback(result_payload), B2PResultCallback)
    assert isinstance(client.process_b2p_timeout(timeout_payload), B2PTimeoutCallback)
