from mpesakit.auth import AsyncTokenManager, TokenManager
from mpesakit.http_client import AsyncHttpClient, HttpClient
from pydantic import BaseModel

from .schemas import B2PRequest, B2PResponse

class B2P(BaseModel):
    http_client: HttpClient
    token_manager: TokenManager
    def send_payment(self, request: B2PRequest) -> B2PResponse: ...

class AsyncB2P(BaseModel):
    http_client: AsyncHttpClient
    token_manager: AsyncTokenManager
    async def send_payment(self, request: B2PRequest) -> B2PResponse: ...
