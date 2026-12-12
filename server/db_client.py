"""Async client for the DB service (non-blocking, so it never stalls the event loop)."""

import asyncio

import aiohttp


class DBServiceError(Exception):
    def __init__(self, message: str, status: int = None):
        super().__init__(message)
        self.status = status  # HTTP status if the service answered, None if unreachable


class DBClient:
    def __init__(self, base_url: str, service_token: str, timeout: float = 5.0):
        self.base_url = base_url.rstrip("/")
        self._token = service_token
        self._timeout = aiohttp.ClientTimeout(total=timeout)
        self._session: aiohttp.ClientSession = None

    async def start(self):
        self._session = aiohttp.ClientSession(
            timeout=self._timeout,
            headers={"X-Service-Token": self._token},
            connector=aiohttp.TCPConnector(limit=200),
        )

    async def close(self):
        if self._session:
            await self._session.close()

    async def _request(self, method: str, path: str, headers=None, **kwargs):
        try:
            async with self._session.request(method, self.base_url + path, headers=headers, **kwargs) as resp:
                if resp.status >= 400:
                    raise DBServiceError(f"{method} {path} -> HTTP {resp.status}: {(await resp.text())[:200]}", resp.status)
                return await resp.json()
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            raise DBServiceError(f"{method} {path} failed: {exc!r}") from exc

    async def save_message(self, record: dict):
        """Returns (is_new, stored_row). The stored row is the original if msg_id already existed."""
        data = await self._request("POST", "/messages", json=record)
        return data["is_new"], data["message"]

    async def messages_since(self, last_id: int, limit: int = 1000):
        data = await self._request("GET", "/messages/since", params={"last_id": last_id, "limit": limit})
        return data["epoch"], data["messages"]

    async def register_signer(self, signer_id: str, public_key_pem: str):
        await self._request("POST", "/signers", json={"signer_id": signer_id, "public_key_pem": public_key_pem})

    async def signers(self) -> dict:
        return await self._request("GET", "/signers")

    async def update_presence(self, server_id: str, users: list):
        await self._request("PUT", f"/presence/{server_id}", json={"users": users})

    async def online_users(self) -> list:
        return await self._request("GET", "/users/online")

    async def reset(self, admin_token: str):
        return await self._request("POST", "/reset-state", headers={"X-Admin-Token": admin_token})
