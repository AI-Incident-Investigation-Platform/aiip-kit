import asyncio
import time
import uuid
from types import SimpleNamespace

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from aiip_kit.errors import DependencyUnavailableError, NotAuthenticatedError, PermissionDeniedError
from aiip_kit.service_auth import jwks
from aiip_kit.service_auth.fake import FakeServiceTokenProvider, FakeServiceTokenVerifier
from aiip_kit.service_auth.jwks import JwksKeys, StaticKeys
from aiip_kit.service_auth.provider import AuthServiceTokenProvider
from aiip_kit.service_auth.verifier import JwtServiceTokenVerifier

KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
VERIFIER = JwtServiceTokenVerifier(StaticKeys({"k1": KEY.public_key()}), audience="projects")


def sign(**claims: object) -> str:
    now = int(time.time())
    payload = {
        "iss": "auth",
        "aud": "projects",
        "sub": "incidents",
        "token_use": "service",
        "scope": "projects.acl.read",
        "iat": now,
        "exp": now + 300,
        "jti": str(uuid.uuid4()),
    } | claims
    return jwt.encode(payload, KEY, algorithm="RS256", headers={"kid": "k1"})


async def test_service_token_with_scope_passes() -> None:
    identity = await VERIFIER.verify(f"Bearer {sign()}", "projects.acl.read")

    assert identity.service == "incidents"
    assert identity.scopes == {"projects.acl.read"}


async def test_missing_scope_is_forbidden() -> None:
    with pytest.raises(PermissionDeniedError):
        await VERIFIER.verify(f"Bearer {sign()}", "projects.tokens.read")


@pytest.mark.parametrize("mode", ["down", "cancel", "shape", "invalid"])
async def test_jwks_recovery(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    now = 0
    monkeypatch.setattr(jwks, "time", SimpleNamespace(monotonic=lambda: now))
    started, waiting, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
    calls = 0
    public = jwt.algorithms.RSAAlgorithm.to_jwk(KEY.public_key(), as_dict=True)

    async def fetch(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            started.set()
            await release.wait()
            if mode == "shape":
                return httpx.Response(200, json={"keys": {}})
            if mode == "invalid":
                return httpx.Response(200, json={"keys": [{"kty": "RSA"}]})
            raise httpx.ConnectError("offline")
        if calls == 2:
            return httpx.Response(200, json={"keys": [{**public, "kid": "k1"}]})
        if calls == 3:
            return httpx.Response(503)
        return httpx.Response(200, json={"keys": []})

    async with httpx.AsyncClient(transport=httpx.MockTransport(fetch)) as http, asyncio.timeout(5):
        keys = JwksKeys(http, "http://auth/jwks")
        verifier = JwtServiceTokenVerifier(keys, "projects")
        token = f"Bearer {sign()}"

        async def verify() -> None:
            waiting.set()
            await verifier.verify(token, "projects.acl.read")

        first = asyncio.create_task(verify())
        await started.wait()
        waiting.clear()
        waiter = asyncio.create_task(verify())
        await waiting.wait()
        if mode == "cancel":
            first.cancel()
        release.set()
        error = asyncio.CancelledError if mode == "cancel" else DependencyUnavailableError
        with pytest.raises(error):
            await first
        with pytest.raises(DependencyUnavailableError, match="auth"):
            await waiter
        with pytest.raises(DependencyUnavailableError):
            await keys.get("other")
        assert calls == 1
        now += 30
        await asyncio.gather(verify(), verify())
        assert await keys.get("other") is None
        assert calls == 2
        now += 30
        for _ in range(2):
            with pytest.raises(DependencyUnavailableError):
                await keys.get("other")
            await verify()
        assert calls == 3
        now += 30
        assert await keys.get("other") is None
        with pytest.raises(NotAuthenticatedError):
            await verify()
        assert calls == 4


@pytest.mark.parametrize(
    "fields",
    [{"kid": 7}, {"kid": None}, {"kid": ""}, {}],
    ids=["number", "null", "empty", "missing"],
)
async def test_jwks_invalid_kid_preserves_keys(
    monkeypatch: pytest.MonkeyPatch, fields: dict[str, object]
) -> None:
    now = 0
    monkeypatch.setattr(jwks, "time", SimpleNamespace(monotonic=lambda: now))
    public = jwt.algorithms.RSAAlgorithm.to_jwk(KEY.public_key(), as_dict=True)
    rotated = {**public, "kid": "new"}
    calls = 0

    async def fetch(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(200, json={"keys": [{**public, "kid": "old"}]})
        if calls == 2:
            return httpx.Response(200, json={"keys": [rotated, {**public, **fields}]})
        return httpx.Response(200, json={"keys": [rotated]})

    async with httpx.AsyncClient(transport=httpx.MockTransport(fetch)) as http:
        keys = JwksKeys(http, "http://auth/jwks")
        previous = await keys.get("old")
        assert previous is not None
        now += 30
        for _ in range(2):
            with pytest.raises(DependencyUnavailableError, match="auth"):
                await keys.get("new")
            assert await keys.get("old") is previous
        assert calls == 2
        now += 30
        assert await keys.get("new") is not None
        assert await keys.get("old") is None
        assert calls == 3


@pytest.mark.parametrize(
    "claims",
    [
        {"token_use": None},  # пользовательский токен
        {"sid": "session"},
        {"aud": "users"},
        {"exp": int(time.time()) - 10},
    ],
)
async def test_not_a_service_token_for_us_is_rejected(claims: dict[str, object]) -> None:
    token = sign(**claims)

    with pytest.raises(NotAuthenticatedError):
        await VERIFIER.verify(f"Bearer {token}", "projects.acl.read")


async def test_provider_caches_token_per_audience_and_scopes() -> None:
    issued: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        form = dict(httpx.QueryParams(request.content.decode()))
        issued.append(form)
        return httpx.Response(200, json={"access_token": f"t{len(issued)}", "expires_in": 300})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = AuthServiceTokenProvider(client, "http://auth", "incidents", "secret")
        first = await provider.token("projects", ["projects.acl.read"])
        again = await provider.token("projects", ["projects.acl.read"])
        other = await provider.token("users", ["users.lookup"])

    assert first == again == "t1"
    assert other == "t2"
    assert issued[0] == {
        "grant_type": "client_credentials",
        "audience": "projects",
        "scope": "projects.acl.read",
    }


async def test_fake_pair_understands_each_other() -> None:
    token = await FakeServiceTokenProvider("incidents").token("projects", ["projects.acl.read"])
    verifier = FakeServiceTokenVerifier("projects")

    identity = await verifier.verify(f"Bearer {token}", "projects.acl.read")

    assert identity.service == "incidents"
    with pytest.raises(NotAuthenticatedError):
        await FakeServiceTokenVerifier("users").verify(f"Bearer {token}", "projects.acl.read")
