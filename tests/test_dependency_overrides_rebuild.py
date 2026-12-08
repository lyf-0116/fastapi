from typing import Any

import pytest
from fastapi import Depends, FastAPI, Security
from fastapi.dependencies import utils as dependency_utils
from fastapi.security import SecurityScopes
from fastapi.testclient import TestClient


@pytest.mark.parametrize("self_override", [False, True])
def test_unchanged_override_does_not_rebuild_dependant(
    monkeypatch: pytest.MonkeyPatch, self_override: bool
) -> None:
    app = FastAPI()

    async def leaf(q: int) -> int:
        return q

    async def dependency(value: int = Depends(leaf)) -> int:
        return value

    async def unrelated() -> int:
        raise AssertionError("The unrelated dependency should not be called")

    @app.get("/")
    async def endpoint(value: int = Depends(dependency)) -> dict[str, int]:
        return {"value": value}

    if self_override:
        app.dependency_overrides[dependency] = dependency
    else:
        app.dependency_overrides[unrelated] = unrelated

    original_get_dependant = dependency_utils.get_dependant
    calls = 0

    def counting_get_dependant(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return original_get_dependant(*args, **kwargs)

    monkeypatch.setattr(dependency_utils, "get_dependant", counting_get_dependant)

    with TestClient(app) as client:
        response = client.get("/", params={"q": 42})
        invalid_response = client.get("/", params={"q": "invalid"})

    assert response.status_code == 200
    assert response.json() == {"value": 42}
    assert invalid_response.status_code == 422
    assert invalid_response.json()["detail"][0]["loc"] == ["query", "q"]
    assert calls == 0


def test_nested_override_under_unchanged_parent_rebuilds_only_replacement(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    app = FastAPI()

    async def leaf() -> str:
        return "original"

    async def dependency(value: str = Depends(leaf)) -> str:
        return value

    async def replacement(q: int) -> str:
        return f"override-{q}"

    @app.get("/")
    async def endpoint(value: str = Depends(dependency)) -> dict[str, str]:
        return {"value": value}

    with TestClient(app) as client:
        app.dependency_overrides[leaf] = replacement
        original_get_dependant = dependency_utils.get_dependant
        calls: list[Any] = []

        def counting_get_dependant(*args: Any, **kwargs: Any) -> Any:
            calls.append(kwargs.get("call", args[1] if len(args) > 1 else None))
            return original_get_dependant(*args, **kwargs)

        monkeypatch.setattr(dependency_utils, "get_dependant", counting_get_dependant)
        response = client.get("/", params={"q": 42})

        assert response.status_code == 200
        assert response.json() == {"value": "override-42"}
        assert calls == [replacement]

        monkeypatch.undo()
        app.dependency_overrides.clear()
        response = client.get("/")
        assert response.status_code == 200
        assert response.json() == {"value": "original"}


def test_unrelated_override_preserves_nested_security_scopes() -> None:
    app = FastAPI()

    def unrelated_dep() -> str:
        return "unrelated"

    def child(security_scopes: SecurityScopes) -> list[str]:
        return security_scopes.scopes

    def parent(scopes: list[str] = Depends(child)) -> list[str]:
        return scopes

    def grandparent(
        scopes: list[str] = Security(parent, scopes=["a"]),
    ) -> list[str]:
        return scopes

    @app.get("/scopes")
    def endpoint(
        scopes: list[str] = Security(grandparent, scopes=["a"]),
    ) -> list[str]:
        return scopes

    client = TestClient(app)
    response = client.get("/scopes")
    assert response.status_code == 200
    assert response.json() == ["a", "a"]

    app.dependency_overrides[unrelated_dep] = lambda: "overridden"
    overridden_response = client.get("/scopes")

    assert overridden_response.status_code == 200
    assert overridden_response.json() == response.json()
