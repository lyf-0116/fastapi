from typing import cast

from starlette.datastructures import Headers
from starlette.exceptions import HTTPException
from starlette.middleware import body_limit
from starlette.middleware.body_limit import MAX_BODY_SIZE_SCOPE_KEY
from starlette.types import ASGIApp, Message, Receive, Scope, Send

# Starlette has no public exception types for these two middleware signals.
# Unknown exceptions must keep their normal handling.
_request_too_large = getattr(body_limit, "_RequestBodyTooLarge", None)
_response_sent = getattr(body_limit, "_RequestBodyLimitResponseSent", ())
_body_limit_errors = tuple(cls for cls in (_request_too_large, _response_sent) if cls)
_BODY_LIMIT_STATE_SCOPE_KEY = "fastapi._body_limit_state"


class _Missing:
    __slots__ = ()


_MISSING = _Missing()


def _raise_body_too_large() -> None:
    if _request_too_large is not None:
        raise _request_too_large()
    raise HTTPException(status_code=413, detail="Content Too Large")


def _get_content_length(scope: Scope) -> int | None:
    content_length = Headers(scope=scope).get("content-length")
    if content_length is None:
        return None
    try:
        return int(content_length)
    except ValueError:
        return None


class _BodyLimitState:
    def __init__(
        self,
        *,
        max_body_size: int,
        content_length: int | None,
        enforce: bool,
    ) -> None:
        self.max_body_size = max_body_size
        self.content_length = content_length
        self.total_size = 0
        self.enforce = enforce
        self.response_start_checked = False

    def check_content_length(self) -> None:
        if self.content_length is not None and self.content_length > self.max_body_size:
            self.response_start_checked = True
            _raise_body_too_large()

    def check_total_size(self) -> None:
        if self.total_size > self.max_body_size:
            self.response_start_checked = True
            _raise_body_too_large()


def validate_max_body_size(max_body_size: int | None) -> None:
    if max_body_size is None:
        return
    if (
        isinstance(max_body_size, bool)
        or not isinstance(max_body_size, int)
        or max_body_size < 0
    ):
        raise ValueError("max_body_size must be a non-negative integer or None")


def get_body_size_limit(*limits: int | None) -> int | None:
    for limit in limits:
        if limit is not None:
            return limit
    return None


def get_body_limit_error(exc: Exception) -> Exception | None:
    if isinstance(exc, ExceptionGroup):
        # Middleware can read the body and start the response in concurrent tasks.
        # Only unwrap a group if every error belongs to the body limiter.
        _, other = exc.split(_body_limit_errors)
        if other is not None:
            return None
        # If Starlette already sent the 413, let it finish that response.
        exc = exc.subgroup(_response_sent) or exc
        while isinstance(exc, ExceptionGroup):
            exc = exc.exceptions[0]
    return exc if isinstance(exc, _body_limit_errors) else None


def wrap_app_with_body_limit(app: ASGIApp, max_body_size: int | None) -> ASGIApp:
    return _BodyLimitMiddleware(
        _BodyLimitExceptionMiddleware(app), max_body_size=max_body_size
    )


class _BodyLimitMiddleware:
    def __init__(self, app: ASGIApp, max_body_size: int | None) -> None:
        self.app = app
        self.max_body_size = max_body_size

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        state = cast(
            _BodyLimitState | None,
            scope.get(_BODY_LIMIT_STATE_SCOPE_KEY),
        )
        if state is not None:
            previous_state_limit = state.max_body_size
            previous_enforce = state.enforce
            previous_limit: int | _Missing | None = None
            if self.max_body_size is not None:
                previous_limit = scope[MAX_BODY_SIZE_SCOPE_KEY]
                state.max_body_size = self.max_body_size
                scope[MAX_BODY_SIZE_SCOPE_KEY] = self.max_body_size
            state.enforce = True
            try:
                state.check_content_length()
                state.check_total_size()
                await self.app(scope, receive, send)
            finally:
                state.max_body_size = previous_state_limit
                state.enforce = previous_enforce
                if previous_limit is not None:
                    scope[MAX_BODY_SIZE_SCOPE_KEY] = previous_limit
            return

        if self.max_body_size is None:
            await self.app(scope, receive, send)
            return

        previous_limit = cast(
            int | _Missing, scope.get(MAX_BODY_SIZE_SCOPE_KEY, _MISSING)
        )
        scope[MAX_BODY_SIZE_SCOPE_KEY] = self.max_body_size
        state = _BodyLimitState(
            max_body_size=self.max_body_size,
            content_length=_get_content_length(scope),
            enforce=True,
        )
        scope[_BODY_LIMIT_STATE_SCOPE_KEY] = state
        try:
            state.check_content_length()
            await self.app(scope, self._limited_receive(state, receive), send)
        finally:
            scope.pop(_BODY_LIMIT_STATE_SCOPE_KEY, None)
            if isinstance(previous_limit, _Missing):
                scope.pop(MAX_BODY_SIZE_SCOPE_KEY, None)
            else:
                scope[MAX_BODY_SIZE_SCOPE_KEY] = previous_limit

    def _limited_receive(self, state: _BodyLimitState, receive: Receive) -> Receive:
        async def limited_receive() -> Message:
            message = await receive()
            if message["type"] == "http.request":
                state.total_size += len(message.get("body", b""))
                if state.enforce:
                    state.check_total_size()
            return message

        return limited_receive


class _BodyLimitCounterMiddleware:
    def __init__(self, app: ASGIApp, max_body_size: int | None) -> None:
        self.app = app
        self.max_body_size = max_body_size

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.max_body_size is None or scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        state = cast(
            _BodyLimitState | None,
            scope.get(_BODY_LIMIT_STATE_SCOPE_KEY),
        )
        if state is not None:
            previous_limit = scope[MAX_BODY_SIZE_SCOPE_KEY]
            previous_state_limit = state.max_body_size
            scope[MAX_BODY_SIZE_SCOPE_KEY] = self.max_body_size
            state.max_body_size = self.max_body_size
            try:
                await self.app(scope, receive, send)
            finally:
                scope[MAX_BODY_SIZE_SCOPE_KEY] = previous_limit
                state.max_body_size = previous_state_limit
            return

        previous_limit = cast(
            int | _Missing, scope.get(MAX_BODY_SIZE_SCOPE_KEY, _MISSING)
        )
        scope[MAX_BODY_SIZE_SCOPE_KEY] = self.max_body_size
        state = _BodyLimitState(
            max_body_size=self.max_body_size,
            content_length=_get_content_length(scope),
            enforce=False,
        )
        scope[_BODY_LIMIT_STATE_SCOPE_KEY] = state
        try:
            await self.app(
                scope,
                self._counting_receive(state, receive),
                send,
            )
        finally:
            scope.pop(_BODY_LIMIT_STATE_SCOPE_KEY, None)
            if isinstance(previous_limit, _Missing):
                scope.pop(MAX_BODY_SIZE_SCOPE_KEY, None)
            else:
                scope[MAX_BODY_SIZE_SCOPE_KEY] = previous_limit

    def _counting_receive(self, state: _BodyLimitState, receive: Receive) -> Receive:
        async def counting_receive() -> Message:
            if state.enforce:
                state.check_content_length()
            message = await receive()
            if message["type"] == "http.request":
                state.total_size += len(message.get("body", b""))
                if state.enforce:
                    state.check_total_size()
            return message

        return counting_receive


class _AppBodyLimitMiddleware:
    def __init__(self, app: ASGIApp, max_body_size: int | None) -> None:
        self.app = app
        self.max_body_size = max_body_size

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.max_body_size is None or scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        state = cast(
            _BodyLimitState | None,
            scope.get(_BODY_LIMIT_STATE_SCOPE_KEY),
        )
        if state is None:
            await _BodyLimitMiddleware(self.app, self.max_body_size)(
                scope, receive, send
            )
            return

        previous_state_limit = state.max_body_size
        previous_limit = scope[MAX_BODY_SIZE_SCOPE_KEY]
        state.max_body_size = self.max_body_size
        scope[MAX_BODY_SIZE_SCOPE_KEY] = self.max_body_size
        try:
            state.check_total_size()
            await self.app(scope, receive, self._limited_send(state, send))
        finally:
            state.max_body_size = previous_state_limit
            scope[MAX_BODY_SIZE_SCOPE_KEY] = previous_limit

    def _limited_send(self, state: _BodyLimitState, send: Send) -> Send:
        async def limited_send(message: Message) -> None:
            if (
                message["type"] == "http.response.start"
                and not state.response_start_checked
            ):
                state.response_start_checked = True
                state.check_content_length()
            await send(message)

        return limited_send


class _BodyLimitExceptionMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await self.app(scope, receive, send)
        except ExceptionGroup as exc:
            if scope["type"] == "http" and (error := get_body_limit_error(exc)):
                raise error from exc
            raise


class AppBodyLimitMiddleware:
    def __init__(self, app: ASGIApp, max_body_size: int | None) -> None:
        self.app = _AppBodyLimitMiddleware(app, max_body_size)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        await self.app(scope, receive, send)
