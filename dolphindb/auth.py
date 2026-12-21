import sys
from dataclasses import dataclass, field
from typing import Any, Callable, Optional, Union

if sys.version_info >= (3, 8):
    from typing import TypedDict
else:
    from typing_extensions import TypedDict

from ._core import DolphinDBRuntime

ddbcpp = DolphinDBRuntime()._ddbcpp

AuthenticationError = ddbcpp.AuthenticationError


class _OAuthTokenRequired(TypedDict):
    access_token: str


class OAuthTokenDict(_OAuthTokenRequired, total=False):
    token_type: Optional[str]
    expires_in: Optional[Union[int, str]]


@dataclass(frozen=True)
class OAuthToken:
    access_token: str = field(repr=False)
    token_type: Optional[str] = None
    expires_in: Optional[Union[int, str]] = None

    def __post_init__(self) -> None:
        if not isinstance(self.access_token, str) or not self.access_token:
            raise ValueError("access_token must be a non-empty string.")
        if self.token_type is not None and (not isinstance(self.token_type, str) or not self.token_type):
            raise ValueError("token_type must be a non-empty string.")
        if self.expires_in is not None:
            if isinstance(self.expires_in, bool):
                raise ValueError("expires_in must be a positive integer.")
            exp = self.expires_in
            if isinstance(exp, str):
                raw = exp.strip()
                if not raw or not (raw.isdigit() or (raw[0] in ("+", "-") and raw[1:].isdigit())):
                    raise ValueError("expires_in string must be a positive integer.")
                exp = int(raw, 10)
                object.__setattr__(self, "expires_in", exp)
            if not isinstance(exp, int) or exp <= 0:
                raise ValueError("expires_in must be a positive integer.")


class BaseAuth:
    """Internal base authentication configuration holding a shared C++ AuthState handle."""

    _cpp_state: Any = None

    def __init__(self) -> None:
        if type(self) is BaseAuth:
            raise TypeError("BaseAuth cannot be instantiated directly; use TicketAuth or OAuthTokenAuth.")


def _validate_auth(auth: Any) -> BaseAuth:
    if not isinstance(auth, BaseAuth) or getattr(auth, "_cpp_state", None) is None:
        raise TypeError("auth must be a TicketAuth or OAuthTokenAuth instance.")
    return auth


@dataclass(frozen=True)
class TicketAuth(BaseAuth):
    """Authentication via DolphinDB session ticket or Server 3.00.6.3+ access token (ddbat_)."""

    ticket: str = field(repr=False)

    def __post_init__(self) -> None:
        if not isinstance(self.ticket, str) or not self.ticket:
            raise ValueError("ticket must be a non-empty string.")
        object.__setattr__(self, "_cpp_state", ddbcpp._AuthState.create_ticket(self.ticket))


OAuthTokenProvider = Callable[[], Union[OAuthToken, OAuthTokenDict]]


@dataclass(frozen=True)
class OAuthTokenAuth(BaseAuth):
    """Authentication via OAuth2 implicit / access_token passthrough.

    Note:
        When supplying ``token_provider``, callers should configure an explicit HTTP
        timeout inside the callback, ensure the callable is thread-safe, and always
        return tokens for the same DolphinDB user identity across refreshes.
    """

    access_token: Optional[str] = field(default=None, repr=False)
    token_type: str = "Bearer"
    expires_in: int = 3600
    token_provider: Optional[OAuthTokenProvider] = field(default=None, repr=False)
    refresh_margin_seconds: int = 60

    def __post_init__(self) -> None:
        if self.access_token is None and self.token_provider is None:
            raise ValueError("OAuthTokenAuth requires access_token or token_provider.")
        if self.access_token is not None and (not isinstance(self.access_token, str) or not self.access_token):
            raise ValueError("access_token must be a non-empty string when provided.")
        if self.token_provider is not None and not callable(self.token_provider):
            raise TypeError("token_provider must be callable.")
        if not isinstance(self.token_type, str) or not self.token_type:
            raise ValueError("token_type must be a non-empty string.")
        if isinstance(self.expires_in, bool) or not isinstance(self.expires_in, int) or self.expires_in <= 0:
            raise ValueError("expires_in must be a positive integer.")
        if (
            isinstance(self.refresh_margin_seconds, bool)
            or not isinstance(self.refresh_margin_seconds, int)
            or self.refresh_margin_seconds < 0
        ):
            raise ValueError("refresh_margin_seconds must be a non-negative integer.")
        object.__setattr__(
            self,
            "_cpp_state",
            ddbcpp._AuthState.create_oauth(
                self.access_token or "",
                self.token_type,
                self.expires_in,
                self.token_provider,
                self.refresh_margin_seconds,
            ),
        )
