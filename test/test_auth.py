import asyncio
import inspect
import json
import multiprocessing
import os
import re
import socket
import subprocess
import sys
import threading
import time
import uuid
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pandas as pd
import pytest
import dolphindb as ddb
from dolphindb.config import ConnectionConfig, organize_config
from setup.settings import (
    HOST, PORT, USER, PASSWD,
    PORT_CONTROLLER, PORT_DNODE1, PORT_DNODE2,
    OAUTH_USER, KEYCLOAK_TOKEN_URL, CLIENT_ID, CLIENT_SECRET, USERNAME, PASSWORD,
)

OAUTH_HOST = HOST
OAUTH_PORT = PORT
_OAUTH_SUPPORT = {}


def test_auth_validation_and_masking():
    ticket = "secret_ticket_12345"
    t_auth = ddb.TicketAuth(ticket)
    assert ticket not in repr(t_auth)

    with pytest.raises(AttributeError):
        t_auth.ticket = "other"
    assert not hasattr(ddb, "AccessTokenAuth")

    oa_secret = "oauth_access_secret_xyz"
    oa_auth = ddb.OAuthTokenAuth(access_token=oa_secret, token_provider=lambda: {"access_token": oa_secret})
    assert oa_secret not in repr(oa_auth)

    cfg = ConnectionConfig(host=HOST, port=PORT, auth=oa_auth)
    assert oa_secret not in repr(cfg)
    assert "auth" not in cfg.model_dump()

    tok = ddb.OAuthToken(access_token="tok_str_exp", expires_in="120")
    assert tok.expires_in == 120

    with pytest.raises(ValueError):
        ddb.TicketAuth("")
    with pytest.raises(ValueError):
        ddb.OAuthTokenAuth()
    with pytest.raises(ValueError):
        ddb.OAuthTokenAuth(access_token="")
    with pytest.raises(TypeError):
        ddb.OAuthTokenAuth(token_provider="not_callable")
    with pytest.raises(ValueError):
        ddb.OAuthTokenAuth(access_token="tok", refresh_margin_seconds=-1)
    with pytest.raises(ValueError):
        ddb.OAuthTokenAuth(access_token="tok", expires_in=0)
    with pytest.raises(ValueError):
        ddb.OAuthTokenAuth(access_token="tok", expires_in=True)
    with pytest.raises(ValueError):
        ddb.OAuthToken(access_token="")
    with pytest.raises(ValueError):
        ddb.OAuthToken(access_token="tok", expires_in=-5)
    with pytest.raises(ValueError):
        ddb.OAuthToken(access_token="tok", expires_in="60s")


def test_auth_userid_password_mutual_exclusion():
    auth = ddb.TicketAuth("t1")

    with pytest.raises(ValueError):
        ConnectionConfig(host=HOST, port=PORT, userid="admin", auth=auth)
    with pytest.raises(ValueError):
        ConnectionConfig(host=HOST, port=PORT, password="123", auth=auth)
    with pytest.raises(ValueError):
        ddb.Session(userid="admin", auth=auth)
    with pytest.raises(ValueError):
        ddb.Session(password="123", auth=auth)
    with pytest.raises(ValueError):
        ddb.DBConnectionPool(HOST, PORT, 2, userid="admin", auth=auth)
    with pytest.raises(ValueError):
        ddb.DBConnectionPool(HOST, PORT, 2, password="123", auth=auth)
    with pytest.raises(ValueError):
        ddb.SimpleDBConnectionPoolConfig(host=HOST, port=PORT, userid="admin", auth=auth)


def test_auth_async_mutual_exclusion():
    auth = ddb.TicketAuth("t1")

    with pytest.raises(ValueError):
        ddb.Session(enableASYNC=True, auth=auth)

    conn = ddb.DBConnection(enable_async=True)
    with pytest.raises(ValueError):
        conn.connect(HOST, PORT, auth=auth)
    conn.close()

    with pytest.raises(ValueError):
        ddb.SimpleDBConnectionPoolConfig(host=HOST, port=PORT, enable_async=True, auth=auth)


def test_two_stage_session_and_organize_config_reference_sharing(monkeypatch):
    auth = ddb.OAuthTokenAuth(access_token="tok_ref")
    auth2 = ddb.OAuthTokenAuth(access_token="tok_ref_2")
    cfg = ConnectionConfig(host=HOST, port=PORT, auth=auth)

    cfg_copy = organize_config(ConnectionConfig, cfg, {})
    assert cfg_copy.auth is auth

    cfg_updated = organize_config(ConnectionConfig, cfg, {"port": 8849})
    assert cfg_updated.auth is auth
    assert cfg_updated.port == 8849

    captured = {}

    def fake_connect(self, config=None, auth=None, **kwargs):
        captured["config"] = config
        return True

    def fake_login(self, userid, password, enable_encryption=True):
        captured["login"] = (userid, password)

    monkeypatch.setattr(ddb.DBConnection, "connect", fake_connect)
    monkeypatch.setattr(ddb.DBConnection, "login", fake_login)

    s = ddb.session(auth=auth)
    assert s.connect(HOST, PORT) is True
    assert captured["config"]["auth"] is auth

    with pytest.raises(ValueError):
        s.connect(HOST, PORT, password="123")
    assert s.connect(HOST, PORT, "admin", "123") is True
    assert s._auth is None

    assert s.connect(HOST, PORT, auth=auth2) is True
    assert s._auth is auth2

    s.login("admin", "123")
    assert s._auth is None
    assert s.connect(HOST, PORT, "admin", "123") is True
    assert captured["config"]["auth"] is None

    s2 = ddb.session(auth=auth)
    assert s2.connect(HOST, PORT, "admin", "123", auth=None) is True
    assert s2._auth is None


def _uniq(prefix: str) -> str:
    return f"{prefix}_{os.environ.get('PYTEST_XDIST_WORKER', 'local')}_{uuid.uuid4().hex[:8]}"


def _get_sso_ticket(expire: str = None) -> str:
    helper = ddb.Session(HOST, PORT, USER, PASSWD)
    try:
        if expire is None:
            ticket = helper.run("getAuthenticatedUserTicket()")
        else:
            ticket = helper.run(f"getAuthenticatedUserTicket({expire})")
    except RuntimeError as e:
        pytest.skip(f"当前 server 不支持 SSO ticket 登录: {e}")
    finally:
        helper.close()
    assert isinstance(ticket, str) and ticket
    return ticket


def _get_current_user(conn) -> str:
    return conn.run("getCurrentSessionAndUser()")[1]


def test_auth_sso_ticket_session_login():
    ticket = _get_sso_ticket()
    conn = ddb.Session(HOST, PORT, auth=ddb.TicketAuth(ticket))
    try:
        assert conn.run("1+1") == 2
        assert _get_current_user(conn) == USER
    finally:
        conn.close()


def test_auth_sso_ticket_alias_merged_login():

    ticket = _get_sso_ticket()
    conn = ddb.Session(HOST, PORT, auth=ddb.TicketAuth(ticket))
    try:
        assert conn.run("1+1") == 2
        assert _get_current_user(conn) == USER
    finally:
        conn.close()


def test_auth_sso_ticket_dbconnection_login():
    ticket = _get_sso_ticket()
    conn = ddb.DBConnection()
    try:
        assert conn.connect(HOST, PORT, auth=ddb.TicketAuth(ticket)) is True
        assert conn.run("1+1") == 2
        assert _get_current_user(conn) == USER
    finally:
        conn.close()


def test_auth_sso_ticket_connection_pool_login():
    ticket = _get_sso_ticket()
    pool = ddb.DBConnectionPool(HOST, PORT, 2, auth=ddb.TicketAuth(ticket))
    try:
        user = asyncio.run(pool.run("getCurrentSessionAndUser()"))[1]
        assert user == USER
    finally:
        pool.shutDown()


def test_auth_sso_invalid_ticket_rejected_without_guest_fallback():

    with pytest.raises(ddb.AuthenticationError):
        ddb.Session(HOST, PORT, auth=ddb.TicketAuth("invalid_ticket"))

    conn = ddb.DBConnection()
    with pytest.raises(ddb.AuthenticationError):
        conn.connect(HOST, PORT, auth=ddb.TicketAuth("invalid_ticket"))
    with pytest.raises(RuntimeError, match="connection has been closed"):
        conn.run("1+1")

    with pytest.raises(ddb.AuthenticationError):
        ddb.DBConnectionPool(HOST, PORT, 2, auth=ddb.TicketAuth("invalid_ticket"))


def test_auth_sso_expired_ticket_rejected():
    expired_ticket = _get_sso_ticket("2020.01.01T00:00:00")
    with pytest.raises(ddb.AuthenticationError, match="expired"):
        ddb.Session(HOST, PORT, auth=ddb.TicketAuth(expired_ticket))


def test_auth_sso_oauth_invalid_token_rejected():
    with pytest.raises(ddb.AuthenticationError):
        ddb.Session(HOST, PORT, auth=ddb.OAuthTokenAuth(access_token="invalid_token"))


def _fetch_fresh_token() -> str:
    data = urlencode({
        "grant_type": "password",
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET,
        "username": USERNAME,
        "password": PASSWORD,
        "scope": "openid",
    }).encode()
    try:
        with urlopen(Request(KEYCLOAK_TOKEN_URL, data=data), timeout=10) as resp:
            return json.loads(resp.read().decode("utf-8"))["access_token"]
    except (URLError, OSError, KeyError, ValueError) as e:
        pytest.skip(f"OAuth token 服务不可用，跳过 SSO 用例: {e}")


def _expired_jwt() -> str:

    return (
        "eyJhbGciOiJSUzI1NiIsInR5cCIgOiAiSldUIiwia2lkIiA6ICJVckJsN1VpVlAzTHB5NzM5cVlSY0ZG"
        "MlZfSklaMUpnSzlJYUJrNXo5cmhvIn0."
        "eyJleHAiOjEwMDAwMDAwMDAsImlhdCI6MTAwMDAwMDAwMH0."
        "invalid"
    )


def _read_oauth_config(host: str, port: int) -> bool:
    try:
        conn = ddb.Session(host, port, USER, PASSWD)
    except Exception:
        return True
    try:
        cfg = conn.run("getConfig()")
    except Exception:
        return True
    else:
        return str(cfg.get("oauth", "0")) == "1" or "oauthUserUri" in cfg
    finally:
        conn.close()


def _require_oauth(host: str, port: int):
    key = (host, int(port))
    if key not in _OAUTH_SUPPORT:
        _OAUTH_SUPPORT[key] = _read_oauth_config(key[0], key[1])
    if not _OAUTH_SUPPORT[key]:
        pytest.skip(f"服务端 {host}:{port} 未配置 OAuth，跳过 OAuth 用例")


@pytest.fixture
def conn_params():
    if not (OAUTH_HOST and OAUTH_PORT):
        pytest.skip("缺少 OAuth 环境变量，跳过测试")

    _require_oauth(OAUTH_HOST, int(OAUTH_PORT))
    return {
        "host": OAUTH_HOST,
        "port": int(OAUTH_PORT),
        "fresh_token": _fetch_fresh_token(),
    }


def test_oauth_access_token_login(conn_params):
    conn = ddb.Session(
        conn_params["host"],
        conn_params["port"],
        auth=ddb.OAuthTokenAuth(access_token=conn_params["fresh_token"])
    )
    try:
        assert conn.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(conn) == OAUTH_USER
    finally:
        conn.close()


def test_oauth_token_provider_first_connect(conn_params):
    calls = []

    def token_provider():
        calls.append(1)
        return ddb.OAuthToken(access_token=conn_params["fresh_token"], expires_in=60)

    conn = ddb.Session(
        conn_params["host"],
        conn_params["port"],
        auth=ddb.OAuthTokenAuth(token_provider=token_provider)
    )
    try:
        assert conn.run("1+1") == 2
        assert calls == [1]
    finally:
        conn.close()


def test_oauth_expired_token_no_provider(conn_params):
    expired = _expired_jwt()
    with pytest.raises(ddb._dolphindbcpp.AuthenticationError):
        ddb.Session(
            conn_params["host"],
            conn_params["port"],
            auth=ddb.OAuthTokenAuth(access_token=expired)
        )


def test_oauth_expired_token_with_provider_fallback(conn_params):
    calls = []

    def fallback_provider():
        calls.append(1)
        return ddb.OAuthToken(access_token=conn_params["fresh_token"], expires_in=60)

    conn = ddb.Session(
        conn_params["host"],
        conn_params["port"],
        auth=ddb.OAuthTokenAuth(access_token=_expired_jwt(), token_provider=fallback_provider)
    )
    try:
        assert conn.run("1+1") == 2
        assert len(calls) >= 1
    finally:
        conn.close()


def test_oauth_provider_returns_expired_token(conn_params):

    def bad_provider():
        return ddb.OAuthToken(access_token=_expired_jwt(), expires_in=60)

    with pytest.raises(ddb._dolphindbcpp.AuthenticationError):
        ddb.Session(
            conn_params["host"],
            conn_params["port"],
            auth=ddb.OAuthTokenAuth(token_provider=bad_provider)
        )


def test_auth_exports_and_exception_hierarchy():
    import dolphindb.auth as auth_module

    assert ddb.AuthenticationError is auth_module.AuthenticationError
    assert issubclass(ddb.AuthenticationError, RuntimeError)

    assert not hasattr(ddb, "AccessTokenAuth")
    assert isinstance(ddb.TicketAuth("t"), auth_module.BaseAuth)
    assert isinstance(ddb.OAuthTokenAuth(access_token="t"), auth_module.BaseAuth)


def test_auth_oauth_token_validation_complete():
    assert ddb.OAuthToken(access_token="tok", expires_in=" 007 ").expires_in == 7
    assert ddb.OAuthToken(access_token="tok", expires_in="+60").expires_in == 60

    with pytest.raises(ValueError):
        ddb.OAuthToken(access_token="tok", token_type="")
    with pytest.raises(ValueError):
        ddb.OAuthToken(access_token="tok", token_type=123)
    with pytest.raises(ValueError):
        ddb.OAuthToken(access_token="tok", expires_in="")
    with pytest.raises(ValueError):
        ddb.OAuthToken(access_token="tok", expires_in=1.5)


def test_auth_oauth_token_auth_defaults_and_validation():
    auth = ddb.OAuthTokenAuth(access_token="tok")
    assert auth.token_type == "Bearer"
    assert auth.expires_in == 3600
    assert auth.refresh_margin_seconds == 60

    both = ddb.OAuthTokenAuth(access_token="tok", token_provider=lambda: {"access_token": "tok2"})
    assert both.access_token == "tok"

    assert ddb.OAuthTokenAuth(access_token="tok", refresh_margin_seconds=0).refresh_margin_seconds == 0

    with pytest.raises(ValueError):
        ddb.OAuthTokenAuth(access_token="tok", token_type="")
    with pytest.raises(ValueError):
        ddb.OAuthTokenAuth(access_token="tok", refresh_margin_seconds=True)


def test_auth_invalid_type_rejected_everywhere():
    with pytest.raises(ValueError):
        ConnectionConfig(host=HOST, port=PORT, auth="not_auth")
    with pytest.raises(TypeError):
        ddb.Session(host=HOST, port=PORT, auth="not_auth")
    with pytest.raises(TypeError):
        ddb.DBConnectionPool(HOST, PORT, 1, auth="not_auth")
    with pytest.raises(ValueError):
        ddb.SimpleDBConnectionPoolConfig(host=HOST, port=PORT, auth="not_auth")

    conn = ddb.DBConnection()
    try:
        with pytest.raises(ValueError):
            conn.connect(HOST, PORT, auth="not_auth")
    finally:
        conn.close()


def test_auth_pool_config_accepts_auth():
    auth = ddb.OAuthTokenAuth(access_token="pool_cfg_token")
    cfg = ddb.SimpleDBConnectionPoolConfig(host=HOST, port=PORT, auth=auth)
    assert cfg.auth is auth
    assert "auth" not in cfg.model_dump()
    assert "pool_cfg_token" not in repr(cfg)


def _get_ddbat_access_token() -> str:
    helper = ddb.Session(HOST, PORT, USER, PASSWD)
    try:
        try:
            result = helper.run(f'createAccessToken("{USER}", 2030.12.31T12:00:00)')
        except RuntimeError as e:
            pytest.skip(f"当前 server 不支持 createAccessToken: {e}")
    finally:
        helper.close()
    token = result["token"] if isinstance(result, dict) else result
    assert isinstance(token, str) and token
    return token


def test_auth_sso_ticket_two_stage_session_startup_and_login_switch():
    ticket = _get_sso_ticket()
    conn = ddb.Session()
    try:
        assert conn.connect(
            HOST, PORT, startup="apy2091_startup = 1", auth=ddb.TicketAuth(ticket)
        ) is True
        assert conn._auth is not None
        assert conn.run("apy2091_startup") == 1
        assert _get_current_user(conn) == USER

        with pytest.raises(ValueError):
            conn.connect(HOST, PORT, password=PASSWD)

        conn.login(USER, PASSWD)
        assert conn._auth is None
        assert _get_current_user(conn) == USER

        assert conn.connect(HOST, PORT, USER, PASSWD) is True
        assert _get_current_user(conn) == USER
    finally:
        conn.close()


def test_auth_sso_ticket_multi_user_identity():
    username = "apy2091_smoke_ticket_user"
    helper = ddb.Session(HOST, PORT, USER, PASSWD)
    try:
        try:
            helper.run(f'createUser("{username}", "123456")')
        except RuntimeError:
            pass

        try:
            ticket = helper.run(f'generateUserTicket("{username}", 2030.12.31T12:00:00)')
        except RuntimeError as e:
            if "recognize" in str(e).lower():
                pytest.skip(f"当前 server 不支持 generateUserTicket: {e}")
            raise

        conn = ddb.Session(HOST, PORT, auth=ddb.TicketAuth(ticket))
        try:
            assert conn.run("1+1") == 2
            assert _get_current_user(conn) == username
        finally:
            conn.close()
    finally:
        try:
            helper.run(f'deleteUser("{username}")')
        except RuntimeError:
            pass
        helper.close()


def test_auth_sso_ticket_shared_auth_concurrent_connections():
    auth = ddb.TicketAuth(_get_sso_ticket())
    barrier = threading.Barrier(4)
    users, errors = [], []

    def worker():
        try:
            barrier.wait(timeout=10)
            conn = ddb.Session(HOST, PORT, auth=auth)
            try:
                users.append(_get_current_user(conn))
            finally:
                conn.close()
        except Exception as e:
            errors.append(repr(e))

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert errors == []
    assert users == [USER] * 4


def test_auth_sso_tampered_ticket_rejected():
    ticket = _get_sso_ticket()
    index = len(ticket) // 2
    replacement = "A" if ticket[index] != "A" else "B"
    tampered = ticket[:index] + replacement + ticket[index + 1:]
    with pytest.raises(ddb.AuthenticationError):
        ddb.Session(HOST, PORT, auth=ddb.TicketAuth(tampered))


def test_auth_sso_expired_ticket_connection_pool_rejected():
    expired_ticket = _get_sso_ticket("2020.01.01T00:00:00")
    with pytest.raises(ddb.AuthenticationError):
        ddb.DBConnectionPool(HOST, PORT, 2, auth=ddb.TicketAuth(expired_ticket))


def test_auth_sso_ddbat_access_token_login():
    token = _get_ddbat_access_token()
    conn = ddb.Session(HOST, PORT, auth=ddb.TicketAuth(token))
    try:
        assert conn.run("1+1") == 2
        assert _get_current_user(conn) == USER
    finally:
        conn.close()


def test_auth_sso_invalid_ddbat_access_token_rejected():
    with pytest.raises(ddb.AuthenticationError):
        ddb.Session(HOST, PORT, auth=ddb.TicketAuth("ddbat_invalid_access_token"))


def test_auth_sso_ticket_reconnect_reauthenticates():
    helper = ddb.Session(HOST, PORT, USER, PASSWD)
    conn = ddb.Session()
    try:
        assert conn.connect(
            HOST,
            PORT,
            auth=ddb.TicketAuth(_get_sso_ticket()),
            reconnect=True,
            tryReconnectNums=3,
        ) is True
        assert conn.run("1+1") == 2

        helper.run(f"closeSessions({conn.getSessionId()})")

        assert conn.run("1+1") == 2
        assert _get_current_user(conn) == USER
    finally:
        conn.close()
        helper.close()


def test_auth_sso_ticket_error_not_leaking_secret():
    secret = "Tk9UX0FfVkFMSURfVElDS0VU"
    with pytest.raises(ddb.AuthenticationError) as exc_info:
        ddb.Session(HOST, PORT, auth=ddb.TicketAuth(secret))
    assert isinstance(exc_info.value, RuntimeError)
    assert secret not in str(exc_info.value)


@pytest.mark.parametrize(
    "provider, message",
    [
        pytest.param(lambda: {}, "must contain a non-empty access_token", id="missing-token"),
        pytest.param(lambda: {"access_token": ""}, "returned empty access_token", id="empty-token"),
        pytest.param(lambda: object(), "must return an OAuthToken or dict", id="wrong-type"),
        pytest.param(lambda: {"access_token": "tok", "expires_in": True}, "expires_in must be an integer", id="bool-expires"),
        pytest.param(lambda: {"access_token": "tok", "expires_in": "60s"}, "valid integer", id="bad-expires-string"),
        pytest.param(lambda: {"access_token": "tok", "expires_in": "abc"}, "Invalid token_provider return value", id="non-numeric-expires"),
        pytest.param(lambda: {"access_token": "tok", "expires_in": 0}, "expires_in must be positive", id="zero-expires"),
        pytest.param(lambda: {"access_token": "tok", "expires_in": -5}, "expires_in must be positive", id="negative-expires"),
    ],
)
def test_oauth_provider_invalid_return(provider, message):
    with pytest.raises(ddb.AuthenticationError, match=message):
        ddb.Session(HOST, PORT, auth=ddb.OAuthTokenAuth(token_provider=provider))


def test_oauth_provider_exception_wrapped():
    def provider():
        raise RuntimeError("provider boom")

    with pytest.raises(ddb.AuthenticationError, match="token_provider failed: RuntimeError: provider boom"):
        ddb.Session(HOST, PORT, auth=ddb.OAuthTokenAuth(token_provider=provider))


def test_oauth_provider_called_once_on_failure():
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": "provider_token"}

    with pytest.raises(ddb.AuthenticationError):
        ddb.Session(HOST, PORT, auth=ddb.OAuthTokenAuth(token_provider=provider))
    assert calls == [1]


def test_oauth_expired_cached_token_without_provider():

    auth = ddb.OAuthTokenAuth(access_token="static_token", expires_in=1, refresh_margin_seconds=0)
    time.sleep(1.2)
    with pytest.raises(ddb.AuthenticationError, match="no token_provider is configured"):
        ddb.Session(HOST, PORT, auth=auth)


def test_oauth_dbconnection_invalid_token_rejected():
    conn = ddb.DBConnection()
    with pytest.raises(ddb.AuthenticationError):
        conn.connect(HOST, PORT, auth=ddb.OAuthTokenAuth(access_token="invalid_token"))
    with pytest.raises(RuntimeError, match="connection has been closed"):
        conn.run("1+1")


def test_oauth_connection_pool_invalid_token_rejected():
    with pytest.raises(ddb.AuthenticationError):
        ddb.DBConnectionPool(HOST, PORT, 2, auth=ddb.OAuthTokenAuth(access_token="invalid_token"))


def _assert_oauth_user(conn):
    if OAUTH_USER:
        assert _get_current_user(conn) == OAUTH_USER


def test_oauth_provider_returns_dict(conn_params):
    def provider():
        return {
            "access_token": conn_params["fresh_token"],
            "token_type": "Bearer",
            "expires_in": "3600",
        }

    conn = ddb.Session(
        conn_params["host"],
        conn_params["port"],
        auth=ddb.OAuthTokenAuth(token_provider=provider),
    )
    try:
        assert conn.run("1+1") == 2
        _assert_oauth_user(conn)
    finally:
        conn.close()


def test_oauth_ticket_cached_across_connections(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return ddb.OAuthToken(access_token=conn_params["fresh_token"], expires_in=3600)

    auth = ddb.OAuthTokenAuth(token_provider=provider)
    for _ in range(3):
        conn = ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
        try:
            assert conn.run("1+1") == 2
        finally:
            conn.close()

    assert calls == [1]


def test_oauth_access_token_reused_without_provider_call(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"]}

    auth = ddb.OAuthTokenAuth(
        access_token=conn_params["fresh_token"],
        expires_in=3600,
        token_provider=provider,
    )
    conn = ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
    try:
        assert conn.run("1+1") == 2
    finally:
        conn.close()

    assert calls == []


def test_oauth_provider_refresh_after_token_expiry(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return ddb.OAuthToken(access_token=conn_params["fresh_token"], expires_in=60)

    auth = ddb.OAuthTokenAuth(
        access_token=conn_params["fresh_token"],
        expires_in=1,
        refresh_margin_seconds=0,
        token_provider=provider,
    )

    conn = ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
    try:
        assert conn.run("1+1") == 2
    finally:
        conn.close()
    assert calls == []

    time.sleep(1.5)

    conn = ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
    try:
        assert conn.run("1+1") == 2
    finally:
        conn.close()

    assert len(calls) == 1


def test_oauth_dbconnection_login(conn_params):
    conn = ddb.DBConnection()
    try:
        assert conn.connect(
            conn_params["host"],
            conn_params["port"],
            auth=ddb.OAuthTokenAuth(access_token=conn_params["fresh_token"]),
        ) is True
        assert conn.run("1+1") == 2
        _assert_oauth_user(conn)
    finally:
        conn.close()


def test_oauth_two_stage_session_with_startup(conn_params):
    conn = ddb.Session()
    try:
        assert conn.connect(
            conn_params["host"],
            conn_params["port"],
            startup="apy2091_oauth_startup = 1",
            auth=ddb.OAuthTokenAuth(access_token=conn_params["fresh_token"]),
        ) is True
        assert conn.run("apy2091_oauth_startup") == 1
        _assert_oauth_user(conn)

        with pytest.raises(ValueError):
            conn.connect(conn_params["host"], conn_params["port"], password=PASSWD)
        assert conn.connect(conn_params["host"], conn_params["port"], USER, PASSWD) is True
        assert conn._auth is None
    finally:
        conn.close()


def test_oauth_connection_pool_login(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    pool = ddb.DBConnectionPool(
        conn_params["host"],
        conn_params["port"],
        3,
        auth=ddb.OAuthTokenAuth(token_provider=provider),
    )
    try:
        assert asyncio.run(pool.run("1+1")) == 2
        if OAUTH_USER:
            assert asyncio.run(pool.run("getCurrentSessionAndUser()"))[1] == OAUTH_USER
    finally:
        pool.shutDown()

    assert calls == [1]


def _close_sessions_by_id(conn_params, session_ids):
    try:
        admin = ddb.Session(conn_params["host"], conn_params["port"], USER, PASSWD)
    except Exception as e:
        pytest.skip(f"无法用本地 admin 关闭 OAuth 会话: {e}")
    try:
        admin.run(f"closeSessions({session_ids})")
    finally:
        admin.close()


def test_oauth_connection_pool_reconnect_keeps_identity(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    pool = ddb.DBConnectionPool(
        conn_params["host"],
        conn_params["port"],
        2,
        reConnect=True,
        tryReconnectNums=3,
        auth=ddb.OAuthTokenAuth(token_provider=provider),
    )
    try:
        assert asyncio.run(pool.run("1+1")) == 2
        _close_sessions_by_id(conn_params, [int(x) for x in pool.getSessionId()])

        for _ in range(2):
            assert asyncio.run(pool.run("1+1")) == 2
            if OAUTH_USER:
                assert asyncio.run(pool.run("getCurrentSessionAndUser()"))[1] == OAUTH_USER
        assert calls == [1]
    finally:
        pool.shutDown()


def test_oauth_simple_pool_reconnect_keeps_identity(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    config = ddb.SimpleDBConnectionPoolConfig(
        host=conn_params["host"],
        port=conn_params["port"],
        min_pool_size=1,
        max_pool_size=2,
        reconnect=True,
        try_reconnect_nums=3,
        auth=ddb.OAuthTokenAuth(token_provider=provider),
    )
    pool = ddb.SimpleDBConnectionPool(config=config)
    entry = None
    try:
        entry = pool.acquire(timeout=10)
        assert entry.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(entry) == OAUTH_USER

        _close_sessions_by_id(conn_params, int(entry.session_id))

        assert entry.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(entry) == OAUTH_USER
        assert calls == [1]
    finally:
        if entry is not None and not entry.is_idle:
            entry.release()
        pool.shutdown()


def test_oauth_concurrent_connections_share_refresh(conn_params):
    calls = []

    def provider():
        calls.append(1)
        time.sleep(0.5)
        return ddb.OAuthToken(access_token=conn_params["fresh_token"], expires_in=3600)

    auth = ddb.OAuthTokenAuth(token_provider=provider)
    barrier = threading.Barrier(4)
    users, errors = [], []

    def worker():
        try:
            barrier.wait(timeout=10)
            conn = ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
            try:
                users.append(_get_current_user(conn))
            finally:
                conn.close()
        except Exception as e:
            errors.append(repr(e))

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert errors == []
    assert len(users) == 4
    if OAUTH_USER:
        assert users == [OAUTH_USER] * 4

    assert calls == [1]


def test_oauth_separate_auth_objects_refresh_independently(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"]}

    for _ in range(2):
        conn = ddb.Session(
            conn_params["host"],
            conn_params["port"],
            auth=ddb.OAuthTokenAuth(token_provider=provider),
        )
        try:
            assert conn.run("1+1") == 2
        finally:
            conn.close()

    assert len(calls) == 2


def test_oauth_invalid_access_token_with_provider_fallback(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"]}

    auth = ddb.OAuthTokenAuth(access_token="invalid_access_token", token_provider=provider)
    conn = ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
    try:
        assert conn.run("1+1") == 2
        _assert_oauth_user(conn)
    finally:
        conn.close()

    assert calls == [1]


def test_oauth_reconnect_reuses_cached_ticket(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    conn = ddb.Session()
    admin = None
    try:
        assert conn.connect(
            conn_params["host"],
            conn_params["port"],
            auth=ddb.OAuthTokenAuth(token_provider=provider),
            reconnect=True,
            tryReconnectNums=3,
        ) is True
        assert conn.run("1+1") == 2
        assert calls == [1]

        try:
            admin = ddb.Session(conn_params["host"], conn_params["port"], USER, PASSWD)
        except Exception as e:
            pytest.skip(f"无法用本地 admin 关闭 OAuth 会话: {e}")
        admin.run(f"closeSessions({conn.getSessionId()})")

        assert conn.run("1+1") == 2
        _assert_oauth_user(conn)
        assert calls == [1]
    finally:
        conn.close()
        if admin is not None:
            admin.close()


def test_oauth_refresh_failure_after_expiry(conn_params):
    state = {"broken": False}
    calls = []

    def provider():
        calls.append(1)
        if state["broken"]:
            return {}
        return {"access_token": conn_params["fresh_token"], "expires_in": 1}

    auth = ddb.OAuthTokenAuth(token_provider=provider, expires_in=1, refresh_margin_seconds=0)
    conn = ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
    try:
        assert conn.run("1+1") == 2
    finally:
        conn.close()

    state["broken"] = True
    time.sleep(1.3)

    with pytest.raises(ddb.AuthenticationError):
        ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
    assert len(calls) == 2


def _connect_oauth_reconnect_session(conn_params, provider):
    conn = ddb.Session()
    assert conn.connect(
        conn_params["host"],
        conn_params["port"],
        auth=ddb.OAuthTokenAuth(token_provider=provider, expires_in=3600),
        reconnect=True,
        tryReconnectNums=3,
    ) is True
    return conn


def _close_remote_session(conn_params, conn):
    try:
        admin = ddb.Session(conn_params["host"], conn_params["port"], USER, PASSWD)
    except Exception as e:
        pytest.skip(f"无法用本地 admin 关闭 OAuth 会话: {e}")
    try:
        admin.run(f"closeSessions({conn.getSessionId()})")
    finally:
        admin.close()


def test_oauth_table_appender_survives_reconnect(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    table_name = _uniq("t_apy2091_oauth_appender")
    conn = _connect_oauth_reconnect_session(conn_params, provider)
    try:
        _assert_oauth_user(conn)
        conn.run(f"share table(1000:0, `id`v, [INT, DOUBLE]) as {table_name}")

        appender = ddb.TableAppender(table_name=table_name, conn=conn)
        assert appender.append(pd.DataFrame({"id": [1, 2], "v": [1.5, 2.5]})) == 2

        _close_remote_session(conn_params, conn)
        assert appender.append(pd.DataFrame({"id": [3], "v": [3.5]})) == 1

        _assert_oauth_user(conn)

        assert sorted(conn.run(f"exec distinct id from {table_name}")) == [1, 2, 3]
        assert conn.run(f"exec count(*) from {table_name}") >= 3
        assert calls == [1]
    finally:
        conn.close()


def test_oauth_table_upserter_survives_reconnect(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    table_name = _uniq("kt_apy2091_oauth_upserter")
    conn = _connect_oauth_reconnect_session(conn_params, provider)
    try:
        _assert_oauth_user(conn)
        conn.run(f"share keyedTable(`id, table(1000:0, `id`v, [INT, DOUBLE])) as {table_name}")

        upserter = ddb.TableUpserter(table_name=table_name, conn=conn, key_cols=["id"])
        upserter.upsert(pd.DataFrame({"id": [1, 2], "v": [1.0, 2.0]}))

        _close_remote_session(conn_params, conn)
        upserter.upsert(pd.DataFrame({"id": [2, 3], "v": [22.0, 3.0]}))

        _assert_oauth_user(conn)
        assert calls == [1]
        assert conn.run(f"select v from {table_name} order by id")["v"].tolist() == [1.0, 22.0, 3.0]
    finally:
        conn.close()


def test_oauth_table_appender_refreshes_expired_token(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 1}

    table_name = _uniq("t_apy2091_oauth_appender_expired")
    conn = ddb.Session()
    try:
        assert conn.connect(
            conn_params["host"],
            conn_params["port"],
            auth=ddb.OAuthTokenAuth(
                token_provider=provider, expires_in=1, refresh_margin_seconds=0
            ),
            reconnect=True,
            tryReconnectNums=3,
        ) is True
        conn.run(f"share table(1000:0, `id`v, [INT, DOUBLE]) as {table_name}")
        appender = ddb.TableAppender(table_name=table_name, conn=conn)

        assert appender.append(pd.DataFrame({"id": [1], "v": [1.0]})) == 1
        assert calls == [1]

        time.sleep(1.5)
        assert appender.append(pd.DataFrame({"id": [2], "v": [2.0]})) == 1
        assert calls == [1]

        _close_remote_session(conn_params, conn)
        assert appender.append(pd.DataFrame({"id": [3], "v": [3.0]})) == 1
        assert calls == [1, 1]
        _assert_oauth_user(conn)

        assert {1, 2, 3}.issubset(set(conn.run(f"exec id from {table_name}").tolist()))
    finally:
        conn.close()

_REENTRANT_POOL_SHUTDOWN_SCRIPT = r"""
import asyncio, json, os, sys, threading, time
import dolphindb as ddb

host, port, token, user, passwd = json.loads(sys.argv[1])
calls = []
state = {}


def provider():
    calls.append(1)
    print("PROVIDER_CALL", len(calls), flush=True)
    if len(calls) == 2:
        t0 = time.time()
        try:
            state["pool"].shutDown()
            print("CALLBACK_SHUTDOWN_OK %.2f" % (time.time() - t0), flush=True)
        except BaseException as e:
            print("CALLBACK_SHUTDOWN_ERROR %s: %s" % (type(e).__name__, str(e)[:160]), flush=True)
    return {"access_token": token, "expires_in": 1}

pool = state["pool"] = ddb.DBConnectionPool(
    host, port, 1, reConnect=True, tryReconnectNums=1,
    auth=ddb.OAuthTokenAuth(token_provider=provider, expires_in=1, refresh_margin_seconds=0),
)
time.sleep(2.5)
admin = ddb.Session(host, port, user, passwd)
admin.run("closeSessions(%s)" % pool.getSessionId()[0])
result = {}


def worker():
    closer = ddb.Session(host, port, user, passwd)
    try:
        for _ in range(5):
            before = len(calls)
            try:
                result["value"] = asyncio.run(pool.run("1+1"))
            except BaseException as e:
                result["error"] = "%s: %s" % (type(e).__name__, str(e)[:160])
            if len(calls) > before:
                print("REFRESH_IN_WORKER", flush=True)
                return
            for sid in pool.getSessionId():
                closer.run("closeSessions(%s)" % sid)
            time.sleep(0.2)
        print("NO_REFRESH", flush=True)
    finally:
        closer.close()

th = threading.Thread(target=worker, daemon=True)
th.start()
th.join(15)
if th.is_alive():
    print("WORKER_STILL_BLOCKED", flush=True)
else:
    print("WORKER_RESULT", json.dumps(result), flush=True)
print("POOL_SHUTDOWN", pool.is_shutdown(), flush=True)
sys.stdout.flush()
os._exit(0)
"""


def test_oauth_provider_shutdown_pool_inside_callback_no_deadlock(conn_params):
    payload = json.dumps([
        conn_params["host"], conn_params["port"], conn_params["fresh_token"], USER, PASSWD
    ])
    command = [sys.executable, "-c", _REENTRANT_POOL_SHUTDOWN_SCRIPT, payload]
    try:
        proc = subprocess.run(command, capture_output=True, text=True, timeout=40)
    except subprocess.TimeoutExpired:
        pytest.fail("token_provider 内调用 pool.shutDown() 后子进程未退出，疑似死锁")
    output = proc.stdout + proc.stderr
    assert "REFRESH_IN_WORKER" in proc.stdout, f"未触发回调内刷新，场景未覆盖: {output}"
    guard = re.search(
        r"CALLBACK_SHUTDOWN_ERROR RuntimeError: (Cannot call shutDown\(\)[^\n]*)", proc.stdout
    )
    assert guard is not None, f"回调内 pool.shutDown() 未明确报错，疑似静默成功或死锁: {output}"

    assert (
        "worker thread" in guard.group(1) or "authentication callback" in guard.group(1)
    ), f"回调内 shutDown() 的报错信息不符合预期守卫: {guard.group(1)}"
    assert "CALLBACK_SHUTDOWN_OK" not in proc.stdout, f"回调内 shutDown() 不应真正关闭连接池: {output}"
    assert "WORKER_STILL_BLOCKED" not in proc.stdout, f"回调内 shutDown 后写入线程仍阻塞: {output}"
    assert '"value": 2' in proc.stdout, f"回调内 shutDown 被拒绝后任务应正常完成: {output}"
    assert "POOL_SHUTDOWN False" in proc.stdout, f"回调内 shutDown() 不应真正关闭连接池: {output}"


def test_oauth_provider_reenters_same_session_rejected(conn_params):
    state, calls, reentrant_errors = {}, [], []

    def provider():
        calls.append(1)
        try:
            state["s"].run("1+1")
        except BaseException as e:
            reentrant_errors.append(e)
            raise
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    conn = state["s"] = ddb.Session()
    admin = None
    try:
        assert conn.connect(
            conn_params["host"],
            conn_params["port"],
            auth=ddb.OAuthTokenAuth(
                access_token=conn_params["fresh_token"],
                expires_in=1,
                refresh_margin_seconds=0,
                token_provider=provider,
            ),
            reconnect=True,
            tryReconnectNums=1,
        ) is True
        assert calls == []

        time.sleep(1.3)
        try:
            admin = ddb.Session(conn_params["host"], conn_params["port"], USER, PASSWD)
        except Exception as e:
            pytest.skip(f"无法用本地 admin 关闭 OAuth 会话: {e}")
        admin.run(f"closeSessions({conn.getSessionId()})")

        result = {}

        def worker():
            for _ in range(5):
                before = len(calls)
                result.clear()
                try:
                    result["value"] = conn.run("1+1")
                except BaseException as e:
                    result["error"] = e
                if len(calls) > before:
                    return
                try:
                    admin.run(f"closeSessions({conn.getSessionId()})")
                except Exception:
                    pass
                time.sleep(0.2)

        th = threading.Thread(target=worker, daemon=True)
        th.start()
        th.join(10)
        assert not th.is_alive(), "回调内复用同一 Session 造成死锁"

        assert isinstance(result.get("error"), ddb.AuthenticationError), (
            f"回调内重入同一 Session 未报错，实际结果: {result}"
        )
        assert calls == [1]
    finally:
        conn.close()
        if admin is not None:
            admin.close()

_BLOCKED_CONNECT_INTERRUPT_SCRIPT = r"""
import json, os, socket, sys, threading, time
import dolphindb as ddb

host, port, ticket = json.loads(sys.argv[1])

srv = socket.socket()
srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
srv.bind(("127.0.0.1", 0))
srv.listen(8)
blackhole_port = srv.getsockname()[1]
held = []


def accept_loop():
    while True:
        try:
            client, _ = srv.accept()
        except OSError:
            return
        held.append(client)

threading.Thread(target=accept_loop, daemon=True).start()

conn = ddb.Session()
try:
    conn.connect(host, port, auth=ddb.TicketAuth("invalid_ticket"),
                 reconnect=True, tryReconnectNums=None)
except BaseException as e:
    print("FIRST_FAILED %s" % type(e).__name__, flush=True)

blocked = {}


def connect_worker():
    try:
        conn.connect("127.0.0.1", blackhole_port, auth=ddb.TicketAuth(ticket),
                     reconnect=True, tryReconnectNums=None)
        blocked["value"] = "connected"
    except BaseException as e:
        blocked["error"] = "%s: %s" % (type(e).__name__, str(e)[:120])

th = threading.Thread(target=connect_worker, daemon=True)
th.start()
time.sleep(2)
print("CONNECT_BLOCKED" if th.is_alive() else "CONNECT_NOT_BLOCKED %s" % json.dumps(blocked), flush=True)

t0 = time.time()
try:
    conn.close()
    print("CLOSE_RETURNED %.2f" % (time.time() - t0), flush=True)
except BaseException as e:
    print("CLOSE_RAISED %s: %s" % (type(e).__name__, str(e)[:120]), flush=True)

th.join(8)
print("CONNECT_INTERRUPTED" if not th.is_alive()
      else "CONNECT_STILL_BLOCKED %s" % json.dumps(blocked), flush=True)
sys.stdout.flush()
os._exit(0)
"""


def test_auth_reconnect_connect_interrupted_by_concurrent_close():
    ticket = _get_sso_ticket()
    payload = json.dumps([HOST, PORT, ticket])
    command = [sys.executable, "-c", _BLOCKED_CONNECT_INTERRUPT_SCRIPT, payload]
    try:
        proc = subprocess.run(command, capture_output=True, text=True, timeout=40)
    except subprocess.TimeoutExpired:
        pytest.fail("并发 close() 后子进程未退出，connect 疑似无法被中断")

    output = proc.stdout + proc.stderr
    assert "FIRST_FAILED AuthenticationError" in proc.stdout, f"前置认证失败未按预期抛出: {output}"
    assert "CONNECT_BLOCKED" in proc.stdout, f"再次 connect 未进入阻塞状态，场景未覆盖: {output}"

    close_line = next(
        (line for line in proc.stdout.splitlines() if line.startswith("CLOSE_RETURNED")), None
    )
    assert close_line is not None, f"并发 close() 未正常返回: {output}"
    assert float(close_line.split()[1]) < 5, f"并发 close() 耗时过长，疑似被 connect 阻塞: {output}"
    assert "CONNECT_INTERRUPTED" in proc.stdout, f"close() 未能中断阻塞中的 connect: {output}"


def _wait_pool_task(pool, task_id: int, timeout: float = 20) -> bool:
    end = time.time() + timeout
    while time.time() < end:
        if pool.isFinished(task_id):
            return True
        time.sleep(0.05)
    return False


def test_pool_duplicate_task_id_overwrites_result():
    ticket = _get_sso_ticket()
    pool = ddb.DBConnectionPool(HOST, PORT, 1, auth=ddb.TicketAuth(ticket))
    try:
        pool.addTask("1+1", 100)
        assert _wait_pool_task(pool, 100)
        assert pool.getData(100) == 2

        pool.addTask("2+2", 100)
        assert _wait_pool_task(pool, 100)
        assert pool.getData(100) == 4

        with pytest.raises(RuntimeError, match=r"does not exist|may be fetched yet"):
            pool.getData(100)

        pool.addTask("sleep(3000); 100", 101)
        time.sleep(0.3)
        pool.addTask("3+3", 101)
        pool.addTask("7+7", 102)
        assert _wait_pool_task(pool, 102)
        assert pool.getData(101) == 6
    finally:
        pool.shutDown()

_POOL_EXIT_WITH_PENDING_TASK_SCRIPT = r"""
import json, sys, time
import dolphindb as ddb

host, port, ticket = json.loads(sys.argv[1])
pool = ddb.DBConnectionPool(host, port, 1, auth=ddb.TicketAuth(ticket))
pool.addTask("sleep(5000); 1", 1)
print("TASK_SUBMITTED", flush=True)
time.sleep(0.5)
print("EXITING", flush=True)
"""


def test_pool_exit_with_pending_task_no_crash():
    ticket = _get_sso_ticket()
    payload = json.dumps([HOST, PORT, ticket])
    command = [sys.executable, "-c", _POOL_EXIT_WITH_PENDING_TASK_SCRIPT, payload]
    try:
        proc = subprocess.run(command, capture_output=True, text=True, timeout=60)
    except subprocess.TimeoutExpired:
        pytest.fail("连接池有在途任务时进程退出卡住")

    output = proc.stdout + proc.stderr
    assert "TASK_SUBMITTED" in proc.stdout, f"在途任务未提交成功，场景未覆盖: {output}"
    assert proc.returncode == 0, (
        f"连接池有在途任务时进程退出崩溃，返回码 {proc.returncode}"
        f"（负值为信号，如 -6=SIGABRT、-11=SIGSEGV）: {output}"
    )

_GIL_DURING_RECONNECT_SCRIPT = r"""
import faulthandler, json, os, socket, sys, threading, time
import dolphindb as ddb

host, port, ticket, mode, user, password, table_name = json.loads(sys.argv[1])

state = {"mode": "forward"}
socks = []

proxy = socket.socket()
proxy.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
proxy.bind(("127.0.0.1", 0))
proxy.listen(16)
proxy_port = proxy.getsockname()[1]


def relay(client, upstream):
    socks.extend([client, upstream])

    def pump(src, dst):
        try:
            while True:
                data = src.recv(65536)
                if not data or state["mode"] != "forward":
                    break
                dst.sendall(data)
        except OSError:
            pass

    t1 = threading.Thread(target=pump, args=(client, upstream), daemon=True)
    t2 = threading.Thread(target=pump, args=(upstream, client), daemon=True)
    t1.start(); t2.start(); t1.join(); t2.join()


def accept_loop():
    while True:
        try:
            client, _ = proxy.accept()
        except OSError:
            return
        if state["mode"] != "forward":
            socks.append(client)
            continue
        try:
            upstream = socket.create_connection((host, port))
        except OSError:
            client.close(); continue
        threading.Thread(target=relay, args=(client, upstream), daemon=True).start()

threading.Thread(target=accept_loop, daemon=True).start()

s = ddb.DBConnection()
s.connect("127.0.0.1", proxy_port, auth=ddb.TicketAuth(ticket),
          reconnect=True, try_reconnect_nums=5)
print("CONNECTED %s" % s.run("1+1"), flush=True)

control = {}
def control_worker():
    try:
        s.run("sleep(1000); 1")
    except BaseException as e:
        control["error"] = "%s: %s" % (type(e).__name__, str(e)[:100])

control_thread = threading.Thread(target=control_worker, daemon=True)
control_thread.start()
time.sleep(0.2)
control_ticks = 0
control_start = time.time()
while time.time() - control_start < 1.0:
    time.sleep(0.05)
    control_ticks += 1
control_thread.join(10)
print("CONTROL_TICKS %d" % control_ticks, flush=True)

if mode == "append":
    import pandas as pd
    s.run('%s = table(100:0, ["id"], [INT])' % table_name)
    appender = ddb.TableAppender(table_name=table_name, conn=s)
    def op():
        appender.append(pd.DataFrame({"id": [1, 2]}))
else:
    def op():
        s.run("1+1")

state["mode"] = "blackhole"
for sk in list(socks):
    try:
        sk.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    try:
        sk.close()
    except OSError:
        pass
print("BLACKHOLE_SET", flush=True)

done = {}
def worker():
    started = time.time()
    try:
        op()
        done["value"] = "ok"
    except BaseException as e:
        done["error"] = "%s: %s" % (type(e).__name__, str(e)[:100])
    done["elapsed"] = round(time.time() - started, 2)

faulthandler.dump_traceback_later(8, repeat=False)
blocked = threading.Thread(target=worker, daemon=True)
blocked.start()
print("WORKER_STARTED", flush=True)
time.sleep(1.0)
print("WORKER_BLOCKED" if blocked.is_alive() else "WORKER_DONE %s" % json.dumps(done), flush=True)

ticks = 0
started = time.time()
while time.time() - started < 2.0:
    time.sleep(0.05)
    ticks += 1
print("MAIN_TICKS %d" % ticks, flush=True)

t0 = time.time()
try:
    other = ddb.Session(host, port, user, password)
    other.run("1+1")
    print("SECOND_CONN %.2f" % (time.time() - t0), flush=True)
    other.close()
except BaseException as e:
    print("SECOND_CONN_RAISED %s: %s" % (type(e).__name__, str(e)[:100]), flush=True)

print("WORKER_STILL_BLOCKED" if blocked.is_alive() else "WORKER_ENDED %s" % json.dumps(done), flush=True)
sys.stdout.flush()
os._exit(0)
"""


@pytest.mark.parametrize("mode", ["run", "append"])
def test_auth_reconnect_does_not_block_gil(mode):
    ticket = _get_sso_ticket()
    payload = json.dumps(
        [HOST, PORT, ticket, mode, USER, PASSWD, _uniq("reconnect_gil_tbl")]
    )
    command = [sys.executable, "-c", _GIL_DURING_RECONNECT_SCRIPT, payload]
    proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        stdout, stderr = proc.communicate(timeout=25)
    except subprocess.TimeoutExpired:
        proc.kill()
        stdout, stderr = proc.communicate()
        pytest.fail(
            f"重连期间（{mode}）主线程停滞，子进程无法退出，疑似 GIL 被重连占用。\n"
            f"子进程输出:\n{stdout}\n诊断栈:\n{stderr[-1200:]}"
        )

    output = stdout + stderr
    assert "WORKER_STARTED" in stdout, f"重连场景未就绪: {output}"

    control_line = next((l for l in stdout.splitlines() if l.startswith("CONTROL_TICKS")), None)
    assert control_line is not None, f"对照组未执行，观测手段失效: {output}"

    assert int(control_line.split()[1]) >= 8, (
        f"普通长查询期间主线程也无法推进，说明是观测手段问题而非重连问题: {output}"
    )

    assert "WORKER_BLOCKED" in stdout, f"未进入重连阻塞状态，场景未覆盖: {output}"

    ticks_line = next((l for l in stdout.splitlines() if l.startswith("MAIN_TICKS")), None)
    assert ticks_line is not None, f"重连期间主线程无法执行，GIL 被阻塞: {output}"
    assert int(ticks_line.split()[1]) >= 12, f"重连期间主线程进度停滞: {output}"

    second_line = next((l for l in stdout.splitlines() if l.startswith("SECOND_CONN ")), None)
    assert second_line is not None, f"重连期间另一条连接无法正常使用，GIL 疑似被占用: {output}"
    assert float(second_line.split()[1]) < 15, f"重连期间另一条连接建连耗时过长: {output}"


def test_oauth_provider_returns_oauth_token_with_defaulted_fields(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return ddb.OAuthToken(access_token=conn_params["fresh_token"])

    conn = ddb.Session(
        conn_params["host"],
        conn_params["port"],
        auth=ddb.OAuthTokenAuth(token_provider=provider),
    )
    try:
        assert conn.run("1+1") == 2
        _assert_oauth_user(conn)
    finally:
        conn.close()
    assert calls == [1]


def test_oauth_short_ttl_proportional_refresh_window(conn_params):
    short_calls = []

    def short_provider():
        short_calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 2}

    short_auth = ddb.OAuthTokenAuth(token_provider=short_provider, refresh_margin_seconds=10)
    first = ddb.Session(conn_params["host"], conn_params["port"], auth=short_auth)
    try:
        assert first.run("1+1") == 2
    finally:
        first.close()
    assert len(short_calls) >= 1

    time.sleep(1.3)
    second = ddb.Session(conn_params["host"], conn_params["port"], auth=short_auth)
    try:
        assert second.run("1+1") == 2
        _assert_oauth_user(second)
    finally:
        second.close()

    assert len(short_calls) >= 2

    long_calls = []

    def long_provider():
        long_calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 60}

    long_auth = ddb.OAuthTokenAuth(token_provider=long_provider, refresh_margin_seconds=10)
    for _ in range(2):
        conn = ddb.Session(conn_params["host"], conn_params["port"], auth=long_auth)
        try:
            assert conn.run("1+1") == 2
        finally:
            conn.close()
        time.sleep(1.3)
    assert long_calls == [1]


def test_oauth_concurrent_refresh_single_flight_after_expiry(conn_params):
    calls = []
    lock = threading.Lock()

    def provider():
        with lock:
            calls.append(1)
        time.sleep(0.5)
        return {"access_token": conn_params["fresh_token"], "expires_in": 1}

    auth = ddb.OAuthTokenAuth(token_provider=provider, expires_in=1, refresh_margin_seconds=0)
    warm = ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
    try:
        assert warm.run("1+1") == 2
    finally:
        warm.close()
    assert len(calls) == 1

    time.sleep(1.3)

    barrier = threading.Barrier(4)
    users, errors = [], []

    def worker():
        try:
            barrier.wait(timeout=10)
            conn = ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
            try:
                users.append(_get_current_user(conn))
            finally:
                conn.close()
        except Exception as e:
            errors.append(repr(e))

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)

    assert errors == []
    assert len(users) == 4
    if OAUTH_USER:
        assert users == [OAUTH_USER] * 4

    assert len(calls) == 2


def test_oauth_pool_task_auth_failure_terminal_without_guest(conn_params):
    calls = []
    state = {"broken": False}

    def provider():
        calls.append(1)
        if state["broken"]:
            raise RuntimeError("lambda down")
        return {"access_token": conn_params["fresh_token"], "expires_in": 1}

    pool = ddb.DBConnectionPool(
        conn_params["host"],
        conn_params["port"],
        1,
        reConnect=True,
        tryReconnectNums=2,
        auth=ddb.OAuthTokenAuth(token_provider=provider, expires_in=1, refresh_margin_seconds=0),
    )
    try:
        assert asyncio.run(pool.run("1+1")) == 2

        pool.addTask("sleep(1500); 11", 2091000)
        assert pool.getData(2091000) is None
        assert _wait_pool_task(pool, 2091000)
        assert pool.getData(2091000) == 11

        _close_sessions_by_id(conn_params, [int(x) for x in pool.getSessionId()])
        state["broken"] = True
        time.sleep(1.3)
        before = len(calls)

        with pytest.raises(ddb.AuthenticationError, match="token_provider failed"):
            asyncio.run(pool.run("1+1"))
        assert len(calls) - before == 1

        assert all(session_id == "" for session_id in pool.getSessionId())

        pool.addTask("1+1", 2091001)
        raised = None
        for _ in range(200):
            try:
                data = pool.getData(2091001)
            except ddb.AuthenticationError as e:
                raised = e
                break
            if data is not None:
                break
            time.sleep(0.05)
        assert isinstance(raised, ddb.AuthenticationError), (
            f"任务认证失败未透传 AuthenticationError，实际返回: {raised!r}"
        )
    finally:
        pool.shutDown()

_POOL_SHUTDOWN_DURING_RECONNECT_SCRIPT = r"""
import asyncio, json, os, socket, sys, threading, time
import dolphindb as ddb

host, port, token = json.loads(sys.argv[1])

state = {"mode": "forward"}
socks = []

proxy = socket.socket()
proxy.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
proxy.bind(("127.0.0.1", 0))
proxy.listen(16)
proxy_port = proxy.getsockname()[1]


def relay(client, upstream):
    socks.extend([client, upstream])

    def pump(src, dst):
        try:
            while True:
                data = src.recv(65536)
                if not data or state["mode"] != "forward":
                    break
                dst.sendall(data)
        except OSError:
            pass

    t1 = threading.Thread(target=pump, args=(client, upstream), daemon=True)
    t2 = threading.Thread(target=pump, args=(upstream, client), daemon=True)
    t1.start(); t2.start(); t1.join(); t2.join()


def accept_loop():
    while True:
        try:
            client, _ = proxy.accept()
        except OSError:
            return
        if state["mode"] != "forward":
            socks.append(client)
            continue
        try:
            upstream = socket.create_connection((host, port))
        except OSError:
            client.close(); continue
        threading.Thread(target=relay, args=(client, upstream), daemon=True).start()

threading.Thread(target=accept_loop, daemon=True).start()

pool = ddb.DBConnectionPool(
    "127.0.0.1", proxy_port, 1, reConnect=True, tryReconnectNums=None,
    auth=ddb.OAuthTokenAuth(access_token=token),
)
print("POOL_READY %s" % asyncio.run(pool.run("1+1")), flush=True)

state["mode"] = "blackhole"
for sk in list(socks):
    try:
        sk.shutdown(socket.SHUT_RDWR)
    except OSError:
        pass
    try:
        sk.close()
    except OSError:
        pass
print("BLACKHOLE_SET", flush=True)

result = {}
def worker():
    try:
        result["value"] = asyncio.run(pool.run("1+1"))
    except BaseException as e:
        result["error"] = "%s: %s" % (type(e).__name__, str(e)[:120])

th = threading.Thread(target=worker, daemon=True)
th.start()
time.sleep(1.5)
print("WORKER_BLOCKED" if th.is_alive() else "WORKER_DONE %s" % json.dumps(result), flush=True)

t0 = time.time()
try:
    pool.shutDown()
    print("SHUTDOWN_RETURNED %.2f" % (time.time() - t0), flush=True)
except BaseException as e:
    print("SHUTDOWN_RAISED %s: %s" % (type(e).__name__, str(e)[:120]), flush=True)

th.join(6)
print("WORKER_WOKEN %s" % json.dumps(result) if not th.is_alive() else "WORKER_STILL_BLOCKED", flush=True)
sys.stdout.flush()
os._exit(0)
"""


def test_oauth_pool_shutdown_interrupts_blocked_reconnect(conn_params):
    payload = json.dumps([
        conn_params["host"], conn_params["port"], conn_params["fresh_token"]
    ])
    command = [sys.executable, "-c", _POOL_SHUTDOWN_DURING_RECONNECT_SCRIPT, payload]
    try:
        proc = subprocess.run(command, capture_output=True, text=True, timeout=25)
    except subprocess.TimeoutExpired:
        pytest.fail("重连阻塞期间 pool.shutDown() 未返回，子进程被超时杀掉")

    output = proc.stdout + proc.stderr
    assert "POOL_READY 2" in proc.stdout, f"连接池未就绪，场景未覆盖: {output}"
    assert "WORKER_BLOCKED" in proc.stdout, f"未进入重连阻塞状态，场景未覆盖: {output}"

    shutdown_line = next(
        (l for l in proc.stdout.splitlines() if l.startswith("SHUTDOWN_RETURNED")), None
    )
    assert shutdown_line is not None, f"shutDown() 未正常返回: {output}"
    assert float(shutdown_line.split()[1]) < 5, f"shutDown() 耗时过长，疑似被重连阻塞: {output}"

    worker_line = next(
        (l for l in proc.stdout.splitlines() if l.startswith("WORKER_WOKEN")), None
    )
    assert worker_line is not None, f"shutDown() 未唤醒阻塞中的任务线程: {output}"

    assert '"error"' in worker_line, f"被打断的 pool.run() 未明确报错: {worker_line}"
    assert "AttributeError" not in worker_line, (
        f"被打断的 pool.run() 抛出了 SDK 内部 AttributeError: {worker_line}"
    )


def _ensure_oauth_dfs_table(admin, db_path: str, table_name: str) -> None:
    admin.run(f'if(existsDatabase("{db_path}")) dropDatabase("{db_path}")')
    admin.run(f'db = database("{db_path}", VALUE, 1..4, engine="OLAP")')
    admin.run(
        f't = table(100:0, `id`v, [INT, DOUBLE]); db.createPartitionedTable(t, "{table_name}", "id")'
    )
    for permission in ("TABLE_READ", "TABLE_WRITE"):
        admin.run(f'grant("{OAUTH_USER}", {permission}, "{db_path}/{table_name}")')


def test_oauth_partitioned_table_appender_survives_reconnect(conn_params):
    db_path, table_name = f"dfs://apy2091_oauth_{uuid.uuid4().hex[:8]}", "pt"

    assert ddb.TableAppender is ddb.AutoFitTableAppender

    admin = ddb.Session(conn_params["host"], conn_params["port"], USER, PASSWD)
    try:
        _ensure_oauth_dfs_table(admin, db_path, table_name)
    except Exception as e:
        admin.close()
        pytest.skip(f"无法准备 DFS 分区表，跳过 PartitionedTableAppender 用例: {e}")

    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    pool = ddb.DBConnectionPool(
        conn_params["host"],
        conn_params["port"],
        2,
        reConnect=True,
        tryReconnectNums=3,
        auth=ddb.OAuthTokenAuth(token_provider=provider),
    )
    try:
        appender = ddb.PartitionedTableAppender(
            db_path=db_path, table_name=table_name, partition_col="id", pool=pool
        )
        assert appender.append(pd.DataFrame({"id": [1, 2, 3], "v": [1.0, 2.0, 3.0]})) == 3

        _close_sessions_by_id(conn_params, [int(x) for x in pool.getSessionId()])

        assert appender.append(pd.DataFrame({"id": [4], "v": [4.0]})) == 1
        if OAUTH_USER:
            assert asyncio.run(pool.run("getCurrentSessionAndUser()"))[1] == OAUTH_USER
        assert asyncio.run(pool.run(f'exec count(*) from loadTable("{db_path}", "{table_name}")')) == 4
        assert calls == [1]
    finally:
        pool.shutDown()
        try:
            admin.run(f'if(existsDatabase("{db_path}")) dropDatabase("{db_path}")')
        finally:
            admin.close()


def _ssl_supported(conn_params, auth) -> bool:
    try:
        conn = ddb.Session(
            conn_params["host"], conn_params["port"], auth=auth, enableSSL=True
        )
    except RuntimeError:
        return False
    try:
        return conn.run("1+1") == 2
    finally:
        conn.close()


def test_oauth_enable_ssl_end_to_end(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    auth = ddb.OAuthTokenAuth(token_provider=provider)
    if not _ssl_supported(conn_params, auth):
        pytest.skip("当前端口未启用 SSL/TLS，无法验证 SSL 正向链路")

    conn = ddb.Session(
        conn_params["host"], conn_params["port"], auth=auth, enableSSL=True
    )
    try:
        assert conn.run("1+1") == 2
        _assert_oauth_user(conn)
    finally:
        conn.close()

    conn2 = ddb.Session(
        conn_params["host"], conn_params["port"], auth=auth, enableSSL=True
    )
    try:
        assert conn2.run("1+1") == 2
        _assert_oauth_user(conn2)
    finally:
        conn2.close()

    pool = ddb.DBConnectionPool(
        conn_params["host"], conn_params["port"], 2, auth=auth, enableSSL=True
    )
    try:
        assert asyncio.run(pool.run("1+1")) == 2
        if OAUTH_USER:
            assert asyncio.run(pool.run("getCurrentSessionAndUser()"))[1] == OAUTH_USER
    finally:
        pool.shutDown()

    cfg = ddb.SimpleDBConnectionPoolConfig(
        host=conn_params["host"],
        port=conn_params["port"],
        min_pool_size=1,
        max_pool_size=1,
        enable_ssl=True,
        auth=auth,
    )
    assert cfg.enable_ssl is True
    simple_pool = ddb.SimpleDBConnectionPool(config=cfg)
    entry = None
    try:
        entry = simple_pool.acquire(timeout=10)
        assert entry.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(entry) == OAUTH_USER
    finally:
        if entry is not None and not entry.is_idle:
            entry.release()
        simple_pool.shutdown()
    assert calls == [1], f"共享 auth 的 TLS 入口不应重复刷新: {calls}"


_SSL_SOCKET_TIMEOUT_SCRIPT = """
import datetime, json, os, socket, sys, threading, time
import dolphindb as ddb

host, port, token = json.loads(sys.argv[1])


def make_proxy(state):
    proxy = socket.socket()
    proxy.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    proxy.bind(("127.0.0.1", 0))
    proxy.listen(8)
    proxy_port = proxy.getsockname()[1]

    def pump(src, dst):
        try:
            while True:
                data = src.recv(65536)
                if not data or state["mode"] != "forward":
                    break
                dst.sendall(data)
        except OSError:
            pass

    def accept_loop():
        while True:
            try:
                client, _ = proxy.accept()
            except OSError:
                return
            if state["mode"] != "forward":
                continue
            try:
                upstream = socket.create_connection((host, port))
            except OSError:
                client.close()
                continue
            threading.Thread(target=pump, args=(client, upstream), daemon=True).start()
            threading.Thread(target=pump, args=(upstream, client), daemon=True).start()

    threading.Thread(target=accept_loop, daemon=True).start()
    return proxy_port


def run_case(name, payload):
    state = {"mode": "forward"}
    conn = ddb.Session(enableSSL=True)
    conn.connect(
        "127.0.0.1",
        make_proxy(state),
        auth=ddb.OAuthTokenAuth(access_token=token),
        netTimeout=datetime.timedelta(seconds=2),
        timeout=datetime.timedelta(seconds=2),
    )
    print("%s_READY %s" % (name, conn.run("1+1")), flush=True)
    state["mode"] = "blackhole"
    t0 = time.time()
    try:
        if payload is None:
            conn.run("1+1")
        else:
            conn.run("sum", payload)
        print("%s_NOERROR %.2f" % (name, time.time() - t0), flush=True)
    except BaseException as e:
        print("%s_RAISED %.2f %s: %s" % (name, time.time() - t0, type(e).__name__, str(e)[:120]), flush=True)
    sys.stdout.flush()


run_case("WRITE", [1.5] * 3000000)
run_case("READ", None)
os._exit(0)
"""


def test_oauth_ssl_socket_timeout_returns_without_retry(conn_params):
    auth = ddb.OAuthTokenAuth(access_token=conn_params["fresh_token"])
    if not _ssl_supported(conn_params, auth):
        pytest.skip("当前端口未启用 SSL/TLS，无法验证 SSL 超时链路")

    payload = json.dumps(
        [conn_params["host"], int(conn_params["port"]), conn_params["fresh_token"]]
    )
    command = [sys.executable, "-c", _SSL_SOCKET_TIMEOUT_SCRIPT, payload]
    try:
        proc = subprocess.run(command, capture_output=True, text=True, timeout=90)
    except subprocess.TimeoutExpired:
        pytest.fail("SSL socket 超时后 SDK 仍在无限重试，子进程被超时杀掉")

    output = proc.stdout
    for name in ("WRITE", "READ"):
        assert f"{name}_READY 2" in output, output
        line = next(
            (item for item in output.splitlines() if item.startswith(f"{name}_RAISED")),
            None,
        )
        assert line, f"{name} 方向 socket 超时后未返回错误: {output}"
        elapsed = float(line.split()[1])
        assert elapsed < 15, f"{name} 方向 socket 超时后耗时过长，疑似仍在重试: {line}"
        assert "RuntimeError" in line, line
        assert "UnicodeDecodeError" not in line and "invalid header" not in line, (
            f"{name} 方向 socket 超时后返回了损坏的报文: {line}"
        )


def test_loadbalance_auth_matches_password_behavior(conn_params):
    def build_pool(**credentials):
        pool = None
        try:
            pool = ddb.DBConnectionPool(
                conn_params["host"], conn_params["port"], 1, loadBalance=True, **credentials
            )
            return "ok", asyncio.run(pool.run("getCurrentSessionAndUser()"))[1]
        except RuntimeError as e:
            return "error", str(e)
        finally:
            if pool is not None:
                pool.shutDown()

    auth_status, auth_detail = build_pool(
        auth=ddb.OAuthTokenAuth(access_token=conn_params["fresh_token"])
    )
    pwd_status, pwd_detail = build_pool(userid=USER, password=PASSWD)

    assert auth_status == pwd_status, (
        f"loadBalance 下 auth 与账密行为不一致: auth={auth_status}/{auth_detail}, "
        f"password={pwd_status}/{pwd_detail}"
    )
    if auth_status == "ok":
        if OAUTH_USER:
            assert auth_detail == OAUTH_USER
    else:

        assert "No available data or compute nodes" in auth_detail, auth_detail


def test_oauth_simple_pool_direct_kwargs_auth(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    pool = ddb.SimpleDBConnectionPool(
        host=conn_params["host"],
        port=conn_params["port"],
        min_pool_size=1,
        max_pool_size=2,
        auth=ddb.OAuthTokenAuth(token_provider=provider),
    )
    entry = None
    try:
        entry = pool.acquire(timeout=10)
        assert entry.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(entry) == OAUTH_USER
        assert calls == [1]
    finally:
        if entry is not None and not entry.is_idle:
            entry.release()
        pool.shutdown()


def test_oauth_shared_auth_across_two_pools_single_flight(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    auth = ddb.OAuthTokenAuth(token_provider=provider)
    pool1 = ddb.DBConnectionPool(conn_params["host"], conn_params["port"], 2, auth=auth)
    pool2 = ddb.DBConnectionPool(conn_params["host"], conn_params["port"], 2, auth=auth)
    try:
        assert asyncio.run(pool1.run("1+1")) == 2
        assert asyncio.run(pool2.run("1+1")) == 2
        if OAUTH_USER:
            assert asyncio.run(pool1.run("getCurrentSessionAndUser()"))[1] == OAUTH_USER
            assert asyncio.run(pool2.run("getCurrentSessionAndUser()"))[1] == OAUTH_USER

        assert calls == [1], f"两个池共享同一 auth 时不应重复刷新: {calls}"
    finally:
        pool1.shutDown()
        pool2.shutDown()


def _http_error_provider(calls: list, state: dict, token: str):
    def provider():
        calls.append(1)
        if state["fail"]:
            raise HTTPError(
                "https://gw/lambda/token", 503, "Service Unavailable", {}, None
            )
        return {"access_token": token, "expires_in": 3600}
    return provider


def test_oauth_provider_5xx_fails_closed_and_recovers(conn_params):
    calls, state = [], {"fail": True}
    auth = ddb.OAuthTokenAuth(
        token_provider=_http_error_provider(calls, state, conn_params["fresh_token"])
    )

    with pytest.raises(ddb.AuthenticationError, match="503"):
        ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
    assert len(calls) == 1, f"单次建连只应调用一次 token_provider: {calls}"

    conn = ddb.DBConnection()
    with pytest.raises(ddb.AuthenticationError, match="503"):
        conn.connect(conn_params["host"], conn_params["port"], auth=auth)
    with pytest.raises(RuntimeError, match="closed"):
        conn.run("1+1")
    conn.close()
    assert len(calls) == 2, f"重试建连才应再次调用 provider: {calls}"

    before = len(calls)
    with pytest.raises(ddb.AuthenticationError, match="503"):
        ddb.DBConnectionPool(conn_params["host"], conn_params["port"], 2, auth=auth)
    assert len(calls) - before <= 2, f"池初始化不应反复重试认证: {calls}"

    bad_auth = ddb.OAuthTokenAuth(token_provider=lambda: "<html>503</html>")
    with pytest.raises(ddb.AuthenticationError, match="OAuthToken or dict"):
        ddb.Session(conn_params["host"], conn_params["port"], auth=bad_auth)

    state["fail"] = False
    recovered = ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
    try:
        assert recovered.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(recovered) == OAUTH_USER
    finally:
        recovered.close()


def test_oauth_provider_5xx_concurrent_single_flight(conn_params):
    calls, lock = [], threading.Lock()

    def provider():
        with lock:
            calls.append(1)
        time.sleep(1)
        raise HTTPError("https://gw/lambda/token", 503, "Service Unavailable", {}, None)

    auth = ddb.OAuthTokenAuth(token_provider=provider)
    results, errors = [], []
    barrier = threading.Barrier(4)

    def worker():
        barrier.wait(timeout=10)
        try:
            ddb.Session(conn_params["host"], conn_params["port"], auth=auth)
            results.append("connected")
        except ddb.AuthenticationError:
            results.append("auth_error")
        except BaseException as e:
            errors.append(f"{type(e).__name__}: {e}")

    threads = [threading.Thread(target=worker) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=30)
        assert not t.is_alive(), "并发建连在 5xx 场景下卡住"

    assert not errors, f"应统一抛 AuthenticationError: {errors}"
    assert results == ["auth_error"] * 4
    assert len(calls) == 1, f"并发刷新应被 Single-Flight 合并，实际调用 {len(calls)} 次"


def test_auth_simple_pool_invalid_auth_rejected(conn_params):
    config = ddb.SimpleDBConnectionPoolConfig(
        host=conn_params["host"],
        port=conn_params["port"],
        min_pool_size=1,
        max_pool_size=1,
        auth=ddb.TicketAuth("invalid_ticket"),
    )
    pool = None
    try:
        with pytest.raises(ddb.AuthenticationError):
            pool = ddb.SimpleDBConnectionPool(config=config)
            entry = pool.acquire(timeout=10)
            entry.run("1+1")
    finally:
        if pool is not None:
            pool.shutdown()


def _fork_child_worker(auth, host, port, calls, queue):
    try:
        conn = ddb.DBConnection()
        conn.connect(host, port, auth=auth, reconnect=True, try_reconnect_nums=3)
        inherited_calls = len(calls)
        session_info = conn.run("getCurrentSessionAndUser()")
        session_id, user = int(session_info[0]), session_info[1]

        admin = ddb.Session(host, port, USER, PASSWD)
        try:
            admin.run(f"closeSessions({[int(session_id)]})")
        finally:
            admin.close()
        assert conn.run("1+1") == 2
        after = conn.run("getCurrentSessionAndUser()")[1]
        conn.close()
        queue.put({
            "pid": os.getpid(),
            "user": user,
            "after": after,
            "inherited_calls": inherited_calls,
            "calls_after_reconnect": len(calls),
        })
    except BaseException as e:
        queue.put({"pid": os.getpid(), "error": f"{type(e).__name__}: {e}"})


@pytest.mark.filterwarnings("ignore:This process.*is multi-threaded:DeprecationWarning")
def test_oauth_auth_shared_across_forked_processes(conn_params):
    if "fork" not in multiprocessing.get_all_start_methods():
        pytest.skip("当前平台不支持 fork，无法复用同一 auth 对象跨进程")

    ctx = multiprocessing.get_context("fork")
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    auth = ddb.OAuthTokenAuth(token_provider=provider)

    parent = ddb.DBConnection()
    try:
        assert parent.connect(conn_params["host"], conn_params["port"], auth=auth) is True
        if OAUTH_USER:
            assert _get_current_user(parent) == OAUTH_USER
    finally:
        parent.close()
    parent_calls = len(calls)
    assert parent_calls == 1

    queue = ctx.Queue()
    procs = [
        ctx.Process(
            target=_fork_child_worker,
            args=(auth, conn_params["host"], conn_params["port"], calls, queue),
        )
        for _ in range(2)
    ]
    for proc in procs:
        proc.start()
    try:
        results = [queue.get(timeout=60) for _ in procs]
    finally:
        for proc in procs:
            proc.join(timeout=60)
            if proc.is_alive():
                proc.terminate()
                pytest.fail("子进程使用继承的 auth 认证时卡死（疑似 fork 后锁状态异常）")

    for proc in procs:
        assert proc.exitcode == 0, f"子进程异常退出: {proc.exitcode}"
    for result in results:
        assert "error" not in result, f"子进程认证失败: {result}"
        if OAUTH_USER:
            assert result["user"] == OAUTH_USER
            assert result["after"] == OAUTH_USER, "会话失效重连后退化为其他身份"

        assert result["inherited_calls"] == parent_calls, f"子进程未复用继承的凭据缓存: {result}"
    assert len({r["pid"] for r in results}) == len(procs)

    parent2 = ddb.DBConnection()
    try:
        assert parent2.connect(conn_params["host"], conn_params["port"], auth=auth) is True
        assert parent2.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(parent2) == OAUTH_USER
    finally:
        parent2.close()
    assert len(calls) >= 1, "父进程应能继续使用/刷新自身凭据"


def test_oauth_dbconnection_reconnect_reauthenticates(conn_params):
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    conn = ddb.DBConnection()
    try:
        assert conn.connect(
            conn_params["host"],
            conn_params["port"],
            auth=ddb.OAuthTokenAuth(token_provider=provider),
            reconnect=True,
            try_reconnect_nums=2,
        ) is True
        assert conn.run("1+1") == 2
        _assert_oauth_user(conn)

        session_id = int(conn.run("getCurrentSessionAndUser()")[0])
        _close_sessions_by_id(conn_params, [session_id])

        assert conn.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(conn) == OAUTH_USER
        assert calls == [1]
    finally:
        conn.close()


def test_oauth_reconnect_retries_request_with_refreshed_credentials(conn_params):
    table = _uniq("retry_link")
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": conn_params["fresh_token"], "expires_in": 3600}

    admin = ddb.Session(conn_params["host"], conn_params["port"], USER, PASSWD)
    conn = ddb.DBConnection()
    try:
        admin.run(f'share table(1:0, ["v"], [INT]) as {table}')
        assert conn.connect(
            conn_params["host"],
            conn_params["port"],
            auth=ddb.OAuthTokenAuth(token_provider=provider),
            reconnect=True,
            try_reconnect_nums=2,
        ) is True
        assert calls == [1]
        _assert_oauth_user(conn)

        session_id = int(conn.run("getCurrentSessionAndUser()")[0])
        _close_sessions_by_id(conn_params, [session_id])

        executed = conn.run(f"{table}.append!(table(1 as v)); exec count(*) from {table}")
        assert isinstance(executed, int) and executed >= 1
        assert admin.run(f"exec count(*) from {table}") == executed

        assert calls == [1], f"重连不应重复刷新 token: {calls}"
        if OAUTH_USER:
            assert _get_current_user(conn) == OAUTH_USER
        assert conn.run("1+1") == 2
    finally:
        conn.close()
        admin.close()


def test_session_subscribe_does_not_inherit_auth(conn_params):
    assert "auth" not in inspect.signature(ddb.Session.subscribe).parameters, (
        "Session.subscribe 不应支持 auth（本期不支持范围）"
    )
    captured = {}

    class _FakeStreamingClient:
        def subscribe(self, config=None, **kwargs):
            captured["config"] = config

    conn = ddb.session(
        host=conn_params["host"],
        port=conn_params["port"],
        auth=ddb.OAuthTokenAuth(access_token=conn_params["fresh_token"]),
    )
    try:
        conn.client = _FakeStreamingClient()
        conn.subscribe(conn_params["host"], conn_params["port"], lambda msg: None, "tbl")
    finally:
        conn.close()

    config = captured["config"]
    assert "auth" not in config
    assert config["userid"] == ""
    assert config["password"] == ""


def test_two_stage_connect_failure_keeps_previous_auth(conn_params):
    good = ddb.OAuthTokenAuth(access_token=conn_params["fresh_token"])
    conn = ddb.Session(auth=good)
    try:
        assert conn.connect(conn_params["host"], conn_params["port"]) is True
        assert conn._auth is good

        with pytest.raises(ddb.AuthenticationError):
            conn.connect(conn_params["host"], conn_params["port"], auth=ddb.TicketAuth("invalid_ticket"))
        assert conn._auth is good

        assert conn.connect(conn_params["host"], conn_params["port"]) is True
        _assert_oauth_user(conn)
    finally:
        conn.close()


def test_backward_compat_without_auth():
    anon = ddb.Session(HOST, PORT)
    try:
        assert anon._auth is None
        if _guest_script_allowed(PORT):
            assert anon.run("1+1") == 2
            assert _get_current_user(anon) == "guest"
        else:

            with pytest.raises(RuntimeError, match="Login is required"):
                anon.run("1+1")
    finally:
        anon.close()

    conn = ddb.Session(HOST, PORT, USER, PASSWD)
    try:
        assert conn._auth is None
        assert conn.run("1+1") == 2
        assert _get_current_user(conn) == USER
    finally:
        conn.close()

    pool = ddb.DBConnectionPool(HOST, PORT, 2, USER, PASSWD)
    try:
        assert pool.auth is None
        assert asyncio.run(pool.run("1+1")) == 2
        assert asyncio.run(pool.run("getCurrentSessionAndUser()"))[1] == USER
    finally:
        pool.shutDown()

    config = ddb.SimpleDBConnectionPoolConfig(
        host=HOST, port=PORT, userid=USER, password=PASSWD,
        min_pool_size=1, max_pool_size=1,
    )
    pool = ddb.SimpleDBConnectionPool(config=config)
    entry = None
    try:
        entry = pool.acquire(timeout=10)
        assert entry.run("1+1") == 2
        assert _get_current_user(entry) == USER
    finally:
        if entry is not None and not entry.is_idle:
            entry.release()
        pool.shutdown()


def _port_open(host: str, port: int, timeout: float = 2.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _closed_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def _close_sessions_on_cluster(session_ids):
    for port in (PORT_DNODE1, PORT_DNODE2):
        if not _port_open(HOST, port):
            continue
        try:
            admin = ddb.Session(HOST, port, USER, PASSWD)
        except Exception:
            continue
        try:
            admin.run(f"closeSessions({session_ids})")
        except Exception:
            pass
        finally:
            admin.close()


def _local_site(host: str, port: int):
    try:
        conn = ddb.Session(host, port, USER, PASSWD)
    except Exception:
        return None
    try:
        local_site = conn.run("getConfig()").get("localSite", "")
    except Exception:
        return None
    finally:
        conn.close()
    return ":".join(str(local_site).split(":")[:2]) or None


def _oauth_reachable(host: str, port: int, token: str) -> bool:
    try:
        conn = ddb.Session(host, port, auth=ddb.OAuthTokenAuth(access_token=token))
    except Exception:
        return False
    try:
        conn.run("1+1")
    except Exception:
        return False
    finally:
        conn.close()
    return True


def _loadbalance_available(host: str, controller: int, token: str) -> bool:
    pool = ddb.DBConnectionPool(
        host, controller, 1, loadBalance=True, auth=ddb.OAuthTokenAuth(access_token=token)
    )
    try:
        asyncio.run(pool.run("1+1"))
        return True
    except RuntimeError as e:
        return "compute group" not in str(e)
    finally:
        pool.shutDown()


def _ha_available(host: str, sites, token: str) -> bool:
    conn = ddb.Session()
    try:
        conn.connect(
            host,
            _closed_port(),
            auth=ddb.OAuthTokenAuth(access_token=token),
            highAvailability=True,
            highAvailabilitySites=list(sites),
            reconnect=True,
            tryReconnectNums=1,
        )
        conn.run("1+1")
        return True
    except Exception:
        return False
    finally:
        conn.close()


class _LazyParams(dict):
    def __init__(self, data, loaders):
        super().__init__(data)
        self._loaders = loaders

    def __missing__(self, key):
        if key not in self._loaders:
            raise KeyError(key)
        value = self._loaders[key]()
        self[key] = value
        return value


@pytest.fixture
def cluster_params(conn_params):
    if not (_port_open(HOST, PORT_CONTROLLER) and _port_open(HOST, PORT_DNODE1)):
        pytest.skip(f"集群环境不可用: {HOST}:{PORT_CONTROLLER} / {HOST}:{PORT_DNODE1}")
    _require_oauth(HOST, PORT_CONTROLLER)
    ha_sites = []
    for port in (PORT_DNODE1, PORT_DNODE2):
        if not _port_open(HOST, port):
            continue
        if not _oauth_reachable(HOST, port, conn_params["fresh_token"]):
            continue
        site = _local_site(HOST, port)
        if site and site not in ha_sites:
            ha_sites.append(site)
    return _LazyParams(
        {
            "host": HOST,
            "controller": PORT_CONTROLLER,
            "dnode": PORT_DNODE1,
            "fresh_token": conn_params["fresh_token"],
            "ha_sites": ha_sites,
        },
        {
            "loadbalance_ok": lambda: _loadbalance_available(
                HOST, PORT_CONTROLLER, conn_params["fresh_token"]
            ),
            "ha_ok": lambda: _ha_available(HOST, ha_sites, conn_params["fresh_token"]),
        },
    )


def test_oauth_cluster_loadbalance_pool_workers_authenticated(cluster_params):
    if not cluster_params["loadbalance_ok"]:
        pytest.skip("集群计算组限制：OAuth 用户无 loadBalance 权限，跳过该场景")
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": cluster_params["fresh_token"], "expires_in": 3600}

    pool = ddb.DBConnectionPool(
        cluster_params["host"],
        cluster_params["controller"],
        3,
        loadBalance=True,
        reConnect=True,
        auth=ddb.OAuthTokenAuth(token_provider=provider),
    )
    try:
        assert asyncio.run(pool.run("1+1")) == 2
        session_ids = [int(x) for x in pool.getSessionId()]
        assert len(session_ids) == 3
        if OAUTH_USER:
            for _ in range(3):
                assert asyncio.run(pool.run("getCurrentSessionAndUser()"))[1] == OAUTH_USER

        assert calls == [1]

        _close_sessions_on_cluster(session_ids)
        if OAUTH_USER:
            assert asyncio.run(pool.run("getCurrentSessionAndUser()"))[1] == OAUTH_USER
    finally:
        pool.shutDown()


def test_oauth_cluster_loadbalance_ticket_auth(cluster_params):
    if not cluster_params["loadbalance_ok"]:
        pytest.skip("集群计算组限制：loadBalance 不可用，跳过该场景")
    helper = ddb.Session(cluster_params["host"], cluster_params["controller"], USER, PASSWD)
    try:
        ticket = helper.run("getAuthenticatedUserTicket()")
    finally:
        helper.close()
    assert isinstance(ticket, str) and ticket

    conn = ddb.Session(cluster_params["host"], cluster_params["dnode"], auth=ddb.TicketAuth(ticket))
    try:
        assert conn.run("1+1") == 2
        assert _get_current_user(conn) == USER
    finally:
        conn.close()

    pool = ddb.DBConnectionPool(
        cluster_params["host"], cluster_params["controller"], 2,
        loadBalance=True, auth=ddb.TicketAuth(ticket),
    )
    try:
        assert asyncio.run(pool.run("getCurrentSessionAndUser()"))[1] == USER
    finally:
        pool.shutDown()


def test_oauth_cluster_loadbalance_over_ssl(cluster_params):
    if not cluster_params["loadbalance_ok"]:
        pytest.skip("集群计算组限制：OAuth 用户无 loadBalance 权限，跳过该场景")
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": cluster_params["fresh_token"], "expires_in": 3600}

    auth = ddb.OAuthTokenAuth(token_provider=provider)
    ssl_target = {"host": cluster_params["host"], "port": cluster_params["controller"]}
    if not _ssl_supported(ssl_target, auth):
        pytest.skip("集群 controller 未启用 TLS，跳过集群 SSL 链路")

    conn = ddb.Session(
        cluster_params["host"], cluster_params["controller"], auth=auth, enableSSL=True
    )
    try:
        assert conn.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(conn) == OAUTH_USER
    finally:
        conn.close()

    pool = ddb.DBConnectionPool(
        cluster_params["host"], cluster_params["controller"], 2,
        loadBalance=True, enableSSL=True, auth=auth,
    )
    try:
        assert asyncio.run(pool.run("1+1")) == 2
        if OAUTH_USER:
            assert asyncio.run(pool.run("getCurrentSessionAndUser()"))[1] == OAUTH_USER
        assert len(pool.getSessionId()) == 2
    finally:
        pool.shutDown()
    assert calls == [1], f"TLS 链路共享 ticket 不应重复刷新: {calls}"


def test_oauth_cluster_loadbalance_over_ssl_reconnect(cluster_params):
    if not cluster_params["loadbalance_ok"]:
        pytest.skip("集群计算组限制：OAuth 用户无 loadBalance 权限，跳过该场景")
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": cluster_params["fresh_token"], "expires_in": 3600}

    auth = ddb.OAuthTokenAuth(token_provider=provider)
    ssl_target = {"host": cluster_params["host"], "port": cluster_params["controller"]}
    if not _ssl_supported(ssl_target, auth):
        pytest.skip("集群 controller 未启用 TLS，跳过集群 SSL 重连场景")

    pool = ddb.DBConnectionPool(
        cluster_params["host"], cluster_params["controller"], 2,
        loadBalance=True, enableSSL=True, reConnect=True, auth=auth,
    )
    try:
        assert asyncio.run(pool.run("1+1")) == 2
        _close_sessions_on_cluster([int(x) for x in pool.getSessionId()])
        assert asyncio.run(pool.run("1+1")) == 2
        if OAUTH_USER:
            assert asyncio.run(pool.run("getCurrentSessionAndUser()"))[1] == OAUTH_USER
    finally:
        pool.shutDown()
    assert calls == [1]


def test_enable_client_auth_cluster_blocks_guest_allows_sso(cluster_params):
    probe = ddb.Session(cluster_params["host"], cluster_params["controller"])
    try:
        probe.run("1+1")
        pytest.skip("集群未开启 enableClientAuth，跳过强制认证场景")
    except RuntimeError as e:
        assert "Login is required" in str(e)
    finally:
        probe.close()

    for port in (cluster_params["controller"], cluster_params["dnode"]):
        anon = ddb.Session(cluster_params["host"], port)
        try:
            with pytest.raises(RuntimeError, match="Login is required"):
                anon.run("1+1")
        finally:
            anon.close()

    oauth_conn = ddb.Session(
        cluster_params["host"], cluster_params["controller"],
        auth=ddb.OAuthTokenAuth(access_token=cluster_params["fresh_token"]),
    )
    try:
        assert oauth_conn.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(oauth_conn) == OAUTH_USER
    finally:
        oauth_conn.close()

    admin = ddb.Session(cluster_params["host"], cluster_params["controller"], USER, PASSWD)
    try:
        ticket = admin.run("getAuthenticatedUserTicket()")
    finally:
        admin.close()
    ticket_conn = ddb.Session(
        cluster_params["host"], cluster_params["controller"], auth=ddb.TicketAuth(ticket)
    )
    try:
        assert ticket_conn.run("1+1") == 2
    finally:
        ticket_conn.close()

    with pytest.raises(ddb.AuthenticationError) as exc_info:
        ddb.Session(
            cluster_params["host"], cluster_params["controller"],
            auth=ddb.TicketAuth("invalid_ticket"),
        )
    assert "Login is required" not in str(exc_info.value)

    with pytest.raises(ddb.AuthenticationError):
        ddb.DBConnectionPool(
            cluster_params["host"], cluster_params["controller"], 2,
            loadBalance=True, auth=ddb.TicketAuth("invalid_ticket"),
        )


def test_oauth_ha_failover_to_backup_site_authenticated(cluster_params):
    if not (cluster_params["ha_sites"] and cluster_params["ha_ok"]):
        pytest.skip("无可访问站点或 HA 建连不可用，跳过 HA 站点切换场景")
    dead_port = _closed_port()
    if _port_open(cluster_params["host"], dead_port):
        pytest.skip(f"{dead_port} 端口已被占用，无法构造主站点不可达场景")

    conn = ddb.Session()
    conn.connect(
        cluster_params["host"],
        dead_port,
        auth=ddb.OAuthTokenAuth(access_token=cluster_params["fresh_token"]),
        highAvailability=True,
        highAvailabilitySites=cluster_params["ha_sites"],
        reconnect=True,
        tryReconnectNums=1,
    )
    try:
        assert conn.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(conn) == OAUTH_USER
    finally:
        conn.close()


def test_oauth_ha_reconnect_after_session_closed(cluster_params):
    if not (cluster_params["ha_sites"] and cluster_params["ha_ok"]):
        pytest.skip("无可访问站点或 HA 建连不可用，跳过 HA 重连场景")
    calls = []

    def provider():
        calls.append(1)
        return {"access_token": cluster_params["fresh_token"], "expires_in": 1}

    conn = ddb.Session()
    conn.connect(
        cluster_params["host"],
        cluster_params["dnode"],
        auth=ddb.OAuthTokenAuth(token_provider=provider, expires_in=1, refresh_margin_seconds=0),
        highAvailability=True,
        highAvailabilitySites=cluster_params["ha_sites"],
        reconnect=True,
        tryReconnectNums=2,
    )
    try:
        assert conn.run("1+1") == 2
        if OAUTH_USER:
            assert _get_current_user(conn) == OAUTH_USER
        assert calls == [1]

        admins = []
        for site in cluster_params["ha_sites"]:
            parts = site.split(":")
            admins.append(ddb.Session(parts[0], int(parts[1]), USER, PASSWD))
        try:
            for _ in range(5):
                for admin in admins:
                    admin.run(f"closeSessions({conn.getSessionId()})")
                time.sleep(1.3)
                if OAUTH_USER:
                    assert _get_current_user(conn) == OAUTH_USER
                if len(calls) > 1:
                    break
        finally:
            for admin in admins:
                admin.close()
        assert calls == [1, 1]
    finally:
        conn.close()


def _guest_script_allowed(port: int) -> bool:
    anon = ddb.Session(HOST, port)
    try:
        anon.run("1+1")
        return True
    except RuntimeError:
        return False
    finally:
        anon.close()


@pytest.fixture
def client_auth_enforced(conn_params):
    if _guest_script_allowed(conn_params["port"]):
        pytest.skip("Server 未开启 enableClientAuth=true，跳过客户端强制认证用例")
    return True


def test_enable_client_auth_blocks_guest_script(client_auth_enforced, conn_params):
    anon = ddb.Session(conn_params["host"], conn_params["port"])
    try:
        with pytest.raises(RuntimeError):
            anon.run("1+1")
        with pytest.raises(RuntimeError):
            anon.run("getCurrentSessionAndUser()")
    finally:
        anon.close()

    conn = ddb.Session(conn_params["host"], conn_params["port"], USER, PASSWD)
    try:
        assert conn.run("1+1") == 2
    finally:
        conn.close()


def test_enable_client_auth_allows_sso_oauth_and_ticket(client_auth_enforced, conn_params):
    oauth = ddb.Session(
        conn_params["host"], conn_params["port"],
        auth=ddb.OAuthTokenAuth(access_token=conn_params["fresh_token"]),
    )
    try:
        assert oauth.run("1+1") == 2
        _assert_oauth_user(oauth)
    finally:
        oauth.close()

    ticket = _get_sso_ticket()
    conn = ddb.Session(conn_params["host"], conn_params["port"], auth=ddb.TicketAuth(ticket))
    try:
        assert conn.run("1+1") == 2
        assert _get_current_user(conn) == USER
    finally:
        conn.close()


def test_enable_client_auth_pool_workers_never_guest(client_auth_enforced, conn_params):
    calls = []
    state = {"broken": False}

    def provider():
        calls.append(1)
        if state["broken"]:
            raise RuntimeError("lambda down")
        return {"access_token": conn_params["fresh_token"], "expires_in": 1}

    pool = ddb.DBConnectionPool(
        conn_params["host"], conn_params["port"], 2,
        reConnect=True, tryReconnectNums=2,
        auth=ddb.OAuthTokenAuth(token_provider=provider, expires_in=1, refresh_margin_seconds=0),
    )
    try:
        assert asyncio.run(pool.run("1+1")) == 2
        if OAUTH_USER:
            assert asyncio.run(pool.run("getCurrentSessionAndUser()"))[1] == OAUTH_USER

        _close_sessions_by_id(conn_params, [int(x) for x in pool.getSessionId()])
        state["broken"] = True
        time.sleep(1.3)

        with pytest.raises(ddb.AuthenticationError) as excinfo:
            asyncio.run(pool.run("1+1"))
        assert "Login is required" not in str(excinfo.value)

        with pytest.raises(ddb.AuthenticationError):
            asyncio.run(pool.run("1+1"))
    finally:
        pool.shutDown()


def test_enable_client_auth_rejects_invalid_ticket(client_auth_enforced, conn_params):
    with pytest.raises(ddb.AuthenticationError):
        ddb.Session(conn_params["host"], conn_params["port"], auth=ddb.TicketAuth("invalid_ticket"))

    conn = ddb.DBConnection()
    with pytest.raises(ddb.AuthenticationError):
        conn.connect(conn_params["host"], conn_params["port"], auth=ddb.TicketAuth("invalid_ticket"))
    with pytest.raises(RuntimeError, match="connection has been closed"):
        conn.run("1+1")


def test_unsupported_components_do_not_accept_auth():
    for name in ("ThreadedClient", "ThreadPooledClient", "MultithreadedTableWriter"):
        cls = getattr(ddb, name, None)
        if cls is None:
            continue
        assert "auth" not in inspect.signature(cls.__init__).parameters, (
            f"{name} 不应支持 auth（本期不支持范围）"
        )
        if hasattr(cls, "subscribe"):
            assert "auth" not in inspect.signature(cls.subscribe).parameters, (
                f"{name}.subscribe 不应支持 auth（本期不支持范围）"
            )

        with pytest.raises((TypeError, ValueError)):
            cls(auth=ddb.TicketAuth("t"))

    try:
        from dolphindb.cep import Event, EventClient
        import dolphindb.settings as keys
        from dolphindb.typing import Scalar
    except ImportError:
        return

    class _SsoContractEvent(Event):
        a: Scalar[keys.DT_INT]

    assert "auth" not in inspect.signature(EventClient.__init__).parameters, (
        "EventClient 不应支持 auth（本期不支持范围）"
    )

    client = EventClient([_SsoContractEvent])
    assert "auth" not in inspect.signature(client.subscribe).parameters, (
        "EventClient.subscribe 不应支持 auth（本期不支持范围）"
    )
