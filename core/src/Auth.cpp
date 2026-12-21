#include "Auth.h"
#include "PyGilGuard.h"

#include <algorithm>
#include <stdexcept>
#include <vector>

#include "DolphinDBImp.h"
#include "Dictionary.h"
#include "Exceptions.h"
#include "Util.h"
#include "pybind11/pybind11.h"

namespace dolphindb {

namespace {

class RefreshingResetGuard {
public:
    explicit RefreshingResetGuard(AuthState &state) : state_(state) {}
    ~RefreshingResetGuard() {
        if (!released_) {
            std::lock_guard<std::mutex> lock(state_.mu);
            state_.refreshing = false;
            state_.cv.notify_all();
        }
    }
    void disarm() {
        released_ = true;
    }
    RefreshingResetGuard(const RefreshingResetGuard &) = delete;
    RefreshingResetGuard &operator=(const RefreshingResetGuard &) = delete;

private:
    AuthState &state_;
    bool released_ = false;
};

void runAuthByTicket(DBConnectionImpl &conn, const std::string &ticket) {
    if (ticket.empty()) {
        throw AuthenticationException("Authentication ticket must not be empty.");
    }
    std::vector<ConstantSP> args = {Util::createString(ticket)};
    conn.run("authenticateByTicket", args);
}

std::string runOAuthLogin(
    DBConnectionImpl &conn,
    const std::string &tokenType,
    const std::string &accessToken,
    int expiresIn) {
    if (accessToken.empty()) {
        throw AuthenticationException("OAuth access_token must not be empty.");
    }
    DictionarySP params = Util::createDictionary(DT_STRING, DT_STRING);
    params->set(Util::createString("token_type"), Util::createString(tokenType.empty() ? "Bearer" : tokenType));
    params->set(Util::createString("access_token"), Util::createString(accessToken));
    params->set(Util::createString("expires_in"), Util::createString(std::to_string(expiresIn)));

    std::vector<ConstantSP> args = {Util::createString("implicit"), params};
    ConstantSP res = conn.run("oauthLogin", args);
    if (res.isNull() || res->isNull()) {
        throw AuthenticationException("oauthLogin returned empty ticket.");
    }
    std::string ticket = res->getString();
    if (ticket.empty()) {
        throw AuthenticationException("oauthLogin returned empty ticket.");
    }
    return ticket;
}

std::chrono::milliseconds resolveWaitTimeout(std::chrono::milliseconds waitTimeout) {
    if (waitTimeout.count() <= 0) {
        return std::chrono::milliseconds(30000);
    }
    return std::max(std::chrono::milliseconds(15000), std::min(waitTimeout, std::chrono::milliseconds(60000)));
}

void authenticateWithTicketChecked(DBConnectionImpl &conn, const std::string &ticket, const char *prefix) {
    try {
        runAuthByTicket(conn, ticket);
    } catch (TagResponse &) {
        conn.close();
        throw;
    } catch (IOException &) {
        conn.close();
        throw;
    } catch (AuthenticationException &) {
        conn.close();
        throw;
    } catch (std::exception &e) {
        conn.close();
        throw AuthenticationException(std::string(prefix) + e.what());
    }
}

bool tryAuthenticateFreshTicket(
    DBConnectionImpl &conn,
    AuthState &state,
    const std::string &freshTicket,
    uint64_t freshGen,
    int &relayAttempt,
    uint64_t &seenGen) {
    try {
        runAuthByTicket(conn, freshTicket);
        return true;
    } catch (TagResponse &) {
        conn.close();
        throw;
    } catch (IOException &) {
        conn.close();
        throw;
    } catch (AuthenticationException &) {
        conn.close();
        throw;
    } catch (std::exception &e) {
        if (relayAttempt == 0) {
            {
                std::lock_guard<std::mutex> lock(state.mu);
                if (state.refreshGeneration == freshGen && state.cachedTicket == freshTicket) {
                    state.cachedTicket.clear();
                    state.ticketExpiresAt = {};
                }
            }
            ++relayAttempt;
            seenGen = freshGen;
            return false;
        }
        conn.close();
        throw AuthenticationException(std::string("Ticket authentication failed: ") + e.what());
    }
}

} // namespace

std::chrono::seconds computeEffectiveTtl(int expiresIn, int refreshMarginSeconds) {
    if (expiresIn <= 0) {
        return std::chrono::seconds(0);
    }
    if (expiresIn <= refreshMarginSeconds) {
        return std::chrono::seconds(std::max(1, expiresIn / 2));
    }
    return std::chrono::seconds(expiresIn - refreshMarginSeconds);
}

std::shared_ptr<AuthState> AuthState::createTicket(const std::string &ticket) {
    if (ticket.empty()) {
        throw std::invalid_argument("ticket must not be empty.");
    }
    auto state = std::make_shared<AuthState>();
    state->mode = AuthMode::TICKET;
    state->staticTicket = ticket;
    return state;
}

std::shared_ptr<AuthState> AuthState::createOAuth(
    const std::string &accessToken,
    const std::string &tokenType,
    int expiresIn,
    std::function<OAuthTokenInfo()> provider,
    int refreshMarginSeconds) {
    if (accessToken.empty() && !provider) {
        throw std::invalid_argument("OAuthTokenAuth requires access_token or token_provider.");
    }
    if (expiresIn <= 0) {
        throw std::invalid_argument("expires_in must be positive.");
    }
    if (refreshMarginSeconds < 0) {
        throw std::invalid_argument("refresh_margin_seconds must be non-negative.");
    }

    auto state = std::make_shared<AuthState>();
    state->mode = AuthMode::OAUTH_ACCESS_TOKEN;
    state->oauthAccessToken = accessToken;
    state->oauthTokenType = tokenType.empty() ? "Bearer" : tokenType;
    state->oauthExpiresIn = expiresIn;
    state->refreshMarginSeconds = refreshMarginSeconds;
    state->tokenProvider = std::move(provider);
    if (!accessToken.empty()) {
        auto now = std::chrono::steady_clock::now();
        state->tokenHardExpiresAt = now + std::chrono::seconds(expiresIn);
        state->tokenExpiresAt = now + computeEffectiveTtl(expiresIn, refreshMarginSeconds);
    }
    return state;
}

void authenticateSession(DBConnectionImpl &conn, AuthState &state, std::chrono::milliseconds waitTimeout) {
    ConditionalGilRelease gilRelease;

    if (state.mode == AuthMode::PASSWORD) {
        return;
    }

    if (state.mode == AuthMode::TICKET) {
        std::string ticket;
        {
            std::lock_guard<std::mutex> lock(state.mu);
            ticket = state.staticTicket;
        }
        authenticateWithTicketChecked(conn, ticket, "Ticket authentication failed: ");
        return;
    }

    // Tier 1: fast path outside Single-Flight using an unexpired cached ticket.
    std::string cachedTicket;
    std::chrono::steady_clock::time_point ticketExpiresAt{};
    uint64_t seenGen = 0;

    {
        std::lock_guard<std::mutex> lock(state.mu);
        cachedTicket = state.cachedTicket;
        ticketExpiresAt = state.ticketExpiresAt;
        seenGen = state.refreshGeneration;
    }

    auto now = std::chrono::steady_clock::now();
    if (!cachedTicket.empty() && now < ticketExpiresAt) {
        try {
            runAuthByTicket(conn, cachedTicket);
            return;
        } catch (TagResponse &) {
            conn.close();
            throw;
        } catch (IOException &) {
            conn.close();
            throw;
        } catch (std::exception &) {
            // Ticket may have been invalidated by another login; clear stale cache for this
            // generation before entering Single-Flight Tier 2/3.
            std::lock_guard<std::mutex> lock(state.mu);
            if (state.refreshGeneration == seenGen && state.cachedTicket == cachedTicket) {
                state.cachedTicket.clear();
                state.ticketExpiresAt = {};
            }
        }
    }

    // Tier 2 (cached access_token -> oauthLogin) & Tier 3 (token_provider -> oauthLogin)
    // are both serialized inside the Single-Flight state.refreshing block to avoid concurrent
    // oauthLogin calls invalidating each other's tickets or overwriting newer cached tickets.
    const auto effectiveWait = resolveWaitTimeout(waitTimeout);
    int relayAttempt = 0;

    while (true) {
        std::string cachedToken;
        std::string cachedTokenType;
        int cachedExpiresIn = 3600;
        std::chrono::steady_clock::time_point tokenExpiresAt{};
        std::chrono::steady_clock::time_point tokenHardExpiresAt{};
        bool hasProvider = false;

        {
            std::unique_lock<std::mutex> lock(state.mu);
            now = std::chrono::steady_clock::now();
            if (state.refreshGeneration != seenGen && !state.cachedTicket.empty() && now < state.ticketExpiresAt) {
                std::string freshTicket = state.cachedTicket;
                uint64_t freshGen = state.refreshGeneration;
                lock.unlock();
                if (tryAuthenticateFreshTicket(conn, state, freshTicket, freshGen, relayAttempt, seenGen)) {
                    return;
                }
                continue;
            }
            if (!state.refreshing && state.refreshGeneration != seenGen && !state.lastRefreshError.empty()) {
                std::string err = state.lastRefreshError;
                lock.unlock();
                conn.close();
                throw AuthenticationException(err);
            }

            if (state.refreshing) {
                bool finished = state.cv.wait_for(lock, effectiveWait, [&state]() { return !state.refreshing; });
                if (!finished) {
                    lock.unlock();
                    conn.close();
                    throw IOException("Timed out waiting for concurrent OAuth token refresh.");
                }
                if (!state.lastRefreshError.empty()) {
                    std::string err = state.lastRefreshError;
                    lock.unlock();
                    conn.close();
                    throw AuthenticationException(err);
                }
                now = std::chrono::steady_clock::now();
                if (state.refreshGeneration != seenGen && !state.cachedTicket.empty() && now < state.ticketExpiresAt) {
                    std::string freshTicket = state.cachedTicket;
                    uint64_t freshGen = state.refreshGeneration;
                    lock.unlock();
                    if (tryAuthenticateFreshTicket(conn, state, freshTicket, freshGen, relayAttempt, seenGen)) {
                        return;
                    }
                    continue;
                }
                // Leader cached a valid access_token before hitting a transient socket/TagResponse error.
                // Allow one relay attempt to compete for Single-Flight and exchange it for a ticket.
                if (relayAttempt == 0 && !state.oauthAccessToken.empty() && now < state.tokenExpiresAt) {
                    ++relayAttempt;
                    seenGen = state.refreshGeneration;
                    continue;
                }
                lock.unlock();
                conn.close();
                throw IOException("Concurrent OAuth login was interrupted by a transient connection error.");
            }

            state.refreshing = true;
            state.lastRefreshError.clear();
            cachedToken = state.oauthAccessToken;
            cachedTokenType = state.oauthTokenType;
            cachedExpiresIn = state.oauthExpiresIn;
            tokenExpiresAt = state.tokenExpiresAt;
            tokenHardExpiresAt = state.tokenHardExpiresAt;
            hasProvider = static_cast<bool>(state.tokenProvider);
        }

        RefreshingResetGuard refreshGuard(state);
        now = std::chrono::steady_clock::now();

        // Tier 2 inside Single-Flight: reuse unexpired cached access_token without calling token_provider.
        if (!cachedToken.empty() && now < tokenExpiresAt) {
            auto remainingSec = std::chrono::duration_cast<std::chrono::seconds>(tokenHardExpiresAt - now).count();
            int effectiveExpiresIn = static_cast<int>(std::min<long long>(
                cachedExpiresIn,
                std::max<long long>(1LL, remainingSec)));
            try {
                std::string newTicket = runOAuthLogin(conn, cachedTokenType, cachedToken, effectiveExpiresIn);
                auto ticketTtl = computeEffectiveTtl(effectiveExpiresIn, state.refreshMarginSeconds);
                auto newExpiresAt = std::min(tokenExpiresAt, std::chrono::steady_clock::now() + ticketTtl);
                {
                    std::lock_guard<std::mutex> lock(state.mu);
                    state.cachedTicket = newTicket;
                    state.ticketExpiresAt = newExpiresAt;
                    ++state.refreshGeneration;
                    state.lastRefreshError.clear();
                    state.refreshing = false;
                }
                refreshGuard.disarm();
                state.cv.notify_all();
                return;
            } catch (TagResponse &) {
                {
                    std::lock_guard<std::mutex> lock(state.mu);
                    state.refreshing = false;
                }
                refreshGuard.disarm();
                state.cv.notify_all();
                conn.close();
                throw;
            } catch (IOException &) {
                {
                    std::lock_guard<std::mutex> lock(state.mu);
                    state.refreshing = false;
                }
                refreshGuard.disarm();
                state.cv.notify_all();
                conn.close();
                throw;
            } catch (std::exception &) {
                // Access token rejected or expired server-side; fall through to Tier 3 inside the same Single-Flight turn.
            }
        }

        // Tier 3 inside Single-Flight: invoke token_provider() + oauthLogin("implicit", ...).
        if (!hasProvider) {
            std::string errMsg = "OAuth access_token is expired or rejected and no token_provider is configured.";
            {
                std::lock_guard<std::mutex> lock(state.mu);
                state.lastRefreshError = errMsg;
                ++state.refreshGeneration;
                state.refreshing = false;
            }
            refreshGuard.disarm();
            state.cv.notify_all();
            conn.close();
            throw AuthenticationException(errMsg);
        }

        OAuthTokenInfo info;
        std::chrono::steady_clock::time_point tokenDeadline{};
        std::chrono::steady_clock::time_point tokenHardDeadline{};
        try {
            {
                ActiveAuthCallbackGuard cbGuard(&state);
                info = state.tokenProvider();
            }
            auto tokenAcquiredAt = std::chrono::steady_clock::now();
            tokenHardDeadline = tokenAcquiredAt + std::chrono::seconds(info.expiresIn);
            tokenDeadline = tokenAcquiredAt + computeEffectiveTtl(info.expiresIn, state.refreshMarginSeconds);
            std::string newTicket = runOAuthLogin(conn, info.tokenType, info.accessToken, info.expiresIn);

            {
                std::lock_guard<std::mutex> lock(state.mu);
                state.oauthAccessToken = info.accessToken;
                state.oauthTokenType = info.tokenType.empty() ? "Bearer" : info.tokenType;
                state.oauthExpiresIn = info.expiresIn;
                state.tokenExpiresAt = tokenDeadline;
                state.tokenHardExpiresAt = tokenHardDeadline;
                state.cachedTicket = newTicket;
                state.ticketExpiresAt = tokenDeadline;
                ++state.refreshGeneration;
                state.lastRefreshError.clear();
                state.refreshing = false;
            }
            refreshGuard.disarm();
            state.cv.notify_all();
            return;
        } catch (TagResponse &) {
            {
                std::lock_guard<std::mutex> lock(state.mu);
                if (!info.accessToken.empty()) {
                    state.oauthAccessToken = info.accessToken;
                    state.oauthTokenType = info.tokenType.empty() ? "Bearer" : info.tokenType;
                    state.oauthExpiresIn = info.expiresIn;
                    state.tokenExpiresAt = tokenDeadline;
                    state.tokenHardExpiresAt = tokenHardDeadline;
                }
                state.refreshing = false;
            }
            refreshGuard.disarm();
            state.cv.notify_all();
            conn.close();
            throw;
        } catch (IOException &) {
            {
                std::lock_guard<std::mutex> lock(state.mu);
                if (!info.accessToken.empty()) {
                    state.oauthAccessToken = info.accessToken;
                    state.oauthTokenType = info.tokenType.empty() ? "Bearer" : info.tokenType;
                    state.oauthExpiresIn = info.expiresIn;
                    state.tokenExpiresAt = tokenDeadline;
                    state.tokenHardExpiresAt = tokenHardDeadline;
                }
                state.refreshing = false;
            }
            refreshGuard.disarm();
            state.cv.notify_all();
            conn.close();
            throw;
        } catch (AuthenticationException &e) {
            {
                std::lock_guard<std::mutex> lock(state.mu);
                state.lastRefreshError = e.what();
                ++state.refreshGeneration;
                state.refreshing = false;
            }
            refreshGuard.disarm();
            state.cv.notify_all();
            conn.close();
            throw;
        } catch (std::exception &e) {
            std::string errMsg = std::string("OAuth authentication failed: ") + e.what();
            {
                std::lock_guard<std::mutex> lock(state.mu);
                state.lastRefreshError = errMsg;
                ++state.refreshGeneration;
                state.refreshing = false;
            }
            refreshGuard.disarm();
            state.cv.notify_all();
            conn.close();
            throw AuthenticationException(errMsg);
        }
    }
}

std::vector<const void *> &activeAuthCallbackStates() {
    static thread_local std::vector<const void *> states;
    return states;
}

} // namespace dolphindb
