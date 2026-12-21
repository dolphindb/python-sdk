#ifndef AUTH_H_
#define AUTH_H_

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

#include "Exports.h"

namespace dolphindb {

class DBConnectionImpl;

enum class AuthMode {
    PASSWORD,
    TICKET,
    OAUTH_ACCESS_TOKEN
};

struct OAuthTokenInfo {
    std::string accessToken;
    std::string tokenType = "Bearer";
    int expiresIn = 3600;
};

struct EXPORT_DECL AuthState {
    std::mutex mu;
    std::condition_variable cv;
    bool refreshing = false;

    AuthMode mode = AuthMode::PASSWORD;
    std::string staticTicket;

    std::string oauthAccessToken;
    std::string oauthTokenType = "Bearer";
    int oauthExpiresIn = 3600;
    int refreshMarginSeconds = 60;
    std::function<OAuthTokenInfo()> tokenProvider;

    std::string cachedTicket;
    std::chrono::steady_clock::time_point ticketExpiresAt{};
    std::chrono::steady_clock::time_point tokenExpiresAt{};
    std::chrono::steady_clock::time_point tokenHardExpiresAt{};
    uint64_t refreshGeneration = 0;
    std::string lastRefreshError;

    static std::shared_ptr<AuthState> createTicket(const std::string &ticket);
    static std::shared_ptr<AuthState> createOAuth(
        const std::string &accessToken,
        const std::string &tokenType,
        int expiresIn,
        std::function<OAuthTokenInfo()> provider,
        int refreshMarginSeconds);
};

std::chrono::seconds computeEffectiveTtl(int expiresIn, int refreshMarginSeconds);

void authenticateSession(DBConnectionImpl &conn, AuthState &state, std::chrono::milliseconds waitTimeout);

} // namespace dolphindb

#endif /* AUTH_H_ */
