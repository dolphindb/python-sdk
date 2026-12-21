/*
 * DolphinDB.cpp
 *
 *  Created on: Sep 22, 2018
 *      Author: dzhou
 */

#include <algorithm>
#include <random>
#include <cstddef>
#include <ctime>
#include <exception>
#include <fstream>
#include <istream>
#include <limits>
#include <stack>
#include <regex>
#include <vector>
#include <pybind11/gil.h>
#include "PyGilGuard.h"
#include "Concurrent.h"
#include "Constant.h"
#include "Exceptions.h"
#ifndef WINDOWS
#include <uuid/uuid.h>
#else
#include <Objbase.h>
#endif

#include "ConstantImp.h"
#include "ConstantMarshall.h"
#include "DolphinDB.h"
#include "Auth.h"
#include "ScalarImp.h"
#include "DolphinDBImp.h"
#include "Util.h"
#include "Logger.h"
#include "Domain.h"
#include "DBConnectionPoolImpl.h"
#include "PytoDdbRowPool.h"
#include "Wrappers.h"
#include "pybind11/numpy.h"

using std::ifstream;

#ifdef INDEX64
namespace std {
int min(int a, INDEX b) {
    return a < b ? a : (int)b;
}

int min(INDEX a, int b) {
    return a < b ? (int)a : b;
}
}    // namespace std
#endif


#define RECORDTIME(name) //RecordTime _##name(name)



namespace dolphindb {

#ifdef WINDOWS
constexpr int KEEP_ALIVE_CNT = 10;
#else
constexpr int KEEP_ALIVE_CNT = 3;
#endif

std::chrono::milliseconds keepAliveTimeToNetTimeout(int keepAliveTime) {
    return std::chrono::milliseconds(static_cast<long long>(keepAliveTime) * KEEP_ALIVE_CNT * 1000);
}

std::chrono::milliseconds minPositiveTimeout(std::chrono::milliseconds lhs, std::chrono::milliseconds rhs) {
    if (lhs.count() <= 0)
        return rhs;
    if (rhs.count() <= 0)
        return lhs;
    return std::min(lhs, rhs);
}

int timeoutToInt(std::chrono::milliseconds timeout) {
    if (timeout.count() > std::numeric_limits<int>::max())
        throw RuntimeException("The timeout value is too large.");
    return static_cast<int>(timeout.count());
}


string Constant::EMPTY("");
string Constant::NULL_STR("NULL");
ConstantSP Constant::void_(new Void());
ConstantSP Constant::null_(new Void(true));
ConstantSP Constant::true_(new Bool(true));
ConstantSP Constant::false_(new Bool(false));
ConstantSP Constant::one_(new Int(1));



int Constant::serialize(char*  /*buf*/, int  /*bufSize*/, INDEX  /*indexStart*/, int  /*offset*/, int  /*cellCountToSerialize*/, int&  /*numElement*/, int&  /*partial*/) const {
    throw RuntimeException(Util::getDataFormString(getForm())+"_"+Util::getDataTypeString(getType())+" serialize cell method not supported");
}

int Constant::serialize(char*  /*buf*/, int  /*bufSize*/, INDEX  /*indexStart*/, int  /*offset*/, int&  /*numElement*/, int&  /*partial*/) const {
    throw RuntimeException(Util::getDataFormString(getForm())+"_"+Util::getDataTypeString(getType())+" serialize method not supported");
}

IO_ERR Constant::deserialize(DataInputStream*  /*in*/, INDEX  /*indexStart*/, INDEX  /*targetNumElement*/, INDEX&  /*numElement*/) {
    throw RuntimeException(Util::getDataFormString(getForm())+"_"+Util::getDataTypeString(getType())+" deserialize method not supported");
}

ConstantSP Constant::getRowLabel() const {
    return void_;
}

ConstantSP Constant::getColumnLabel() const {
    return void_;
}

// keepAliveTime is unused; retained for existing callers.
// Network settings are applied by connect().
DBConnection::DBConnection(bool enableSSL, bool asynTask, int keepAliveTime, bool compress, PARSER_TYPE parser,
                           bool isReverseStreaming, int sqlStd)
    : conn_(new DBConnectionImpl(enableSSL, asynTask, compress, parser, isReverseStreaming, sqlStd)),
      netTimeout_(-1), timeout_(-1), uid_(""), pwd_(""), ha_(false), enableSSL_(enableSSL), asynTask_(asynTask), compress_(compress), nodes_({}),
      lastConnNodeIndex_(0), parser_(parser), protocol_(PROTOCOL_DDB), reconnect_(false), closed_(true), msg_(true),
      tryReconnectNums_(-1), runSeqNo_(0), nodeMap_({}) {}

DBConnection::DBConnection(DBConnection&& oth) :
		conn_(std::move(oth.conn_)), netTimeout_(oth.netTimeout_), timeout_(oth.timeout_), uid_(std::move(oth.uid_)), pwd_(std::move(oth.pwd_)),
		initialScript_(std::move(oth.initialScript_)), ha_(oth.ha_), enableSSL_(oth.enableSSL_),
		asynTask_(oth.asynTask_), compress_(oth.compress_), nodes_(std::move(oth.nodes_)),
		lastConnNodeIndex_(oth.lastConnNodeIndex_), parser_(oth.parser_), protocol_(oth.protocol_),
		reconnect_(oth.reconnect_), closed_(oth.closed_.load()), authenticating_(oth.authenticating_.load()),
		connectingInProgress_(oth.connectingInProgress_.load()), msg_(oth.msg_),
		tryReconnectNums_(oth.tryReconnectNums_), runSeqNo_(oth.runSeqNo_), nodeMap_(std::move(oth.nodeMap_)), authState_(std::move(oth.authState_)) {}

DBConnection& DBConnection::operator=(DBConnection&& oth) {
    if (this == &oth) { return *this; }
    conn_ = std::move(oth.conn_);
    netTimeout_ = oth.netTimeout_;
    timeout_ = oth.timeout_;
    uid_ = std::move(oth.uid_);
	pwd_ = std::move(oth.pwd_);
	initialScript_ = std::move(oth.initialScript_);
	ha_ = oth.ha_;
	nodes_ = std::move(oth.nodes_);
	enableSSL_ = oth.enableSSL_;
	asynTask_ = oth.asynTask_;
	compress_ = oth.compress_;
	lastConnNodeIndex_ = oth.lastConnNodeIndex_;
	parser_ = oth.parser_;
	protocol_ = oth.protocol_;
	reconnect_ = oth.reconnect_;
	closed_ = oth.closed_.load();
	authenticating_.store(oth.authenticating_.load());
	connectingInProgress_.store(oth.connectingInProgress_.load());
	msg_ = oth.msg_;
	tryReconnectNums_ = oth.tryReconnectNums_;
	runSeqNo_ = oth.runSeqNo_;
    nodeMap_ = std::move(oth.nodeMap_);
    authState_ = std::move(oth.authState_);
    return *this;
}

DBConnection::~DBConnection() {
    close();
}

bool DBConnection::connect(const string &hostName, int port, const string &userId, const string &password,
                           const string &startup, bool ha, const vector<string> &highAvailabilitySites,
                           int keepAliveTime, bool reconnect, int tryReconnectNums,
                           std::chrono::milliseconds netTimeout, std::chrono::milliseconds timeout,
                           bool usePublicName, std::shared_ptr<AuthState> authState,
                           std::optional<uint64_t> connectGen) {
    if (authenticating_.load()) {
        throw AuthenticationException("Cannot invoke connect() on the same connection while authentication is in progress.");
    }
    if (authState && authState->mode != AuthMode::PASSWORD && asynTask_) {
        throw std::invalid_argument("auth cannot be used with enable_async=True.");
    }
    bool canStart = true;
    {
        std::lock_guard<std::mutex> lock(connectMutex_);
        uint64_t currentGen = conn_ ? conn_->closeGeneration() : 0;
        if (connectGen && currentGen != *connectGen) {
            canStart = false;
        } else {
            closed_ = false;
        }
    }
    if (!canStart) {
        return false;
    }
    struct ConnectFailureGuard {
        DBConnection &self;
        bool succeeded = false;
        bool preserveReconnectState = false;
        ~ConnectFailureGuard() {
            if (!succeeded) {
                if (preserveReconnectState && !self.closed_.load()) {
                    self.closeCurrentConnection();
                } else {
                    self.close();
                    self.nodes_.clear();
                    self.uid_.clear();
                    self.pwd_.clear();
                    self.reconnect_ = false;
                    self.authState_.reset();
                }
            }
        }
    } failureGuard{*this};
    authState_ = std::move(authState);
    const bool hasCustomAuth = authState_ && authState_->mode != AuthMode::PASSWORD;
    ha_ = ha;
    if (authState_ && authState_->mode != AuthMode::PASSWORD) {
        uid_.clear();
        pwd_.clear();
    } else {
        uid_ = userId;
        pwd_ = password;
    }
    initialScript_ = startup;
	reconnect_ = reconnect;
	nodes_.clear();
	lastConnNodeIndex_ = 0;
    nodeMap_.clear();
    if (keepAliveTime > 0)
        netTimeout = minPositiveTimeout(netTimeout, keepAliveTimeToNetTimeout(keepAliveTime));
    setTimeout(timeoutToInt(netTimeout), timeoutToInt(timeout));

    tryReconnectNums_ = (tryReconnectNums <= 0) ? -1 : tryReconnectNums;

    if (ha_) {
        if (conn_->isConnected()) {
            closeCurrentConnection();
        }
		for (const auto &site : highAvailabilitySites) {
			Node node(site);
			if (std::none_of(nodes_.begin(), nodes_.end(),
			                 [&node](const Node &existing) { return existing.isEqual(node); }))
				nodes_.push_back(node);
		}
		{
			bool foundfirst = false;
			Node firstnode(hostName, port);
			for (auto &one : nodes_)
				if (one.isEqual(firstnode)) {
					foundfirst = true;
					break;
				}
			if(!foundfirst)
				nodes_.push_back(firstnode);
		}
		Node connectedNode;
		TableSP table;
		while (closed_ == false) {
            int attempt = 0;
            while (conn_->isConnected() == false && closed_ == false) {
                ++attempt;
                if (tryReconnectNums_ > 0 && attempt > tryReconnectNums_) {
                    LOG_ERR("Connect failed after", tryReconnectNums_, "reconnect attempts for every node in high availability sites.");
                    if (!closed_ && !hasCustomAuth) {
                        failureGuard.preserveReconnectState = true;
                    }
                    return false;
                }
                for (auto &one : nodes_) {
					if (connectNode(one.hostName, one.port)) {
						connectedNode = one;
						break;
					}
					if (closed_) break;
					Thread::sleep(100);
                }
			}
			if (closed_) break;
			try {
				table = conn_->run("rpc(getControllerAlias(), getClusterPerf)");
                break;
			}
			catch (TagResponse& e) {
				LOG_ERR("ERROR getting other data nodes, exception:", e.what());
				string host;
				int port = 0;
				if (connected()) {
					ExceptionType type = parseException(e, host, port);
					if (type == ET_IGNORE)
						continue;
					else if (type == ET_NEWLEADER || type == ET_NODENOTAVAIL) {
						switchDataNode(host, port);
					}
				}
				else {
                    parseException(e, host, port);
					switchDataNode(host, port);
				}
            } catch (IOException &e) {
                LOG_ERR("ERROR getting other data nodes, exception:", e.what());
                switchDataNode("", 0);
            }
		}
        if (closed_ || table.isNull()) {
            return false;
        }
        if(table->getForm() != DF_TABLE){
            throw IOException("Run getClusterPerf() failed.");
        }
		VectorSP colHost = table->getColumn("host");
		VectorSP colPort = table->getColumn("port");
		VectorSP colMode = table->getColumn("mode");
		VectorSP colmaxConnections = table->getColumn("maxConnections");
		VectorSP colconnectionNum = table->getColumn("connectionNum");
        VectorSP colworkerNum = table->getColumn("workerNum");
        VectorSP colexecutorNum = table->getColumn("executorNum");
        VectorSP colPublicName;
        bool realUsePublicName = false;
        bool hasPublicName = table->contain("publicName");
        if (hasPublicName) {
            colPublicName = table->getColumn("publicName");
            realUsePublicName = usePublicName;
        }
        vector<Node> clusterNodes;
        std::unordered_set<Node, NodeHash, NodeEqual> clusterNodeSet;
        for (int i = 0; i < colMode->rows(); i++) {
            if (colMode->getInt(i) == 0) {
				int nodePort = colPort->getInt(i);
				double load;
				if (colconnectionNum->getInt(i) < colmaxConnections->getInt(i)) {
					load = (colconnectionNum->getInt(i) + colworkerNum->getInt(i) + colexecutorNum->getInt(i)) / 3.0;
				}
				else {
					load = DBL_MAX;
				}
				Node clusterNode(colHost->getString(i), nodePort, load);
				clusterNodeSet.insert(clusterNode);
				if (hasPublicName) {
					std::string publicName = colPublicName->getString(i);
					auto allHost = Util::split(publicName, ';');
					if (allHost.size() == 1 && !allHost[0].empty()) {
						clusterNodeSet.insert(Node(allHost[0], nodePort));
						if (realUsePublicName) {
							nodeMap_[Node(clusterNode.hostName, clusterNode.port)] = allHost[0];
							clusterNode.hostName = allHost[0];
						}
					}
				}
				clusterNodes.push_back(clusterNode);
			}
		}
		for (const auto &site : highAvailabilitySites) {
			Node haNode(site);
			if (clusterNodeSet.find(haNode) == clusterNodeSet.end())
				LOG_WARN("High availability site", site, "is not in cluster.");
		}
		// Compare internal/public addresses using the mapping learned from the cluster.
		auto canonicalNode = [this](Node node) {
			auto it = nodeMap_.find(node);
			if (it != nodeMap_.end())
				node.hostName = it->second;
			return node;
		};
		vector<Node> mergedNodes;
		for (const auto &node : nodes_) {
			Node canonical = canonicalNode(node);
			auto existing = std::find_if(mergedNodes.begin(), mergedNodes.end(), [&](const Node &candidate) {
				return canonicalNode(candidate).isEqual(canonical);
			});
			if (existing == mergedNodes.end())
				mergedNodes.push_back(node);
			else if (node.isEqual(connectedNode))
				*existing = node; // Keep the address that actually connected, even if its alias came first.
		}
		for (const auto &clusterNode : clusterNodes) {
			auto existing = std::find_if(mergedNodes.begin(), mergedNodes.end(), [&](const Node &node) {
				return canonicalNode(node).isEqual(clusterNode);
			});
			if (existing != mergedNodes.end()) {
				existing->load = clusterNode.load;
				// Discovery updates load without replacing an existing connection address.
			} else if (highAvailabilitySites.empty()) {
				// Explicit sites restrict failover; discovery expands only an automatic group.
				mergedNodes.push_back(clusterNode);
			}
		}
		nodes_ = std::move(mergedNodes);
		Node *pMinNode=NULL;
		for (auto &one : nodes_) {
			if (pMinNode == NULL ||
				(one.load >= 0 && pMinNode->load > one.load)) {
				pMinNode = &one;
			}
		}

        if (!pMinNode->isEqual(connectedNode)) {
			closeCurrentConnection();
			switchDataNode(pMinNode->hostName, pMinNode->port);
			goto success;
		}
    } else {
		if (reconnect_) {
			nodes_.push_back(Node(hostName, port));
            try {
                switchDataNode(hostName, port);
            }
            catch (const AuthenticationException &) {
                throw;
            }
            catch (std::exception &e) {
                LOG_ERR(e.what());
                if (!closed_ && !hasCustomAuth && !conn_->isConnected()) {
                    failureGuard.preserveReconnectState = true;
                }
                return false;
            }
		}
		else {
			if (!connectNode(hostName, port))
				return false;
		}
    }
success:
    if (closed_ || !conn_->isConnected()) {
        return false;
    }
	if (!nodes_.empty()) {
		Guid uuid(true);
		conn_->setClientId(uuid.getString());
	}
	if (!initialScript_.empty()) {
		run(initialScript_);
	}
    failureGuard.succeeded = true;
	return true;
}

bool DBConnection::connected() {
    static std::vector<ConstantSP> ddbArgs = {};
    try {
        ConstantSP ret = conn_->run("version", ddbArgs);
        return !ret.isNull() && (!ret->isNull());
    } catch (exception&) {
        return false;
    }
}

bool DBConnection::connectNode(string hostName, int port) {
    LOG_DEBUG("Attempting to connect to", hostName, ":", port);
    struct ConnectingGuard {
        std::atomic<bool> &flag;
        explicit ConnectingGuard(std::atomic<bool> &f) : flag(f) {
            flag.store(true);
        }
        ~ConnectingGuard() {
            flag.store(false);
        }
    } connectingGuard(connectingInProgress_);
    // int attempt = 0;
    while (closed_ == false) {
        try {
            uint64_t connectGen = 0;
            if (!prepareConnectAttempt(connectGen)) {
                return false;
            }
            bool online =
                conn_->connect(hostName, port, uid_, pwd_, enableSSL_, asynTask_, compress_, parser_,
                               netTimeout_, timeout_, connectGen);
            if (!online) {
                LOG_ERR("Connect to", hostName, ":", port, "failed.");
                return false;
            }
            bool inited{false};
            try {
                std::vector<ConstantSP> args;
                inited = conn_->run("isNodeInitialized", args)->getBool();
                if (inited) {
                    LOG_INFO("Connect to", hostName, ":", port, "with session id:", conn_->getSessionId());
                }
            } catch (IOException &) {
                // A transport failure (timeout/disconnect) already closed the connection
                // inside run(); it is not the "old server" case. Fail the attempt so the
                // caller can fall back to another candidate.
                throw;
            } catch (std::exception &) {
                LOG_INFO("Initialization checks are available in the latest server version. You may upgrade to enable this feature.");
                inited = true;
            }
            if (!inited) {
                closeCurrentConnection();
                return false;
            }
            if (authState_ && authState_->mode != AuthMode::PASSWORD) {
                struct AuthenticatingGuard {
                    std::atomic<bool> &flag;
                    explicit AuthenticatingGuard(std::atomic<bool> &f) : flag(f) {
                        flag.store(true);
                    }
                    ~AuthenticatingGuard() {
                        flag.store(false);
                    }
                } authGuard(authenticating_);
                std::chrono::milliseconds waitTimeout(timeout_ > 0 ? timeout_ : netTimeout_);
                authenticateSession(*conn_, *authState_, waitTimeout);
            }
            if (closed_) {
                closeCurrentConnection();
                return false;
            }
            return true;
        }
        catch (TagResponse &e) {
            if (connected()) {
                ExceptionType type = parseException(e, hostName, port);
                if (type != ET_NEWLEADER) {
                    if (type == ET_IGNORE)
                        return true;
                    else if (type == ET_NODENOTAVAIL)
                        return false;
                    else { // UNKNOW
                        LOG_ERR("Connect to", hostName, ":", port, "failed, exception message:", e.what());
                        return false;
                        // throw;
                    }
                }
            } else {
                LOG_ERR(e.what());
                return false;
            }
            Util::sleep(100);
        } catch (IOException &e) {
            if (connected()) {
                LOG_ERR("Connect to", hostName, ":", port, "failed, exception message:", e.what());
                return false;
            } else {
                LOG_ERR(e.what());
                return false;
            }
        }
    }
    return false;
}

DBConnection::ExceptionType DBConnection::parseException(const TagResponse &e, std::string &host, int &port) {
    switch (e.getTagType()) {
        case TagType::TT_NotLeader: {
            const TagResponseNotLeader& nle = static_cast<const TagResponseNotLeader&>(e);
            host = nle.host();
            port = nle.port();
			Node node(host, port);
			auto it = nodeMap_.find(node);
			if (it != nodeMap_.end()) {
				host = it->second;
            }
            LOG_WARN("Got NotLeaderException, switch to leader node [", host, ":", port, "] to run script");
            return ET_NEWLEADER;
        }
        case TagType::TT_ChunkInTransaction: {
            Util::sleep(10000); // sleep for transaction timeout
            host.clear();
            return ET_NODENOTAVAIL;
        }
        case TagType::TT_UnknownLeader:
        case TagType::TT_DataNodeNotAvail:
        case TagType::TT_DataNodeNotReady:
        case TagType::TT_ControllerNotReady:
        case TagType::TT_ControllerNotAvail:
        case TagType::TT_DFSIsNotEnabled: {
            host.clear();
            return ET_NODENOTAVAIL;
        }
        default:
            return ET_UNKNOW;
    }
}

void DBConnection::switchDataNode(const string &host, int port, bool reconnect) {
    int attempt = 0;
    bool connected = false;
    while (closed_ == false && connected == false && (tryReconnectNums_ < 0 || attempt < tryReconnectNums_)){
        if (!host.empty()) {
            if (connectNode(host, port)) {
                connected = true;
                if (reconnect) LOG_WARN("Reconnect to", host, ":", port, "with session id:", conn_->getSessionId());
                break;
            }
        }
        if (nodes_.empty()) {
            throw RuntimeException("Failed to connect to " + host + ":" + std::to_string(port));
        }
        for (int i = static_cast<int>(nodes_.size() - 1); i >= 0; i--) {
            lastConnNodeIndex_ = (lastConnNodeIndex_ + 1) % nodes_.size();
            if (!host.empty() && nodes_[lastConnNodeIndex_].hostName == host && port == nodes_[lastConnNodeIndex_].port) continue;
            if (connectNode(nodes_[lastConnNodeIndex_].hostName, nodes_[lastConnNodeIndex_].port)) {
                connected = true;
                if (reconnect) LOG_WARN("Reconnect to", nodes_[lastConnNodeIndex_].hostName, ":", nodes_[lastConnNodeIndex_].port, "with session id:", conn_->getSessionId());
                break;
            }
        }
        if (connected) break;
        if (closed_) break;
        Thread::sleep(1000);
        ++attempt;
    }
    if (!closed_ && !connected) {
        if (host.empty()) {
            throw RuntimeException(std::string("Connect to nodes failed after ") + std::to_string(attempt) + " reconnect attempts.");
        }
        throw RuntimeException(std::string("Connect to ") + host + ":" + std::to_string(port) + " failed after " + std::to_string(attempt) + " reconnect attempts.");
    }
    if (connected && initialScript_.empty() == false)
        run(initialScript_);
}

void DBConnection::login(const string& userId, const string& password, bool enableEncryption) {
    if (authenticating_.load()) {
        throw AuthenticationException("Cannot invoke login() on the same connection while authentication is in progress.");
    }
    conn_->login(userId, password, enableEncryption);
    authState_.reset();
    uid_ = userId;
    pwd_ = password;
}

std::string extractRefId(const std::string& errorMsg) {
    std::regex refIdRegex(R"(RefId:\s*(\w+))");
    std::smatch match;
    if (std::regex_search(errorMsg, match, refIdRegex)) {
        return match[1];
    }
    return "";
}

namespace {
// This bounds resolution recovery, not an in-flight socket operation.
// The delay uses full jitter so that clients recovering from the same node
// restart do not retry the controller in lockstep.
class ChunkResolutionRetry {
public:
    bool wait(const std::atomic<bool>& closed) {
        using Clock = std::chrono::steady_clock;
        auto now = Clock::now();
        if (deadline_ == Clock::time_point{}) {
            start_ = now;
            deadline_ = now + std::chrono::seconds(40);
        }
        static thread_local std::mt19937 generator{std::random_device{}()};
        std::uniform_int_distribution<long long> distribution(0, delay_.count());
        auto until = std::min(now + std::chrono::milliseconds(distribution(generator)), deadline_);
        while (!closed && now < until) {
            auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(until - now);
            Util::sleep(static_cast<int>(std::max(1LL, std::min(50LL, static_cast<long long>(remaining.count())))));
            now = Clock::now();
        }
        delay_ = std::min(delay_ * 2, std::chrono::milliseconds(1000));
        return !closed && Clock::now() < deadline_;
    }

    int rounds() const { return rounds_; }
    void addRound() { ++rounds_; }

    long long elapsedMillis() const {
        if (start_ == std::chrono::steady_clock::time_point{})
            return 0;
        return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - start_).count();
    }

    void logStarted(DBConnectionImpl* conn, const std::string& err) const {
        LOG_WARN("Chunk resolution recovery started on " + address(conn) +
                 ", retrying on the original connection for up to 40s: " + err);
    }

    void logStopped(DBConnectionImpl* conn, const std::string& reason, const std::string& err) const {
        LOG_WARN("Chunk resolution recovery stopped on " + address(conn) +
                 " after " + std::to_string(rounds_) + " retry round(s) (elapsed=" +
                 std::to_string(elapsedMillis()) + "ms, reason=" + reason + "): " + err);
    }

    void logSucceeded(DBConnectionImpl* conn) const {
        LOG_INFO("Chunk resolution recovery succeeded on " + address(conn) +
                 " after " + std::to_string(rounds_) + " retry round(s) (elapsed=" +
                 std::to_string(elapsedMillis()) + "ms)");
    }

private:
    static std::string address(DBConnectionImpl* conn) {
        std::string host;
        int port = 0;
        conn->getHostPort(host, port);
        return host + ":" + std::to_string(port);
    }

    std::chrono::steady_clock::time_point deadline_{};
    std::chrono::steady_clock::time_point start_{};
    std::chrono::milliseconds delay_{100};
    int rounds_ = 0;
};
} // namespace

long DBConnection::nextSeqNo() {
    ++runSeqNo_;
    if (runSeqNo_ <= 0)
        runSeqNo_ = 1;
    return runSeqNo_;
}

ConstantSP DBConnection::run(const string& script, int priority, int parallelism, int fetchSize, bool clearMemory,
                             REQUEST_COMPRESSION compression) {
    if (authenticating_.load()) {
        throw AuthenticationException("Cannot invoke operations on the same connection while authentication is in progress.");
    }
    if (nodes_.empty()==false) {
		long seqNo = nextSeqNo();
        ChunkResolutionRetry resolutionRetry;
		while(closed_ == false){
			try {
				ConstantSP result = conn_->run(script, priority, parallelism, fetchSize, clearMemory, seqNo, compression);
                if (resolutionRetry.rounds() > 0)
                    resolutionRetry.logSucceeded(conn_.get());
                return result;
            } catch (TagResponse &e) {
                if (extractRefId(e.what()) == "S04009") {
                    throw;
                }
                if (e.getTagType() == TagType::TT_ChunkResolutionException) {
                    if (resolutionRetry.rounds() == 0)
                        resolutionRetry.logStarted(conn_.get(), e.rawMsg());
                    if (!resolutionRetry.wait(closed_)) {
                        resolutionRetry.logStopped(conn_.get(),
                                                   closed_ ? "connection closed" : "recovery window reached", e.rawMsg());
                        throw;
                    }
                    resolutionRetry.addRound();
                    if (seqNo > 0) seqNo = -seqNo;
                    continue;
                }
                std::string host;
                int port = 0;
                if (connected()) {
                    ExceptionType type = parseException(e, host, port);
                    if (type == ET_IGNORE)
                        return new Void();
                    else if (type == ET_UNKNOW)
                        throw;
                }
                else {
                    parseException(e, host, port);
                }
				if (seqNo > 0)
					seqNo = -seqNo;
                if (!ha_) {
                    switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                }
                else {
                    switchDataNode(host, port, true);
                }
            } catch (IOException &e) {
                if (connected()) throw;
				if (seqNo > 0)
					seqNo = -seqNo;
                if (!ha_) {
                    switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                }
                else {
                    switchDataNode("", 0, true);
                }
            }
		}
    } else {
        return conn_->run(script, priority, parallelism, fetchSize, clearMemory, 0, compression);
    }
    throw RuntimeException("Connection closed during request execution.");
}

py::object DBConnection::runPy(
    const string &script, int priority, int parallelism,
    int fetchSize, bool clearMemory, bool pickleTableToList, bool disableDecimal, bool withTableSchema,
    const converter::ArrayVectorToColumns &arrayVectorToColumns,
    REQUEST_COMPRESSION compression
) {
    if (authenticating_.load()) {
        throw AuthenticationException("Cannot invoke operations on the same connection while authentication is in progress.");
    }
    if (nodes_.empty() == false) {
		long seqNo = nextSeqNo();
        ChunkResolutionRetry resolutionRetry;
        while (closed_ == false) {
            try {
                py::object result = conn_->runPy(script, priority, parallelism, fetchSize, clearMemory, pickleTableToList, disableDecimal, withTableSchema, seqNo, arrayVectorToColumns, compression);
                if (resolutionRetry.rounds() > 0)
                    resolutionRetry.logSucceeded(conn_.get());
                return result;
            } catch (TagResponse &e) {
                bool ignore = false;
                bool chunkContinue = false;
                {
                    ConditionalGilRelease release;
                    if (extractRefId(e.what()) == "S04009") {
                        throw;
                    }
                    if (e.getTagType() == TagType::TT_ChunkResolutionException) {
                        if (resolutionRetry.rounds() == 0)
                            resolutionRetry.logStarted(conn_.get(), e.rawMsg());
                        if (!resolutionRetry.wait(closed_)) {
                            resolutionRetry.logStopped(conn_.get(),
                                                       closed_ ? "connection closed" : "recovery window reached", e.rawMsg());
                            throw;
                        }
                        resolutionRetry.addRound();
                        if (seqNo > 0) seqNo = -seqNo;
                        chunkContinue = true;
                    } else {
                        std::string host;
                        int port = 0;
                        if (connected()) {
                            ExceptionType type = parseException(e, host, port);
                            if (type == ET_IGNORE) {
                                ignore = true;
                            } else if (type == ET_UNKNOW) {
                                throw;
                            }
                        } else {
                            parseException(e, host, port);
                        }
                        if (!ignore) {
                            if (seqNo > 0)
                                seqNo = -seqNo;
                            if (!ha_) {
                                switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                            } else {
                                switchDataNode(host, port, true);
                            }
                        }
                    }
                }
                if (chunkContinue) {
                    continue;
                }
                if (ignore) {
                    if (!isPythonAlive()) return py::object();
                    py::gil_scoped_acquire pgil;
                    return py::none();
                }
            } catch (IOException &e) {
                ConditionalGilRelease release;
                if (connected()) throw;
				if (seqNo > 0)
					seqNo = -seqNo;
                if (!ha_) {
                    switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                }
                else {
                    switchDataNode("", 0, true);
                }
            }
        }
        throw RuntimeException("Connection closed during request execution.");
    } else {
        return conn_->runPy(script, priority, parallelism, fetchSize, clearMemory, pickleTableToList, disableDecimal, withTableSchema, 0, arrayVectorToColumns, compression);
    }
}

ConstantSP DBConnection::run(const string& funcName, vector<dolphindb::ConstantSP>& args, int priority, int parallelism, int fetchSize, bool clearMemory,
                             REQUEST_COMPRESSION compression) {
    if (authenticating_.load()) {
        throw AuthenticationException("Cannot invoke operations on the same connection while authentication is in progress.");
    }
    if (nodes_.empty() == false) {
		long seqNo = nextSeqNo();
        ChunkResolutionRetry resolutionRetry;
        while (closed_ == false) {
			try {
				ConstantSP result = conn_->run(funcName, args, priority, parallelism, fetchSize, clearMemory, seqNo, compression);
                if (resolutionRetry.rounds() > 0)
                    resolutionRetry.logSucceeded(conn_.get());
                return result;
			}
			catch (TagResponse& e) {
                if (extractRefId(e.what()) == "S04009") {
                    throw;
                }
                if (e.getTagType() == TagType::TT_ChunkResolutionException) {
                    if (resolutionRetry.rounds() == 0)
                        resolutionRetry.logStarted(conn_.get(), e.rawMsg());
                    if (!resolutionRetry.wait(closed_)) {
                        resolutionRetry.logStopped(conn_.get(),
                                                   closed_ ? "connection closed" : "recovery window reached", e.rawMsg());
                        throw;
                    }
                    resolutionRetry.addRound();
                    if (seqNo > 0) seqNo = -seqNo;
                    continue;
                }
				string host;
				int port = 0;
				if (connected()) {
					ExceptionType type = parseException(e, host, port);
					if (type == ET_IGNORE)
						return new Void();
					else if (type == ET_UNKNOW)
						throw;
				}
				else {
					parseException(e, host, port);
				}
				if (seqNo > 0)
					seqNo = -seqNo;
                if (!ha_) {
                    switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                }
                else {
                    switchDataNode(host, port, true);
                }
            } catch (IOException &e) {
                if (connected()) throw;
				if (seqNo > 0)
					seqNo = -seqNo;
                if (!ha_) {
                    switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                }
                else {
                    switchDataNode("", 0, true);
                }
            }
		}
    } else {
        return conn_->run(funcName, args, priority, parallelism, fetchSize, clearMemory, 0, compression);
    }
    throw RuntimeException("Connection closed during request execution.");
}

py::object DBConnection::runPy(
    const string &funcName, vector<ConstantSP> &args, int priority, int parallelism,
    int fetchSize, bool clearMemory, bool pickleTableToList, bool disableDecimal, bool withTableSchema,
    const converter::ArrayVectorToColumns &arrayVectorToColumns,
    REQUEST_COMPRESSION compression
) {
    if (authenticating_.load()) {
        throw AuthenticationException("Cannot invoke operations on the same connection while authentication is in progress.");
    }
    if (nodes_.empty() == false) {
		long seqNo = nextSeqNo();
        ChunkResolutionRetry resolutionRetry;
        while (closed_ == false) {
            try {
                py::object result = conn_->runPy(funcName, args, priority, parallelism, fetchSize, clearMemory, pickleTableToList, disableDecimal, withTableSchema, seqNo, arrayVectorToColumns, compression);
                if (resolutionRetry.rounds() > 0)
                    resolutionRetry.logSucceeded(conn_.get());
                return result;
            } catch (TagResponse &e) {
                bool ignore = false;
                bool chunkContinue = false;
                {
                    ConditionalGilRelease release;
                    if (extractRefId(e.what()) == "S04009") {
                        throw;
                    }
                    if (e.getTagType() == TagType::TT_ChunkResolutionException) {
                        if (resolutionRetry.rounds() == 0)
                            resolutionRetry.logStarted(conn_.get(), e.rawMsg());
                        if (!resolutionRetry.wait(closed_)) {
                            resolutionRetry.logStopped(conn_.get(),
                                                       closed_ ? "connection closed" : "recovery window reached", e.rawMsg());
                            throw;
                        }
                        resolutionRetry.addRound();
                        if (seqNo > 0) seqNo = -seqNo;
                        chunkContinue = true;
                    } else {
                        std::string host;
                        int port = 0;
                        if (connected()) {
                            ExceptionType type = parseException(e, host, port);
                            if (type == ET_IGNORE) {
                                ignore = true;
                            } else if (type == ET_UNKNOW) {
                                throw;
                            }
                        } else {
                            parseException(e, host, port);
                        }
                        if (!ignore) {
                            if (seqNo > 0)
                                seqNo = -seqNo;
                            if (!ha_) {
                                switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                            } else {
                                switchDataNode(host, port, true);
                            }
                        }
                    }
                }
                if (chunkContinue) {
                    continue;
                }
                if (ignore) {
                    if (!isPythonAlive()) return py::object();
                    py::gil_scoped_acquire pgil;
                    return py::none();
                }
            } catch (IOException &e) {
                ConditionalGilRelease release;
                if (connected()) throw;
				if (seqNo > 0)
					seqNo = -seqNo;
                if (!ha_) {
                    switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                }
                else {
                    switchDataNode("", 0, true);
                }
            }
        }
        throw RuntimeException("Connection closed during request execution.");
    } else {
        return conn_->runPy(funcName, args, priority, parallelism, fetchSize, clearMemory, pickleTableToList, disableDecimal, withTableSchema, 0, arrayVectorToColumns, compression);
    }
}

py::object DBConnection::runPy(
    const string &funcName, vector<RequestArgument> &args, int priority, int parallelism,
    int fetchSize, bool clearMemory, REQUEST_FORMAT requestFormat,
    bool pickleTableToList, bool disableDecimal, bool withTableSchema,
    const converter::ArrayVectorToColumns &arrayVectorToColumns,
    REQUEST_COMPRESSION compression
) {
    if (authenticating_.load()) {
        throw AuthenticationException("Cannot invoke operations on the same connection while authentication is in progress.");
    }
    if (nodes_.empty() == false) {
		long seqNo = nextSeqNo();
        ChunkResolutionRetry resolutionRetry;
        while (closed_ == false) {
            try {
                py::object result = conn_->runPy(funcName, args, priority, parallelism, fetchSize, clearMemory,
                                    requestFormat, pickleTableToList, disableDecimal, withTableSchema, seqNo, arrayVectorToColumns, compression);
                if (resolutionRetry.rounds() > 0)
                    resolutionRetry.logSucceeded(conn_.get());
                return result;
            } catch (TagResponse &e) {
                bool ignore = false;
                bool chunkContinue = false;
                {
                    ConditionalGilRelease release;
                    if (extractRefId(e.what()) == "S04009") {
                        throw;
                    }
                    if (e.getTagType() == TagType::TT_ChunkResolutionException) {
                        if (resolutionRetry.rounds() == 0)
                            resolutionRetry.logStarted(conn_.get(), e.rawMsg());
                        if (!resolutionRetry.wait(closed_)) {
                            resolutionRetry.logStopped(conn_.get(),
                                                       closed_ ? "connection closed" : "recovery window reached", e.rawMsg());
                            throw;
                        }
                        resolutionRetry.addRound();
                        if (seqNo > 0) seqNo = -seqNo;
                        chunkContinue = true;
                    } else {
                        string host;
                        int port = 0;
                        if (connected()) {
                            ExceptionType type = parseException(e, host, port);
                            if (type == ET_IGNORE) {
                                ignore = true;
                            } else if (type == ET_UNKNOW) {
                                throw;
                            }
                        } else {
                            parseException(e, host, port);
                        }
                        if (!ignore) {
                            if (seqNo > 0)
                                seqNo = -seqNo;
                            switchDataNode(host, port);
                        }
                    }
                }
                if (chunkContinue) {
                    continue;
                }
                if (ignore) {
                    if (!isPythonAlive()) return py::object();
                    py::gil_scoped_acquire pgil;
                    return py::none();
                }
            } catch (IOException &e) {
                ConditionalGilRelease release;
                if (connected()) {
                    throw;
                }
				if (seqNo > 0)
					seqNo = -seqNo;
                switchDataNode("", 0);
            }
        }
        throw RuntimeException("Connection closed during request execution.");
    } else {
        return conn_->runPy(funcName, args, priority, parallelism, fetchSize, clearMemory,
                            requestFormat, pickleTableToList, disableDecimal, withTableSchema, 0, arrayVectorToColumns, compression);
    }
}

py::object DBConnection::uploadPy(vector<string>& names, vector<RequestArgument>& objs, REQUEST_FORMAT requestFormat) {
    if (authenticating_.load()) {
        throw AuthenticationException("Cannot invoke operations on the same connection while authentication is in progress.");
    }
    if (nodes_.empty() == false) {
        while (closed_ == false) {
            try {
                return conn_->uploadPy(names, objs, requestFormat);
            }
            catch (TagResponse& e) {
                string host;
                int port = 0;
                bool ignore = false;
                {
                    ConditionalGilRelease release;
                    if (connected()) {
                        ExceptionType type = parseException(e, host, port);
                        if (type == ET_IGNORE)
                            ignore = true;
                        else if (type == ET_UNKNOW)
                            throw;
                    }
                    else {
                        parseException(e, host, port);
                    }
                    if (!ignore) {
                        switchDataNode(host, port);
                    }
                }
                if (ignore) {
                    if (!isPythonAlive()) return py::object();
                    py::gil_scoped_acquire pgil;
                    return py::none();
                }
            } catch (IOException &e) {
                ConditionalGilRelease release;
                if (connected()) {
                    throw;
                }
                switchDataNode("", 0);
            }
        }
    } else {
        return conn_->uploadPy(names, objs, requestFormat);
    }
    if (!isPythonAlive()) return py::object();
    py::gil_scoped_acquire pgil;
    return py::none();
}

ConstantSP DBConnection::upload(const string& name, const ConstantSP& obj) {
    if (authenticating_.load()) {
        throw AuthenticationException("Cannot invoke operations on the same connection while authentication is in progress.");
    }
    if (nodes_.empty() == false) {
		while (closed_ == false) {
			try {
				return conn_->upload(name, obj);
			}
			catch (TagResponse& e) {
				string host;
				int port = 0;
				if (connected()) {
					ExceptionType type = parseException(e, host, port);
					if (type == ET_IGNORE)
						return Constant::void_;
					else if (type == ET_UNKNOW)
						throw;
				}
				else {
					parseException(e, host, port);
				}
                if (!ha_) {
                    switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                }
                else {
				    switchDataNode(host, port, true);
                }
            } catch (IOException &e) {
                if (connected()) throw;
                if (!ha_) {
                    switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                }
                else {
                    switchDataNode("", 0, true);
                }
            }
		}
    } else {
        return conn_->upload(name, obj);
    }
	return Constant::void_;
}

ConstantSP DBConnection::upload(vector<string>& names, vector<ConstantSP>& objs) {
    if (authenticating_.load()) {
        throw AuthenticationException("Cannot invoke operations on the same connection while authentication is in progress.");
    }
    if (nodes_.empty() == false) {
		while(closed_ == false){
			try {
				return conn_->upload(names, objs);
			}
			catch (TagResponse& e) {
				string host;
				int port = 0;
				if (connected()) {
					ExceptionType type = parseException(e, host, port);
					if (type == ET_IGNORE)
						return Constant::void_;
					else if (type == ET_UNKNOW)
						throw;
				}
				else {
					parseException(e, host, port);
				}
                if (!ha_) {
                    switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                }
                else {
				    switchDataNode(host, port, true);
                }
            } catch (IOException &e) {
                if (connected()) throw;
                if (!ha_) {
                    switchDataNode(nodes_.back().hostName, nodes_.back().port, true);
                }
                else {
                    switchDataNode("", 0, true);
                }
            }
		}
    } else {
        return conn_->upload(names, objs);
    }
	return Constant::void_;
}

void DBConnection::parseIpPort(const string &ipport, string &ip, int &port) {
	auto v = Util::split(ipport, ':');
	if (v.size() < 2) {
		throw RuntimeException("The format of highAvailabilitySite " + ipport +
			" is incorrect, should be host:port, e.g. 192.168.1.1:8848");
	}
	ip = v[0];
	port = std::stoi(v[1]);
	if (port <= 0 || port > 65535) {
		throw RuntimeException("The format of highAvailabilitySite " + ipport +
			" is incorrect, port should be a positive integer less or equal to 65535");
	}
}

DBConnection::Node::Node(const string &ipport, double loadValue) {
	DBConnection::parseIpPort(ipport, hostName, port);
	load = loadValue;
}

void DBConnection::close() {
    std::lock_guard<std::mutex> lock(connectMutex_);
	closed_ = true;
    if (conn_) conn_->close();
}

void DBConnection::closeCurrentConnection() {
    std::lock_guard<std::mutex> lock(connectMutex_);
    if (conn_) conn_->close();
}

bool DBConnection::prepareConnectAttempt(uint64_t &gen) {
    std::lock_guard<std::mutex> lock(connectMutex_);
    if (closed_.load())
        return false;
    gen = conn_ ? conn_->closeGeneration() : 0;
    return true;
}

void DBConnection::cancelReconnect() {
    std::lock_guard<std::mutex> lock(connectMutex_);
    closed_.store(true);
    if (conn_) {
        if (connectingInProgress_.load()) {
            conn_->cancelInFlight();
        } else {
            conn_->cancelConnecting();
        }
    }
}

void DBConnection::cancelInFlight() {
    std::lock_guard<std::mutex> lock(connectMutex_);
    closed_.store(true);
    if (conn_) conn_->cancelInFlight();
}

uint64_t DBConnection::captureConnectGeneration() const {
    return conn_ ? conn_->closeGeneration() : 0;
}

const std::string& DBConnection::getInitScript() const {
    return initialScript_;
}

DataInputStreamSP DBConnection::getDataInputStream()
{
    return conn_->getDataInputStream();
}

void DBConnection::setInitScript(const std::string & script) {
    initialScript_ = script;
}

void DBConnection::setTimeout(int netTimeout, int timeout) {
    netTimeout_ = netTimeout;
    timeout_ = timeout;
    conn_->setTimeout(netTimeout, timeout);
}

void DBConnection::setProtocol(PROTOCOL protocol) {
    protocol_ = protocol;
    conn_->setProtocol(protocol);
}

void DBConnection::setShowOutput(bool flag) {
    msg_ = flag;
    conn_->setShowOutput(flag);
}

const string DBConnection::getSessionId() const { return conn_->getSessionId(); }

const string DBConnection::getHostName() const {
    std::string host;
    int port;
    conn_->getHostPort(host, port);
    return host;
}

int DBConnection::getPort() const {
    std::string host;
    int port;
    conn_->getHostPort(host, port);
    return port;
}

const string DBConnection::getUserId() const {
    std::string uid, pwd;
    conn_->getUserPwd(uid, pwd);
    return uid;
}

const string DBConnection::getPassword() const {
    std::string uid, pwd;
    conn_->getUserPwd(uid, pwd);
    return pwd;
}

bool DBConnection::isClosed() const {
    return closed_;
}

std::shared_ptr<Logger> DBConnection::getMsgLogger() {
    return conn_->getMsgLogger();
}


BlockReader::BlockReader(const DataInputStreamSP& in ) : in_(in), total_(0), currentIndex_(0){
    int rows, cols;
    if(in->readInt(rows) != OK)
        throw IOException("Failed to read rows for data block.");
    if(in->readInt(cols) != OK)
        throw IOException("Faield to read col for data block.");
    total_ = (long long)rows * (long long)cols;
}

BlockReader::~BlockReader(){
}

ConstantSP BlockReader::read(){
    if(currentIndex_>=total_)
        return NULL;
    IO_ERR ret;
    short flag;
    if ((ret = in_->readShort(flag)) != OK)
        throw IOException("Failed to read object flag from the socket with IO error type " + std::to_string(ret), ret);

    DATA_FORM form = static_cast<DATA_FORM>(flag >> 8);
    ConstantUnmarshallFactory factory(in_);
    ConstantUnmarshall* unmarshall = factory.getConstantUnmarshall(form);
    if(unmarshall==NULL)
        throw IOException("Failed to parse the incoming object" + std::to_string(form));
    if (!unmarshall->start(flag, true, ret)) {
        unmarshall->reset();
        throw IOException("Failed to parse the incoming object with IO error type " + std::to_string(ret), ret);
    }
    ConstantSP result = unmarshall->getConstant();
    unmarshall->reset();
    currentIndex_ ++;
    return result;
}

void BlockReader::skipAll(){
    while(read().isNull()==false);
}






DBConnectionPool::DBConnectionPool(const string &hostName, int port, int threadNum, const string &userId,
                                   const string &password, bool loadBalance, bool highAvailability, bool compress,
                                   bool reConnect, PARSER_TYPE parser, PROTOCOL protocol, bool showOutput, int sqlStd,
                                   int tryReconnectNums, bool usePublicName,
                                   std::chrono::milliseconds netTimeout,
                                   std::shared_ptr<AuthState> authState,
                                   bool enableSSL)
    : pool_(new DBConnectionPoolImpl(hostName, port, threadNum, userId, password, loadBalance, highAvailability,
                                     compress, reConnect, parser, protocol, showOutput, sqlStd, tryReconnectNums,
                                     usePublicName, netTimeout, std::move(authState), enableSSL)) {}

DBConnectionPool::~DBConnectionPool(){}

void DBConnectionPool::run(const string& script, int identity, int priority, int parallelism, int fetchSize, bool clearMemory){
    if(identity < 0)
        throw RuntimeException("Invalid identity: " + std::to_string(identity) + ". Identity must be a non-negative integer.");
    pool_->run(script, identity, priority, parallelism, fetchSize, clearMemory);
}

void DBConnectionPool::run(const string& functionName, const vector<ConstantSP>& args, int identity, int priority, int parallelism, int fetchSize, bool clearMemory){
    if(identity < 0)
        throw RuntimeException("Invalid identity: " + std::to_string(identity) + ". Identity must be a non-negative integer.");
    pool_->run(functionName, args, identity, priority, parallelism, fetchSize, clearMemory);
}

void DBConnectionPool::runPy(const string& script, int identity, int priority, int parallelism, int fetchSize, bool clearMemory, bool pickleTableToList, bool disableDecimal,
                             REQUEST_COMPRESSION compression){
    if(identity < 0)
        throw RuntimeException("Invalid identity: " + std::to_string(identity) + ". Identity must be a non-negative integer.");
    pool_->runPy(script, identity, priority, parallelism, fetchSize, clearMemory, pickleTableToList, disableDecimal, compression);
}

void DBConnectionPool::runPy(const string& functionName, const vector<ConstantSP>& args, int identity, int priority, int parallelism, int fetchSize, bool clearMemory, bool pickleTableToList, bool disableDecimal,
                             REQUEST_COMPRESSION compression){
    if(identity < 0)
        throw RuntimeException("Invalid identity: " + std::to_string(identity) + ". Identity must be a non-negative integer.");
    pool_->runPy(functionName, args, identity, priority, parallelism, fetchSize, clearMemory, pickleTableToList, disableDecimal, compression);
}

void DBConnectionPool::runPy(const string& functionName, const vector<RequestArgument>& args, int identity, int priority,
                             int parallelism, int fetchSize, bool clearMemory, REQUEST_FORMAT requestFormat,
                             bool pickleTableToList, bool disableDecimal, REQUEST_COMPRESSION compression){
    if(identity < 0)
        throw RuntimeException("Invalid identity: " + std::to_string(identity) + ". Identity must be a non-negative integer.");
    pool_->runPy(functionName, args, identity, priority, parallelism, fetchSize, clearMemory, requestFormat, pickleTableToList, disableDecimal, compression);
}

bool DBConnectionPool::isFinished(int identity){
    return pool_->isFinished(identity);
}

ConstantSP DBConnectionPool::getData(int identity){
    return pool_->getData(identity);
}

py::object DBConnectionPool::getPyData(int identity){
    return pool_->getPyData(identity);
}

PROTOCOL DBConnectionPool::getProtocol() const {
    return pool_->getProtocol();
}

void DBConnectionPool::shutDown(bool abortInFlight){
    pool_->shutDown(abortInFlight);
}

bool DBConnectionPool::isShutDown(){
    return pool_->isShutDown();
}

bool DBConnection::hasCustomAuth() const {
    return authState_ && authState_->mode != AuthMode::PASSWORD;
}

bool DBConnectionPool::isCurrentWorkerThread() const {
    return pool_->isCurrentWorkerThread();
}

bool DBConnectionPool::isInMatchingAuthCallback() const {
    return pool_->isInMatchingAuthCallback();
}

int DBConnectionPool::getConnectionCount(){
    return pool_->getConnectionCount();
}

vector<string> DBConnectionPool::getSessionId(){
    return pool_->getSessionId();
}

PartitionedTableAppender::PartitionedTableAppender(string dbUrl, string tableName, string partitionColName, DBConnectionPool& pool) {
    pool_ = pool.pool_;
    init(dbUrl, tableName, partitionColName, "");
}

PartitionedTableAppender::PartitionedTableAppender(string dbUrl, string tableName, string partitionColName, string appendFunction, DBConnectionPool& pool) {
    pool_ = pool.pool_;
    init(dbUrl, tableName, partitionColName, appendFunction);
}
PartitionedTableAppender::~PartitionedTableAppender(){}
void PartitionedTableAppender::init(string dbUrl, string tableName, string partitionColName, string appendFunction){
    threadCount_ = pool_->getConnectionCount();
    chunkIndices_.resize(threadCount_);
    ConstantSP partitionSchema;
    TableSP colDefs;
    VectorSP colNames;
    VectorSP typeInts;
    VectorSP exparams;
    int partitionType;
    DATA_TYPE partitionColType;

    try {
        string task;
        if(dbUrl == ""){
            if (tableName.find(".orca_table.") != std::string::npos) {
                task = "useOrcaStreamTable(\"" + tableName + "\", schema)";
                appendScript_ = "tableInsert{loadOrcaStreamTable(\"" + tableName + "\")}";
            }
            else {
                task = "schema(" + tableName+ ")";
                appendScript_ = "tableInsert{" + tableName + "}";
            }
        }
        else{
            task = "schema(loadTable(\"" + dbUrl + "\", \"" + tableName + "\"))";
            appendScript_ = "tableInsert{loadTable('" + dbUrl + "', '" + tableName + "')}";
        }
        if(appendFunction != ""){
            appendScript_ = appendFunction;
        }

        int initTaskId = pool_->nextInternalTaskId();
        pool_->run(task, initTaskId);

        while(!pool_->isFinished(initTaskId)){
            Util::sleep(10);
        }

        tableInfo_ = pool_->getData(initTaskId);
        ConstantSP partColNames = tableInfo_->getMember("partitionColumnName");
        if(partColNames->isNull())
            throw RuntimeException("Can't find specified partition column name.");

        if(partColNames->isScalar()){
            if(partColNames->getString() != partitionColName)
                throw  RuntimeException("Can't find specified partition column name.");
            partitionColumnIdx_ = tableInfo_->getMember("partitionColumnIndex")->getInt();
            partitionSchema = tableInfo_->getMember("partitionSchema");
            partitionType =  tableInfo_->getMember("partitionType")->getInt();
            partitionColType = (DATA_TYPE)tableInfo_->getMember("partitionColumnType")->getInt();
        }
        else{
            int dims = partColNames->size();
            int index = -1;
            for(int i=0; i<dims; ++i){
                if(partColNames->getString(i) == partitionColName){
                    index = i;
                    break;
                }
            }
            if(index < 0)
                throw RuntimeException("Can't find specified partition column name.");
            partitionColumnIdx_ = tableInfo_->getMember("partitionColumnIndex")->getInt(index);
            partitionSchema = tableInfo_->getMember("partitionSchema")->get(index);
            partitionType =  tableInfo_->getMember("partitionType")->getInt(index);
			partitionColType = (DATA_TYPE)tableInfo_->getMember("partitionColumnType")->getInt(index);
        }

        colDefs = tableInfo_->getMember("colDefs");
        cols_ = colDefs->rows();
        typeInts = colDefs->getColumn("typeInt");
        colNames = colDefs->getColumn("name");
        bool hasExtra = false;
        for (int i = 0; i < colDefs->columns(); ++i) {
            if (colDefs->getColumnName(i) == "extra") {
                hasExtra = true;
                break;
            }
        }
        if (hasExtra)
            exparams = colDefs->getColumn("extra");
        columnCategories_.resize(cols_);
        columnTypes_.resize(cols_);
        columnNames_.resize(cols_);
        for (int i = 0; i < cols_; ++i) {
            DATA_TYPE type = (DATA_TYPE)typeInts->getInt(i);
            if (hasExtra)
                columnTypes_[i] = converter::createType(type, exparams->getInt(i));
            else
                columnTypes_[i] = converter::createType(type, 0);
            columnCategories_[i] = Util::getCategory(type);
            columnNames_[i] = colNames->getString(i);
        }

        domain_ = Util::createDomain((PARTITION_TYPE)partitionType, partitionColType, partitionSchema);
    } catch (exception&) {
        throw;
    }
}

int PartitionedTableAppender::append(TableSP table){
    vector<vector<int>> chunks = split(table);
    vector<int> tasks;
    for(int i=0; i<threadCount_; ++i){
        if(chunks[i].empty())
            continue;
        TableSP subTable = table->getSubTable(chunks[i]);
        int taskId = pool_->nextInternalTaskId();
        tasks.push_back(taskId);
        vector<ConstantSP> args = {subTable};
        pool_->run(appendScript_, args, taskId);
    }
    int affected = 0;
    for(auto& task : tasks){
        while(!pool_->isFinished(task)){
            Util::sleep(100);
        }
        ConstantSP res = pool_->getData(task);
        if(res->isNull()){
            affected = 0;
        }
        else{
            affected += res->getInt();
        }
    }
    return affected;
}

vector<vector<int>> PartitionedTableAppender::split(TableSP table){
    if(cols_ != table->columns())
        throw RuntimeException("The input table doesn't match the schema of the target table.");
    for(int i=0; i<cols_; ++i){
        VectorSP curCol = table->getColumn(i);
        checkColumnType(i, curCol->getCategory(), curCol->getType());
		// if (columnCategories_[i] == TEMPORAL && curCol->getType() != columnTypes_[i]) {
		// 	curCol = curCol->castTemporal(columnTypes_[i]);
		// 	table->setColumn(i, curCol);
		// }
    }

    for(int i=0; i<threadCount_; ++i)
        chunkIndices_[i].clear();
    vector<int> keys = domain_->getPartitionKeys(table->getColumn(partitionColumnIdx_));
    int rows = static_cast<int>(keys.size());
    for(int i=0; i<rows; ++i){
        int key = keys[i];
        if(key >= 0)
            chunkIndices_[key % threadCount_].emplace_back(i);
		else {
			throw RuntimeException("A value-partition column contain null value at row " + std::to_string(i) + ".");
		}
    }
    return chunkIndices_;
}

vector<Type> PartitionedTableAppender::getColTypes() {
    return columnTypes_;
}

vector<string> PartitionedTableAppender::getColNames() {
    return columnNames_;
}

void PartitionedTableAppender::checkColumnType(int col, DATA_CATEGORY category, DATA_TYPE type) {
    if((DATA_TYPE)columnTypes_[col].first != type){
        DATA_CATEGORY expectCategory = columnCategories_[col];
        if (category != expectCategory) {
            throw RuntimeException("column [" + columnNames_[col] + "], expect type " + converter::getDataTypeString(columnTypes_[col]) + ", got type " + Util::getDataTypeString(type));
        }
    }
}

AutoFitTableAppender::AutoFitTableAppender(string dbUrl, string tableName, DBConnection& conn) : conn_(conn){
    ConstantSP schema;
    TableSP colDefs;
    VectorSP typeInts;
    VectorSP exparams;
    DictionarySP tableInfo;
    VectorSP colNames;
    try {
        string task;
        if(dbUrl == ""){
            if (tableName.find(".orca_table.") != std::string::npos) {
                task = "useOrcaStreamTable(\"" + tableName + "\", schema)";
                appendScript_ = "tableInsert{loadOrcaStreamTable(\"" + tableName + "\")}";
            }
            else {
                task = "schema(" + tableName+ ")";
                appendScript_ = "tableInsert{" + tableName + "}";
            }
        }
        else{
            task = "schema(loadTable(\"" + dbUrl + "\", \"" + tableName + "\"))";
            appendScript_ = "tableInsert{loadTable('" + dbUrl + "', '" + tableName + "')}";
        }

        tableInfo =  conn_.run(task);
        colDefs = tableInfo->getMember("colDefs");
        cols_ = colDefs->rows();
        typeInts = colDefs->getColumn("typeInt");
        colNames = colDefs->getColumn("name");
        bool hasExtra = false;
        for (int i = 0; i < colDefs->columns(); ++i) {
            if (colDefs->getColumnName(i) == "extra") {
                hasExtra = true;
                break;
            }
        }
        if (hasExtra)
            exparams = colDefs->getColumn("extra");
        columnCategories_.resize(cols_);
        columnTypes_.resize(cols_);
        columnNames_.resize(cols_);
        for (int i = 0; i < cols_; ++i) {
            DATA_TYPE type = (DATA_TYPE)typeInts->getInt(i);
            if (hasExtra)
                columnTypes_[i] = converter::createType(type, exparams->getInt(i));
            else
                columnTypes_[i] = converter::createType(type, 0);
            columnCategories_[i] = Util::getCategory(type);
            columnNames_[i] = colNames->getString(i);
        }

    } catch (exception&) {
        throw;
    }
}

int AutoFitTableAppender::append(TableSP table){
    if(cols_ != table->columns())
        throw RuntimeException("The input table columns doesn't match the columns of the target table.");

    vector<ConstantSP> columns;
    for(int i = 0; i < cols_; i++){
        VectorSP curCol = table->getColumn(i);
        checkColumnType(i, curCol->getCategory(), curCol->getType());
        if(columnCategories_[i] == TEMPORAL && curCol->getType() != (DATA_TYPE)columnTypes_[i].first){
            columns.push_back(curCol->castTemporal((DATA_TYPE)columnTypes_[i].first));
        }else{
            columns.push_back(curCol);
        }
    }
    TableSP tableInput = Util::createTable(columnNames_, columns);
    vector<ConstantSP> arg = {tableInput};
    ConstantSP res =  conn_.run(appendScript_, arg);
    if(res->isNull())
        return 0;
    else
        return res->getInt();
}

vector<Type> AutoFitTableAppender::getColTypes() {
    return columnTypes_;
}

vector<string> AutoFitTableAppender::getColNames() {
    return columnNames_;
}

void AutoFitTableAppender::checkColumnType(int col, DATA_CATEGORY category, DATA_TYPE type) {
    if((DATA_TYPE)columnTypes_[col].first != type){
        DATA_CATEGORY expectCategory = columnCategories_[col];
        if (category != expectCategory) {
            throw  RuntimeException("column [" + columnNames_[col] + "], expect type " + converter::getDataTypeString(columnTypes_[col]) + ", got type " + Util::getDataTypeString(type));
        }
    }
}


std::string defineInsertScript(
    DBConnection & /*conn*/,
    const std::string &dbUrl,
    const std::string &tableName,
    bool ignoreNull=false,
    std::vector<std::string> *pkeyColNames=nullptr,
    std::vector<std::string> *psortColumns=nullptr
) {
    /**
     * (def(mutable tb, data){upsert!(tb, data);return 0;}){tableName}
     * (def(mutable tb, data){upsert!(tb, data);return 0;}){loadTable(dbUrl, tableName)}
    */
    std::string script = "(def(mutable tb, data){upsert!(tb, data";
    if (!ignoreNull) script += ",ignoreNull=false";
    else script += ",ignoreNull=true";

    if (pkeyColNames != nullptr && pkeyColNames->empty() == false) {
        script += ",keyColNames=";
        for (const auto &one : *pkeyColNames) {
            script += "`" + one;
        }
    }
    if (psortColumns != nullptr && psortColumns->empty() == false) {
        script += ",sortColumns=";
        for (const auto &one : *psortColumns) {
            script += "`" + one;
        }
    }
    script += ");return 0;}){";

    if (dbUrl == "") script += tableName + "}";
    else script += "loadTable('" + dbUrl + "', '" + tableName + "')}";

    return script;
}


AutoFitTableUpsert::AutoFitTableUpsert(string dbUrl, string tableName, DBConnection& conn,bool ignoreNull,
                                        vector<string> *pkeyColNames,vector<string> *psortColumns)
                        : conn_(conn){
    ConstantSP schema;
    TableSP colDefs;
    VectorSP typeInts;
    VectorSP exparams;
    DictionarySP tableInfo;
    VectorSP colNames;
    string functionDef;
    try {
        std::string task;
        if (dbUrl == "") task = "schema(" + tableName + ")";
        else task = "schema(loadTable(\"" + dbUrl + "\", \"" + tableName + "\"))";
        tableInfo = conn_.run(task);
        colDefs = tableInfo->getMember("colDefs");
        cols_ = colDefs->rows();
        typeInts = colDefs->getColumn("typeInt");
        colNames = colDefs->getColumn("name");

        bool hasExtra = false;
        for (int i = 0; i < colDefs->columns(); ++i) {
            if (colDefs->getColumnName(i) == "extra") {
                hasExtra = true;
                break;
            }
        }
        if (hasExtra)
            exparams = colDefs->getColumn("extra");
        columnCategories_.resize(cols_);
        columnTypes_.resize(cols_);
        columnNames_.resize(cols_);
        for (int i = 0; i < cols_; ++i) {
            DATA_TYPE type = (DATA_TYPE)typeInts->getInt(i);
            if (hasExtra)
                columnTypes_[i] = converter::createType(type, exparams->getInt(i));
            else
                columnTypes_[i] = converter::createType(type, 0);
            columnCategories_[i] = Util::getCategory(type);
            columnNames_[i] = colNames->getString(i);
        }

        upsertScript_ = defineInsertScript(conn_, dbUrl, tableName, ignoreNull, pkeyColNames, psortColumns);
    } catch (exception&) {
        throw;
    }
}

int AutoFitTableUpsert::upsert(TableSP table){
    if(cols_ != table->columns())
        throw RuntimeException("The input table columns doesn't match the columns of the target table.");

    vector<ConstantSP> columns;
    for(int i = 0; i < cols_; i++){
        VectorSP curCol = table->getColumn(i);
        checkColumnType(i, curCol->getCategory(), curCol->getType());
        if(columnCategories_[i] == TEMPORAL && curCol->getType() != (DATA_TYPE)columnTypes_[i].first){
            columns.push_back(curCol->castTemporal((DATA_TYPE)columnTypes_[i].first));
        }else{
            columns.push_back(curCol);
        }
    }
    TableSP tableInput = Util::createTable(columnNames_, columns);
    vector<ConstantSP> arg = {tableInput};
    ConstantSP res =  conn_.run(upsertScript_, arg);
    if(res->getType() == DT_INT && res->getForm() == DF_SCALAR)
        return res->getInt();
    else
        return 0;
}

vector<Type> AutoFitTableUpsert::getColTypes() {
    return columnTypes_;
}

vector<string> AutoFitTableUpsert::getColNames() {
    return columnNames_;
}

void AutoFitTableUpsert::checkColumnType(int col, DATA_CATEGORY category, DATA_TYPE type) {
    if((DATA_TYPE)columnTypes_[col].first != type){
        DATA_CATEGORY expectCategory = columnCategories_[col];
        if (category != expectCategory) {
            throw  RuntimeException("column [" + columnNames_[col] + "], expect type " + converter::getDataTypeString(columnTypes_[col]) + ", got type " + Util::getDataTypeString(type));
        }
    }
}


std::unordered_map<std::string, RecordTime::Node*> RecordTime::codeMap_;
Mutex RecordTime::mapMutex_;
long RecordTime::lastRecordOrder_ = 0;
RecordTime::RecordTime(const string &name) :
	name_(name) {
	startTime_ = Util::getNanoEpochTime();
	LockGuard<Mutex> LockGuard(&mapMutex_);
	lastRecordOrder_++;
	recordOrder_ = lastRecordOrder_;
}
RecordTime::~RecordTime() {
	long long diff = Util::getNanoEpochTime() - startTime_;
	LockGuard<Mutex> LockGuard(&mapMutex_);
	std::unordered_map<std::string, RecordTime::Node*>::iterator iter = codeMap_.find(name_);
	RecordTime::Node *pnode;
	if (iter != codeMap_.end()) {
		pnode = iter->second;
	}
	else {
		pnode = new Node();
		pnode->minOrder = recordOrder_;
		pnode->name = name_;
		codeMap_[name_] = pnode;
	}
	if (pnode->minOrder > recordOrder_) {
		pnode->minOrder = recordOrder_;
	}
	pnode->costTime.push_back(diff);
}
std::string RecordTime::printAllTime() {
	std::string output;
	LockGuard<Mutex> LockGuard(&mapMutex_);
	std::vector<RecordTime::Node*> nodes;
	nodes.reserve(codeMap_.size());
	for (std::unordered_map<std::string, RecordTime::Node*>::iterator iter = codeMap_.begin(); iter != codeMap_.end(); iter++) {
		nodes.push_back(iter->second);
	}
	std::sort(nodes.begin(), nodes.end(), [](RecordTime::Node *a, RecordTime::Node *b) {
		return a->minOrder < b->minOrder;
	});
	static double ns2s = 1000000.0;
	for (RecordTime::Node *node : nodes) {
		long sumNsOverflow = 0;
		long long sumNs = 0;//ns
		double maxNs = 0, minNs = 0;
		for (long long one : node->costTime) {
			sumNs += one;
			if (sumNs < 0) {
				sumNsOverflow++;
				sumNs = -(sumNs + LLONG_MAX);
			}
			if (maxNs < one) {
				maxNs = static_cast<double>(one);
			}
			if (minNs == 0 || minNs > one) {
				minNs = static_cast<double>(one);
			}
		}
        size_t timeCount = node->costTime.size();
		double sum = sumNsOverflow * (LLONG_MAX / ns2s) + sumNs / ns2s;
        double avg = sum / timeCount;
		double min = minNs / ns2s;
		double max = maxNs / ns2s;
        double stdDev = 0.0;
        if(timeCount>1){
            double diff;
            for (long long one : node->costTime) {
                diff = one/ ns2s - avg;
                stdDev += (diff * diff) / timeCount;
            }
            stdDev = sqrt(stdDev);
        }
		output = output + node->name + ": sum = " + std::to_string(sum) + " count = " + std::to_string(node->costTime.size()) +
			" avg = " + std::to_string(avg) + " stdDev = " + std::to_string(stdDev) +
			" min = " + std::to_string(min) + " max = " + std::to_string(max) + "\n";
		delete node;
	}
	codeMap_.clear();
	return output;
}

void ErrorCodeInfo::set(int apiCode, const string &info){
    set(formatApiCode(apiCode), info);
}

void ErrorCodeInfo::set(const string &code, const string &info) {
	errorCode = code;
	errorInfo = info;
}

void ErrorCodeInfo::set(const ErrorCodeInfo &src) {
	set(src.errorCode, src.errorInfo);
}

} // namespace dolphindb

