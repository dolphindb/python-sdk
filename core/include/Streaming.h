#ifndef _STREAMING_H_
#define _STREAMING_H_
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include "Exports.h"
#include "Concurrent.h"
#include "Util.h"
#include "Dictionary.h"
#include "EventHandler.h"

using std::pair;
using std::set;
using std::unordered_map;

namespace dolphindb {
class DBConnection;
class EXPORT_DECL Message : public ConstantSP {
public:
	Message() {
	}
	Message(const ConstantSP &sp) : ConstantSP(sp) {
	}
	Message(const ConstantSP &sp, const string &symbol) : ConstantSP(sp), symbol_(symbol) {
	}
	Message(const Message &msg) : ConstantSP(msg), symbol_(msg.symbol_) {
	}
	~Message() {
		clear();
	}
	Message& operator =(const Message& msg) {
		ConstantSP::operator=(msg);
		symbol_ = msg.symbol_;
		return *this;
	}
	const string& getSymbol() const { return symbol_; }
private:
	string symbol_;
};


class EXPORT_DECL MessageTableQueue {
public:
    MessageTableQueue(size_t maxItems, size_t batchSize_)
        : exitflag_(false), capacity_(maxItems), batchSize_(batchSize_), size_(0) {}
    ~MessageTableQueue(){}
	int size();
	void setExitFlag();
	bool getExitFlag();
	void push(const std::vector<string>& colLabels, const ConstantSP &colItems);
	bool pop(ConstantSP &item, int milliSeconds);
private:
	bool exitflag_;
	size_t capacity_;
	size_t batchSize_;
	size_t size_;
	size_t colSize_;
	TableSP messageTable_;
	Mutex lock_;
	ConditionalVariable full_;
    ConditionalVariable batch_;
};



bool EXPORT_DECL mergeTable(const Message &dest, const vector<Message> &src);

//using Message = ConstantSP;
using MessageQueue = BlockingQueue<Message>;
using MessageQueueSP = SmartPointer<MessageQueue>;
using MessageTableQueueSP = SmartPointer<MessageTableQueue>;
using MessageHandler = std::function<void(Message)>;
using MessageBatchHandler = std::function<void(vector<Message>)>;
using EventMessageHandler = std::function<void(const std::string&, std::vector<ConstantSP>&)>;

#define DEFAULT_ACTION_NAME "cppStreamingAPI"
constexpr int DEFAULT_QUEUE_CAPACITY = 65536;

// Subscription lifecycle states reported to the user-registered state callback
// and exposed through the local subscription status query. The semantics mirror
// the C++ API AC-516 callback with an added ResubscribeFailed state carrying
// the failure reason of a resubscription attempt.
enum class SubscribeState {
    Connected = 0,
    Disconnected = 1,
    Resubscribing = 2,
    ResubscribeFailed = 3,
};

// Plain identity of one subscription as originally passed by the user. The
// host/port are never rewritten by HA failover or backup-site switching, so the
// key stays stable across reconnects.
struct EXPORT_DECL SubscribeStateInfo {
    string host;
    int port = -1;
    string tableName;
    string actionName;
};

struct EXPORT_DECL SubscribeStatusRecord {
    SubscribeStateInfo info;
    SubscribeState state = SubscribeState::Disconnected;
    string lastError;
    int64_t reconnectAttempts = 0;
};

// Return false to abort further resubscription of the reported subscription;
// true (or any exception, which is logged and swallowed) keeps the default
// retry behavior. Invoked without any internal lock held.
using SubscribeStateCallback = std::function<bool(
    SubscribeState, const SubscribeStateInfo &, const std::string &)>;

class StreamingClientImpl;
class EXPORT_DECL StreamDeserializer {
public:
	//symbol->[dbPath,tableName], dbPath can be empty for table in memory.
	StreamDeserializer(const std::unordered_map<string, std::pair<string, string>> &sym2tableName, DBConnection *pconn = nullptr);
	StreamDeserializer(const std::unordered_map<string, DictionarySP> &sym2schema);
    // do not use this constructor if there are decimal or decimal-array columns (need schema to get decimal scale)
	StreamDeserializer(const std::unordered_map<string, vector<DATA_TYPE>> &symbol2col);
	virtual ~StreamDeserializer() = default;
	bool parseBlob(const ConstantSP &src, vector<VectorSP> &rows, vector<string> &symbols, ErrorCodeInfo &errorInfo);
private:
	void create(DBConnection &conn);
	void parseSchema(const std::unordered_map<string, DictionarySP> &sym2schema);
	std::unordered_map<string, std::pair<string, string>> sym2tableName_;
	std::unordered_map<string, vector<DATA_TYPE>> symbol2col_;
    std::unordered_map<string, vector<int>> symbol2scale_;
	Mutex mutex_;
	friend class StreamingClientImpl;
};
typedef SmartPointer<StreamDeserializer> StreamDeserializerSP;

struct EXPORT_DECL SubscribeInfo {
	SubscribeInfo()
		: 	ID("INVALID"),
			host("INVAILD"),
			port(-1),
			tableName("INVALID"),
			actionName("INVALID"),
			offset(-1),
			resub(false),
			filter(nullptr),
			msgAsTable(false),
			allowExists(false),
			haSites(0),
			queue(nullptr),
			tqueue(nullptr),
			userName(""),
			password(""),
			streamDeserializer(nullptr),
			currentSiteIndex(-1),
			isEvent_(false),
			resubTimeout(100),
			subOnce(false),
			lastSiteIndex(-1) {}
    explicit SubscribeInfo(const string &id, const string &host, int port, const string &tableName,
                           const string &actionName, long long offset, bool resub, const VectorSP &filter,
                           bool msgAsTable, bool allowExists, int batchSize, const string &userName,
                           const string &password, const StreamDeserializerSP &blobDeserializer, const bool istqueue,
                           bool isEvent, int resubTimeout, bool subOnce)
        : ID(std::move(id)), host(std::move(host)), port(port), tableName(std::move(tableName)),
          actionName(std::move(actionName)), offset(offset), resub(resub), filter(filter), msgAsTable(msgAsTable),
          allowExists(allowExists), attributes(), haSites(0),
          queue(istqueue ? nullptr : new MessageQueue(std::max(DEFAULT_QUEUE_CAPACITY, batchSize), batchSize)),
          tqueue(istqueue ? new MessageTableQueue(std::max(DEFAULT_QUEUE_CAPACITY, batchSize), batchSize) : nullptr),
          istqueue(istqueue), userName(std::move(userName)), password(std::move(password)),
          streamDeserializer(blobDeserializer), currentSiteIndex(-1), isEvent_(isEvent), resubTimeout(resubTimeout),
          subOnce(subOnce), lastSiteIndex(-1) {}

    string ID;
	string host;
	int port;
	string tableName;
	string actionName;
	// Original user-supplied endpoint identity, kept immutable across HA leader
	// switches and backup-site failover.
	SubscribeStateInfo origInfo;
	// Canonical identity "host/port/tableName/actionName" built from origInfo.
	string subKey;
	// Monotonic generation assigned on every explicit subscribe() call so an
	// old unsubscribe/reconnect can never cancel or revive a newer subscription
	// with the same key.
	uint64_t subGen = 0;
	// Connection generation, assigned on every successful (re)connection. The
	// ActivePublisher snapshots it so a late EOF from a superseded connection
	// can be told apart from the current one.
	uint64_t connGen = 0;
	long long offset;
	bool resub;
	VectorSP filter;
	bool msgAsTable;
	bool allowExists;
	vector<string> attributes;
	vector<pair<string, int>> haSites;
	MessageQueueSP queue;
	MessageTableQueueSP tqueue;
	bool istqueue;
	string userName, password;
	StreamDeserializerSP streamDeserializer;
	SocketSP socket;

	vector<ThreadSP> handleThread;
	vector<pair<string, int>> availableSites;
	int currentSiteIndex;
	bool isEvent_;
	int resubTimeout;
	bool subOnce;
	int lastSiteIndex;
	void setExitFlag() {
		if (istqueue) {
			tqueue->setExitFlag();
		} else {
			queue->push(Message());
		}
	}
	void exit() {
		if (!socket.isNull()) {
			socket->close();
		}
		if(queue.isNull() && tqueue.isNull())
			return;
		if(istqueue) {
			tqueue->setExitFlag();
		}else{
			queue->push(Message());
		}
		for (auto &one : handleThread) {
			one->join();
		}
		handleThread.clear();
	}

	void updateByReconnect(int currentReconnSiteIndex, const std::string & /*topic*/) {
		auto thisTopicLastSuccessfulNode = this->lastSiteIndex;
		if (this->subOnce && thisTopicLastSuccessfulNode != currentReconnSiteIndex) {
			// update currentSiteIndex
			if (thisTopicLastSuccessfulNode < currentReconnSiteIndex) {
				currentReconnSiteIndex--;
			}
			// update info
			this->availableSites.erase(this->availableSites.begin() + thisTopicLastSuccessfulNode);
			this->currentSiteIndex = currentReconnSiteIndex;

			// update lastSuccessfulNode
			this->lastSiteIndex = currentReconnSiteIndex;
		}
	}
};


class EXPORT_DECL StreamingClient {
public:
	//listeningPort > 0 : listen mode, wait for server connection
	//listeningPort = 0 : active mode, connect server by DBConnection socket
	explicit StreamingClient(int listeningPort);
    virtual ~StreamingClient();
	bool isExit();
	void exit();

	// Registers the client-level subscription state callback. Must be called
	// before any subscribe; passing an empty callback disables notifications.
	void setStateCallback(SubscribeStateCallback callback);
	// When enabled (used by Python bindings), initial subscribe registers
	// metadata and defers Connected callback + publisher push until the binding
	// finishes recording topicThread_, so Connected callbacks see the topic.
	void setDeferInitialConnect(bool defer);
	void completeInitialConnect(const string &subKey);
	// Local (zero-RPC) subscription status queries. getSubscriptionStatus throws
	// if the subscription is unknown or already unsubscribed.
	SubscribeStatusRecord getSubscriptionStatus(const string &subKey);
	std::vector<SubscribeStatusRecord> getSubscriptionStatuses();

protected:
    SubscribeInfo subscribeInternal(string host, int port, string tableName, string actionName = DEFAULT_ACTION_NAME,
                                     int64_t offset = -1, bool resubscribe = true, const VectorSP &filter = nullptr,
                                     bool msgAsTable = false, bool allowExists = false, int batchSize  = 1,
									 string userName="", string password="",
									 const StreamDeserializerSP &blobDeserializer = nullptr, bool istqueue = false,
									 const std::vector<std::string> &backupSites = std::vector<std::string>(), bool isEvent = false,
									 int resubTimeout = 100, bool subOnce = false);
    void unsubscribeInternal(string host, int port, string tableName, string actionName = DEFAULT_ACTION_NAME);

protected:
    SmartPointer<StreamingClientImpl> impl_;
};

class EXPORT_DECL EventClient : public StreamingClient{
public:
    EventClient(const std::vector<EventSchema>& eventSchema, const std::vector<std::string>& eventTimeFields, const std::vector<std::string>& commonFields);
    ThreadSP subscribe(const string& host, int port, const EventMessageHandler &handler, const string& tableName, const string& actionName = DEFAULT_ACTION_NAME, int64_t offset = -1,
        bool resub = true, const string& userName="", const string& password="");
    void unsubscribe(const string& host, int port, const string& tableName, const string& actionName = DEFAULT_ACTION_NAME);

private:
    EventHandler      eventHandler_;
};

class EXPORT_DECL ThreadedClient : public StreamingClient {
public:
	//listeningPort > 0 : listen mode, wait for server connection
	//listeningPort = 0 : active mode, connect server by DBConnection socket
    explicit ThreadedClient(int listeningPort);
    ~ThreadedClient() override = default;
    ThreadSP subscribe(string host, int port, const MessageHandler &handler, string tableName,
                       string actionName = DEFAULT_ACTION_NAME, int64_t offset = -1, bool resub = true,
                       const VectorSP &filter = nullptr, bool msgAsTable = false, bool allowExists = false,
						string userName="", string password="",
					   const StreamDeserializerSP &blobDeserializer = nullptr,
					   const std::vector<std::string> &backupSites = std::vector<std::string>(),
					   int resubTimeout = 100, bool subOnce = false);
    ThreadSP subscribe(string host, int port, const MessageBatchHandler &handler, string tableName,
                       string actionName = DEFAULT_ACTION_NAME, int64_t offset = -1, bool resub = true,
                       const VectorSP &filter = nullptr, bool allowExists = false, int batchSize = 1,
						double throttle = 1,bool msgAsTable = false,
						string userName = "", string password = "",
						const StreamDeserializerSP &blobDeserializer = nullptr,
						const std::vector<std::string> &backupSites = std::vector<std::string>(),
						int resubTimeout = 100, bool subOnce = false);
	size_t getQueueDepth(const ThreadSP &thread);
    void unsubscribe(string host, int port, string tableName, string actionName = DEFAULT_ACTION_NAME);
};

class EXPORT_DECL ThreadPooledClient : public StreamingClient {
public:
	//listeningPort > 0 : listen mode, wait for server connection
	//listeningPort = 0 : active mode, connect server by DBConnection socket
    explicit ThreadPooledClient(int listeningPort, int threadCount);
    ~ThreadPooledClient() override = default;
    vector<ThreadSP> subscribe(string host, int port, const MessageHandler &handler, string tableName,
                               string actionName, int64_t offset = -1, bool resub = true,
                               const VectorSP &filter = nullptr, bool msgAsTable = false, bool allowExists = false,
								string userName = "", string password = "",
							   const StreamDeserializerSP &blobDeserializer = nullptr,
							   const std::vector<std::string> &backupSites = std::vector<std::string>(),
							   int resubTimeout = 100, bool subOnce = false);
    void unsubscribe(string host, int port, string tableName, string actionName = DEFAULT_ACTION_NAME);
	size_t getQueueDepth(const ThreadSP &thread);

private:
    int threadCount_;
};

class EXPORT_DECL PollingClient : public StreamingClient {
public:
	//listeningPort > 0 : listen mode, wait for server connection
	//listeningPort = 0 : active mode, connect server by DBConnection socket
    explicit PollingClient(int listeningPort);
    ~PollingClient() override = default;
    MessageQueueSP subscribe(string host, int port, string tableName, string actionName = DEFAULT_ACTION_NAME,
                             int64_t offset = -1, bool resub = true, const VectorSP &filter = nullptr,
                             bool msgAsTable = false, bool allowExists = false,
							string userName="", string password="",
							 const StreamDeserializerSP &blobDeserializer = nullptr,
							 const std::vector<std::string> &backupSites = std::vector<std::string>(),
							 int resubTimeout = 100, bool subOnce = false);
    void unsubscribe(string host, int port, string tableName, string actionName = DEFAULT_ACTION_NAME);
};

}  // namespace dolphindb
#endif  // _STREAMING_H_