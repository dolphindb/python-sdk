//
// Created by jccai on 3/28/19.
//

#include "Auth.h"
#include "PyGilGuard.h"
#include "Concurrent.h"
#include "Constant.h"
#include "DolphinDB.h"
#include "SmartPointer.h"
#include "Streaming.h"
#include "BatchTableWriter.h"
#include "MultithreadedTableWriter.h"
#include "ConstantImp.h"
#include "PytoDdbRowPool.h"
#include "Types.h"
#include "Util.h"
#include "Logger.h"
#include "Vector.h"
#include "Wrappers.h"
#include "EventHandler.h"

#include "TypeConverter.h"
#include "TypeHelper.h"
#include "IOBinding.h"

#include "pybind11/numpy.h"
#include "pybind11/pybind11.h"
#include "pybind11/eval.h"
#include "pybind11/stl.h"
#include <pybind11/cast.h>
#include <pybind11/detail/common.h>
#include <pybind11/gil.h>
#include <pybind11/pytypes.h>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>
#include <map>
#include <algorithm>

#ifndef MAC
    #include <signal.h>
#else
    #include <sys/signal.h>
#endif

#ifndef LINUX
	typedef void(*sighandler_t)(int);
#endif

namespace py = pybind11;
namespace ddb = dolphindb;

using converter::Converter;
using converter::createType;
using converter::PyObjs;
using converter::TableChecker;
using converter::Type;

#if defined(__GNUC__) && __GNUC__ >= 4
#define LIKELY(x) (__builtin_expect((x), 1))
#define UNLIKELY(x) (__builtin_expect((x), 0))
#else
#define LIKELY(x) (x)
#define UNLIKELY(x) (x)
#endif

#ifndef MAC
    #define TRY                     try {

    #define CATCH_EXCEPTION(text)   } catch (const ddb::AuthenticationException &) { \
                                        throw; \
                                    } catch (std::exception &ex) { \
                                        throw std::runtime_error(std::string(text) + ex.what()); \
                                    } catch (...) { \
                                        throw std::runtime_error(std::string(text) + " unknow exception."); \
                                    }
#else
    #define TRY
    #define CATCH_EXCEPTION(text)
#endif

#define DEFAULT_PRIORITY 4
#define DEFAULT_PARALLELISM 64

namespace {

void _split(const char* s, char delim, std::vector<std::string> &elems){
	const char* start=s;
	int length=0;
	while(*s!=0){
		if(*s==delim){
			elems.push_back(std::string(start,length));
			++s;
			start=s;
			length=0;
		}
		else{
			++s;
			++length;
		}
	}
    elems.push_back(std::string(start,length));
}

std::vector<std::string> _split(const std::string &s, char delim) {
    std::vector<std::string> elems;
    _split(s.c_str(), delim, elems);
    return elems;
}

bool isArrowProtocol(const ddb::DBConnection &conn) {
    return conn.getProtocol() == ddb::PROTOCOL_ARROW;
}

bool isPyArrowTable(const py::handle &obj) {
    return converter::PyObjs::cache_->has_arrow_ &&
           py::isinstance(obj, converter::PyObjs::cache_->pa_table_);
}

py::dict copyArrowMetadata(const py::object &metadataObj) {
    py::dict metadata;
    if (metadataObj.is_none()) {
        return metadata;
    }
    py::dict existing = py::reinterpret_borrow<py::dict>(metadataObj);
    for (const auto &item : existing) {
        metadata[item.first] = item.second;
    }
    return metadata;
}

void setArrowTypeMetadata(py::dict &metadata, const ddb::Type &type) {
    metadata[py::str("ddbType")] = py::str(std::to_string(static_cast<int>(type.first)));
    metadata[py::str("ddbExtra")] = py::str(std::to_string(EXPARM_VALUE(type.second)));
}

py::object buildArrowField(const std::string &name, const ddb::Type &type) {
    auto pa = converter::PyObjs::cache_->pyarrow_;
    int rawType = static_cast<int>(type.first);
    int extra = EXPARM_VALUE(type.second);
    py::object arrowType;
    switch (rawType) {
    case ddb::DT_BOOL:
        arrowType = pa.attr("bool_")();
        break;
    case ddb::DT_CHAR:
        arrowType = pa.attr("int8")();
        break;
    case ddb::DT_SHORT:
        arrowType = pa.attr("int16")();
        break;
    case ddb::DT_INT:
        arrowType = pa.attr("int32")();
        break;
    case ddb::DT_LONG:
        arrowType = pa.attr("int64")();
        break;
    case ddb::DT_MONTH:
    case ddb::DT_DATE:
        arrowType = pa.attr("date32")();
        break;
    case ddb::DT_TIME:
        arrowType = pa.attr("time32")("ms");
        break;
    case ddb::DT_SECOND:
    case ddb::DT_MINUTE:
        arrowType = pa.attr("time32")("s");
        break;
    case ddb::DT_DATETIME:
    case ddb::DT_DATEHOUR:
        arrowType = pa.attr("timestamp")("s");
        break;
    case ddb::DT_TIMESTAMP:
        arrowType = pa.attr("timestamp")("ms");
        break;
    case ddb::DT_NANOTIME:
        arrowType = pa.attr("time64")("ns");
        break;
    case ddb::DT_NANOTIMESTAMP:
        arrowType = pa.attr("timestamp")("ns");
        break;
    case ddb::DT_FLOAT:
        arrowType = pa.attr("float32")();
        break;
    case ddb::DT_DOUBLE:
        arrowType = pa.attr("float64")();
        break;
    case ddb::DT_SYMBOL:
        arrowType = pa.attr("dictionary")(pa.attr("int32")(), pa.attr("utf8")());
        break;
    case ddb::DT_IP:
    case ddb::DT_STRING:
        arrowType = pa.attr("utf8")();
        break;
    case ddb::DT_UUID:
    case ddb::DT_INT128:
        arrowType = pa.attr("binary")(16);
        break;
    case ddb::DT_BLOB:
        arrowType = pa.attr("large_binary")();
        break;
    case ddb::DT_DECIMAL32:
    case ddb::DT_DECIMAL64:
    case ddb::DT_DECIMAL128:
        arrowType = pa.attr("decimal128")(38, extra);
        break;
    default:
        if (rawType >= ddb::ARRAY_TYPE_BASE) {
            int valueType = rawType - ddb::ARRAY_TYPE_BASE;
            if (valueType == ddb::DT_SYMBOL || valueType == ddb::DT_STRING ||
                valueType == ddb::DT_BLOB || valueType == ddb::DT_DECIMAL32 ||
                valueType == ddb::DT_DECIMAL64 || valueType == ddb::DT_DECIMAL128) {
                throw std::runtime_error("This Arrow list type is not supported.");
            }
            arrowType = pa.attr("list_")(buildArrowField("", {static_cast<converter::HELPER_TYPE>(valueType), type.second}).attr("type"));
            break;
        }
        throw std::runtime_error("Unsupported Arrow upload type: " + std::to_string(rawType));
    }

    py::dict metadata;
    setArrowTypeMetadata(metadata, type);
    return pa.attr("field")(py::str(name), arrowType, py::bool_(true), metadata);
}

py::object buildArrowSchema(const std::vector<std::string> &colNames,
                            const std::vector<ddb::Type> &colTypes) {
    auto pa = converter::PyObjs::cache_->pyarrow_;
    py::list fields;
    for (size_t i = 0; i < colNames.size(); ++i) {
        fields.append(buildArrowField(colNames[i], colTypes[i]));
    }
    return pa.attr("schema")(fields);
}

void ensureArrowTableColumnsExist(const py::object &table,
                                  const std::vector<std::string> &colNames) {
    py::object schema = table.attr("schema");
    std::vector<std::string> missing;
    for (const auto &name : colNames) {
        int index = schema.attr("get_field_index")(py::str(name)).cast<int>();
        if (index < 0) {
            missing.push_back(name);
        }
    }
    if (missing.empty()) {
        return;
    }

    std::string message;
    if (missing.size() == 1) {
        message = "Column '" + missing[0] + "' does not exist in schema.";
    } else {
        message = "Columns ";
        for (size_t i = 0; i < missing.size(); ++i) {
            if (i > 0) {
                message += ", ";
            }
            message += "'" + missing[i] + "'";
        }
        message += " do not exist in schema.";
    }
    throw RuntimeException(message);
}

py::object selectArrowTableColumns(const py::object &table,
                                   const std::vector<std::string> &colNames) {
    ensureArrowTableColumnsExist(table, colNames);
    py::list cols;
    for (const auto &name : colNames) {
        cols.append(py::str(name));
    }
    return table.attr("select")(cols);
}

py::object buildArrowTableFromArrowTable(const py::object &table,
                                         const std::vector<std::string> &colNames,
                                         const std::vector<ddb::Type> &colTypes) {
    auto pa = converter::PyObjs::cache_->pyarrow_;
    py::object selected = selectArrowTableColumns(table, colNames);
    py::object schema = buildArrowSchema(colNames, colTypes);
    py::list arrays;
    for (size_t i = 0; i < colNames.size(); ++i) {
        py::object field = schema.attr("__getitem__")(py::int_(static_cast<py::ssize_t>(i)));
        py::object column = selected.attr("column")(py::int_(static_cast<py::ssize_t>(i)));
        arrays.append(column.attr("cast")(field.attr("type")));
    }
    return pa.attr("table")(arrays, py::arg("schema") = schema);
}

py::object buildArrowTableForAppender(const py::object &table,
                                      const std::vector<std::string> &colNames,
                                      const std::vector<ddb::Type> &colTypes) {
    if (!isPyArrowTable(table)) {
        throw std::runtime_error("table must be a pyarrow.Table!");
    }
    return buildArrowTableFromArrowTable(table, colNames, colTypes);
}

py::object convertAppenderInputToDataFrame(const py::object &table,
                                           const std::vector<std::string> &colNames) {
    if (CHECK_INS(table, pd_dataframe_)) {
        return table;
    }
    if (isPyArrowTable(table)) {
        return selectArrowTableColumns(table, colNames).attr("to_pandas")();
    }
    throw std::runtime_error("table must be a DataFrame or pyarrow.Table!");
}

py::object applyArrowUploadTypeHints(const py::object &table, const py::dict &typeHints) {
    if (!isPyArrowTable(table)) {
        throw std::runtime_error("table must be a pyarrow.Table!");
    }
    ddb::TableChecker checker(typeHints);
    if (checker.empty()) {
        return table;
    }

    auto pa = converter::PyObjs::cache_->pyarrow_;
    py::object schema = table.attr("schema");
    py::list fields;
    bool changed = false;
    size_t numColumns = py::cast<size_t>(table.attr("num_columns"));
    for (size_t i = 0; i < numColumns; ++i) {
        py::object field = schema.attr("__getitem__")(py::int_(static_cast<py::ssize_t>(i)));
        std::string name = py::cast<std::string>(field.attr("name"));
        auto it = checker.find(name);
        if (it != checker.end()) {
            py::dict metadata = copyArrowMetadata(field.attr("metadata"));
            setArrowTypeMetadata(metadata, it->second);
            field = field.attr("with_metadata")(metadata);
            changed = true;
        }
        fields.append(field);
    }
    if (!changed) {
        return table;
    }

    py::object schemaMetadata = schema.attr("metadata");
    py::object newSchema;
    if (schemaMetadata.is_none()) {
        newSchema = pa.attr("schema")(fields);
    } else {
        newSchema = pa.attr("schema")(fields, py::arg("metadata") = schemaMetadata);
    }

    py::list arrays;
    for (size_t i = 0; i < numColumns; ++i) {
        arrays.append(table.attr("column")(py::int_(static_cast<py::ssize_t>(i))));
    }
    return pa.attr("Table").attr("from_arrays")(arrays, py::arg("schema") = newSchema);
}

ddb::RequestArgument makeRequestArgument(const py::handle &obj, bool allowArrow) {
    py::object pyobj = py::reinterpret_borrow<py::object>(obj);
    if (isPyArrowTable(pyobj)) {
        if (!allowArrow) {
            throw std::runtime_error("pyarrow.Table upload requires protocol='arrow'.");
        }
        return ddb::RequestArgument::fromArrowTable(ddb::PythonObjectHolder(pyobj));
    }
    return ddb::RequestArgument(Converter::toDolphinDB(pyobj));
}

std::vector<ddb::RequestArgument> makeRequestArguments(const py::args &args, bool allowArrow) {
    std::vector<ddb::RequestArgument> requestArgs;
    requestArgs.reserve(args.size());
    for (const auto &one : args) {
        requestArgs.push_back(makeRequestArgument(one, allowArrow));
    }
    return requestArgs;
}

} // namespace


void ddbinit() {
    if (converter::PyObjs::cache_ == nullptr) {
        converter::PyObjs::Initialize();
        dolphindb::DLogger::init();
    }
}

class EXPORT_DECL Defer {
public:
    Defer(std::function<void()> code): code(code) {}
    ~Defer() { code(); }
private:
    std::function<void()> code;
};

converter::ArrayVectorToColumns parseArrayVectorToColumns(const py::handle &value) {
    converter::ArrayVectorToColumns result;
    if (PyBool_Check(value.ptr())) {
        result.all = value.cast<bool>();
        return result;
    }
    if (!py::isinstance<py::dict>(value)) {
        throw py::type_error("arrayVectorToColumns must be a bool or a dict of column names to positive integers.");
    }
    for (auto item : py::reinterpret_borrow<py::dict>(value)) {
        if (!py::isinstance<py::str>(item.first) || !PyLong_Check(item.second.ptr()) ||
            PyBool_Check(item.second.ptr())) {
            throw py::type_error("arrayVectorToColumns requires string column names and positive integer widths.");
        }
        auto width = item.second.cast<ddb::INDEX>();
        if (width <= 0) {
            throw py::value_error("arrayVectorToColumns widths must be positive integers.");
        }
        result.widths.emplace(item.first.cast<std::string>(), width);
    }
    return result;
}

ddb::REQUEST_COMPRESSION parseRequestCompression(const py::handle &compress, ddb::PROTOCOL protocol) {
    if (compress.is_none()) {
        return ddb::REQUEST_COMPRESSION_DEFAULT;
    }
    if (!PyBool_Check(compress.ptr())) {
        throw py::type_error("compress must be None, True or False.");
    }
    if (compress.cast<bool>()) {
        if (protocol == ddb::PROTOCOL_ARROW) {
            throw py::value_error("The Arrow protocol does not support compression.");
        }
        return ddb::REQUEST_COMPRESSION_ENABLED;
    }
    return ddb::REQUEST_COMPRESSION_DISABLED;
}

class PyDBConnection;
void signal_handler_fun(int signum);

class SafePyCallback {
public:
    SafePyCallback(py::object fn, std::string defaultTokenType, int defaultExpiresIn)
        : fn_(new py::object(std::move(fn)),
              [](py::object *p) {
                  if (!p) {
                      return;
                  }
                  if (!ddb::isPythonAlive()) {
                      p->release();
                      delete p;
                  } else {
                      py::gil_scoped_acquire gil;
                      delete p;
                  }
              }),
          defaultTokenType_(defaultTokenType.empty() ? "Bearer" : std::move(defaultTokenType)),
          defaultExpiresIn_(defaultExpiresIn > 0 ? defaultExpiresIn : 3600) {}
    SafePyCallback(const SafePyCallback &) = default;
    SafePyCallback(SafePyCallback &&) noexcept = default;
    SafePyCallback &operator=(const SafePyCallback &) = default;
    SafePyCallback &operator=(SafePyCallback &&) noexcept = default;
    ~SafePyCallback() = default;

    ddb::OAuthTokenInfo operator()() const {
        if (!ddb::isPythonAlive()) {
            throw ddb::AuthenticationException("Python interpreter is shutting down.");
        }
        py::gil_scoped_acquire gil;
        if (!ddb::isPythonAlive()) {
            throw ddb::AuthenticationException("Python interpreter is shutting down.");
        }
        try {
            py::object res = (*fn_)();
            ddb::OAuthTokenInfo info;
            info.tokenType = defaultTokenType_;
            info.expiresIn = defaultExpiresIn_;
            if (py::isinstance<py::dict>(res)) {
                py::dict d = res.cast<py::dict>();
                if (!d.contains("access_token") || d["access_token"].is_none()) {
                    throw ddb::AuthenticationException("token_provider dict must contain a non-empty access_token.");
                }
                info.accessToken = d["access_token"].cast<std::string>();
                if (d.contains("token_type") && !d["token_type"].is_none()) {
                    info.tokenType = d["token_type"].cast<std::string>();
                }
                if (d.contains("expires_in") && !d["expires_in"].is_none()) {
                    info.expiresIn = parseExpiresIn(d["expires_in"]);
                }
            } else {
                if (!py::hasattr(res, "access_token")) {
                    throw ddb::AuthenticationException("token_provider must return an OAuthToken or dict.");
                }
                py::object tokObj = res.attr("access_token");
                if (tokObj.is_none()) {
                    throw ddb::AuthenticationException("token_provider returned empty access_token.");
                }
                info.accessToken = tokObj.cast<std::string>();
                if (py::hasattr(res, "token_type")) {
                    py::object ttObj = res.attr("token_type");
                    if (!ttObj.is_none()) {
                        info.tokenType = ttObj.cast<std::string>();
                    }
                }
                if (py::hasattr(res, "expires_in")) {
                    py::object expObj = res.attr("expires_in");
                    if (!expObj.is_none()) {
                        info.expiresIn = parseExpiresIn(expObj);
                    }
                }
            }
            if (info.accessToken.empty()) {
                throw ddb::AuthenticationException("token_provider returned empty access_token.");
            }
            if (info.tokenType.empty()) {
                info.tokenType = defaultTokenType_;
            }
            if (info.expiresIn <= 0) {
                throw ddb::AuthenticationException("token_provider expires_in must be positive.");
            }
            return info;
        } catch (const ddb::AuthenticationException &) {
            throw;
        } catch (py::error_already_set &e) {
            std::string msg = e.what();
            throw ddb::AuthenticationException("token_provider failed: " + msg);
        } catch (const std::exception &e) {
            throw ddb::AuthenticationException(std::string("Invalid token_provider return value: ") + e.what());
        }
    }

private:
    static int parseExpiresIn(const py::handle &exp) {
        if (py::isinstance<py::bool_>(exp)) {
            throw ddb::AuthenticationException("token_provider expires_in must be an integer.");
        }
        if (py::isinstance<py::str>(exp)) {
            std::string s = exp.cast<std::string>();
            if (s.empty()) {
                throw ddb::AuthenticationException("token_provider expires_in must not be empty.");
            }
            std::size_t pos = 0;
            int val = std::stoi(s, &pos, 10);
            if (pos != s.size()) {
                throw ddb::AuthenticationException("token_provider expires_in string must be a valid integer.");
            }
            return val;
        }
        if (py::isinstance<py::int_>(exp)) {
            return exp.cast<int>();
        }
        throw ddb::AuthenticationException("token_provider expires_in must be an integer or numeric string.");
    }

    std::shared_ptr<py::object> fn_;
    std::string defaultTokenType_;
    int defaultExpiresIn_;
};

class EXPORT_DECL DBConnectionPoolImpl {
public:
    DBConnectionPoolImpl(const std::string &hostName, int port, int threadNum = 10, const std::string &userId = "",
                         const std::string &password = "", bool loadBalance = false, bool highAvailability = false,
                         bool compress = false, bool reConnect = false, int parser = ddb::PARSER_TYPE::PARSER_DOLPHINDB,
                         int protocol = ddb::PROTOCOL_PICKLE, bool show_output = true, int sqlStd = 0,
                         int tryReconnectNums = -1, bool usePublicName = false, int netTimeout = 3000,
                         std::shared_ptr<ddb::AuthState> auth = nullptr, bool enableSSL = false)
        : dbConnectionPool_(hostName, port, threadNum, userId, password, loadBalance, highAvailability, compress,
                            reConnect, (ddb::PARSER_TYPE)parser, ddb::PROTOCOL(protocol), show_output, sqlStd,
                            tryReconnectNums, usePublicName, std::chrono::milliseconds{netTimeout}, std::move(auth), enableSSL),
          host_(hostName), port_(port), threadNum_(threadNum), userId_(userId), password_(password) {}
    ~DBConnectionPoolImpl() {}
    py::object run(const std::string &script, int taskId, const py::args &args,
                   const py::handle &clearMemory = py::none(), const py::handle &pickleTableToList = py::none(),
                   const py::handle &priority = py::none(), const py::handle &parallelism = py::none(),
                   const py::handle &disableDecimal = py::none(), const py::handle &compress = py::none()) {
        auto compression = parseRequestCompression(compress, dbConnectionPool_.getProtocol());
        bool clearMemory_ = false;
        if (!clearMemory.is_none()) {
            clearMemory_ = clearMemory.cast<bool>();
        }

        bool pickleTableToList_ = false;
        if (!pickleTableToList.is_none()) {
            pickleTableToList_ = pickleTableToList.cast<bool>();
        }

        int priority_ = DEFAULT_PRIORITY;
        if (!priority.is_none()) {
            priority_ = priority.cast<int>();
        }

        int parallelism_ = DEFAULT_PARALLELISM;
        if (!parallelism.is_none()) {
            parallelism_ = parallelism.cast<int>();
        }

        bool disableDecimal_ = false;
        if (!disableDecimal.is_none()) {
            disableDecimal_ = disableDecimal.cast<bool>();
        }

        if (args.empty()) {
            // script mode
            TRY dbConnectionPool_.runPy(script, taskId, priority_, parallelism_, 0, clearMemory_, pickleTableToList_,
                                        disableDecimal_, compression);
            CATCH_EXCEPTION("<Exception> in run: ")
        } else {
            // function mode
            std::vector<ddb::RequestArgument> requestArgs =
                makeRequestArguments(args, dbConnectionPool_.getProtocol() == ddb::PROTOCOL_ARROW);
            TRY dbConnectionPool_.runPy(script, requestArgs, taskId, priority_, parallelism_, 0, clearMemory_,
                                        ddb::REQUEST_FORMAT_AUTO, pickleTableToList_, disableDecimal_, compression);
            CATCH_EXCEPTION("<Exception> in run: ")
        }
        return py::none();
    }
    bool isFinished(int taskId) {
        bool isFinished;
        TRY
            isFinished = dbConnectionPool_.isFinished(taskId);
        CATCH_EXCEPTION("<Exception> in isFinished: ")
        return isFinished;
    }
    py::object getData(int taskId) {
        py::object result;
        TRY
            result = dbConnectionPool_.getPyData(taskId);
        CATCH_EXCEPTION("<Exception> in getData: ")
        return result;
    }
    void shutDown(bool abortInFlight = false) {
        if (dbConnectionPool_.isCurrentWorkerThread()) {
            throw ddb::RuntimeException("Cannot call shutDown() from a DBConnectionPool worker thread.");
        }
        if (dbConnectionPool_.isInMatchingAuthCallback()) {
            throw ddb::RuntimeException("Cannot call shutDown() from within an authentication callback.");
        }
        host_ = "";
        port_ = 0;
        userId_ = "";
        password_ = "";
        dbConnectionPool_.shutDown(abortInFlight);
    }

    bool isWorkerThread() const {
        return dbConnectionPool_.isCurrentWorkerThread();
    }

    bool isInCallback() const {
        return dbConnectionPool_.isInMatchingAuthCallback();
    }

    py::object getSessionId() {
        vector<string> sessionId = dbConnectionPool_.getSessionId();
        py::list ret;
        for(auto &id: sessionId){
            ret.append(py::str(id));
        }
        return ret;
    }

    ddb::DBConnectionPool& getPool() {
        return dbConnectionPool_;
    }

    ddb::PROTOCOL getProtocol() const {
        return dbConnectionPool_.getProtocol();
    }

private:
    ddb::DBConnectionPool dbConnectionPool_;
    std::string host_;
    int port_;
    int threadNum_;
    std::string userId_;
    std::string password_;
};

class EXPORT_DECL BlockReader{
public:
    BlockReader(ddb::BlockReaderSP reader): reader_(reader){
    }
    ~BlockReader(){
    }
    void skipAll() {
        reader_->skipAll();
    }
    py::bool_ hasNext(){
        return py::bool_(reader_->hasNext());
    }
    py::object read(){
        py::object ret;
        TRY
            ret = Converter::toPython_Old(reader_->read());
        CATCH_EXCEPTION("<Exception> in read: ")
        return ret;
    }

private:
    ddb::BlockReaderSP reader_;
};

class EXPORT_DECL PartitionedTableAppender{
public:
    PartitionedTableAppender(string dbUrl, string tableName, string partitionColName, DBConnectionPoolImpl& pool)
    : partitionedTableAppender_(dbUrl,tableName,partitionColName,pool.getPool()){}
    int append(py::object table){
        if (!CHECK_INS(table, pd_dataframe_))
            throw std::runtime_error(std::string("table must be a DataFrame!"));
        int insertRows;
        vector<ddb::Type> colTypes = partitionedTableAppender_.getColTypes();
        vector<std::string> colNames = partitionedTableAppender_.getColNames();
        ddb::TableChecker checker;
        for(int i=0;i<colTypes.size();++i){
            checker[colNames[i]] = colTypes[i];
        }
        TRY
            auto data = Converter::toDolphinDB_Table_fromDataFrame(table, checker);
            py::gil_scoped_release gil_release;
            insertRows = partitionedTableAppender_.append(data);
        CATCH_EXCEPTION("<Exception> in append: ")
        return insertRows;
    }
private:
    ddb::PartitionedTableAppender partitionedTableAppender_;
};


class EXPORT_DECL PyDBConnection {

private:
    static bool isSigint_;
    static bool enableJobCancellation_;
    static sighandler_t sighandler_;
    static ddb::Mutex sigintMutex_;
    static ddb::Mutex mapMutex_;
    static std::map<PyDBConnection*, int> runningMap_;
    friend void signal_handler_fun(int signum);

private:
    ddb::DBConnection dbConnection_;

public:
    PyDBConnection(bool enableSSL, bool enableASYN, int keepAliveTime, bool compress = false,
                   int parser = ddb::PARSER_TYPE::PARSER_DOLPHINDB, int protocol = ddb::PROTOCOL_DDB,
                   bool show_output = true, int sqlStd = 0)
        : dbConnection_(enableSSL, enableASYN, keepAliveTime, compress, (ddb::PARSER_TYPE)parser, false, sqlStd) {
        dbConnection_.setProtocol(ddb::PROTOCOL(protocol));
        dbConnection_.setShowOutput(show_output);
    }

    void set_startup(std::string script) { dbConnection_.setInitScript(script); }

    std::string get_startup() { return dbConnection_.getInitScript(); }

    const std::string get_session_id() { return dbConnection_.getSessionId(); }

    const std::string get_host_name() { return dbConnection_.getHostName(); }

    int get_port() { return dbConnection_.getPort(); }

    const std::string get_user_id() { return dbConnection_.getUserId(); }

    const std::string get_password() { return dbConnection_.getPassword(); }

    bool is_alive() {
        py::gil_scoped_release release;
        std::vector<dolphindb::ConstantSP> args;
        try {
            ddb::ConstantSP ret = dbConnection_.run("version", args);
            return !ret.isNull() && (!ret->isNull());
        } catch (exception&) {
            return false;
        }
    }

    bool is_closed() const { return dbConnection_.isClosed(); }

    bool connect(py::dict config, std::shared_ptr<ddb::AuthState> auth = nullptr,
                 std::optional<uint64_t> connect_gen = std::nullopt) {
        const std::string &host = config["host"].cast<std::string>();
        const int &port = config["port"].cast<int>();
        const std::string &user_id = config["userid"].cast<std::string>();
        const std::string &password = config["password"].cast<std::string>();
        const std::string &startup = config["startup"].cast<std::string>();
        const bool &high_availabilty = config["enable_high_availability"].cast<bool>();
        const auto &high_availabilty_sites = config["high_availability_sites"].cast<std::vector<std::string>>();
        const int &keep_alive_time = config["keep_alive_time"].cast<int>();
        const bool &reconnect = config["reconnect"].cast<bool>();
        const int &try_reconnect_nums = config["try_reconnect_nums"].cast<int>();
        const auto net_timeout = std::chrono::milliseconds(config["net_timeout"].cast<int>());
        const auto timeout = std::chrono::milliseconds(config["timeout"].cast<int>());
        const bool &use_public_name = config["use_public_name"].cast<bool>();
        bool is_success = false;
        std::optional<uint64_t> connectGen = connect_gen ? connect_gen : dbConnection_.captureConnectGeneration();
        ddb::ConditionalGilRelease release;
        TRY is_success = dbConnection_.connect(host, port, user_id, password, startup, high_availabilty,
                                               high_availabilty_sites, keep_alive_time, reconnect, try_reconnect_nums,
                                               net_timeout, timeout, use_public_name, std::move(auth), connectGen);
        CATCH_EXCEPTION("<Exception> in connect: ")
        return is_success;
    }

    bool connect_internal(const std::string &hostName, int port, const std::string &userId = "", const std::string &password = "") {
        bool is_success = false;
        TRY is_success = dbConnection_.connect(hostName, port, userId, password);
        CATCH_EXCEPTION("<Exception> in connect: ")
        return is_success;
    }


    void login(const std::string &userId, const std::string &password, bool enableEncryption) {
        TRY dbConnection_.login(userId, password, enableEncryption);
        CATCH_EXCEPTION("<Exception> in login: ")
    }

    uint64_t capture_connect_generation() const {
        return dbConnection_.captureConnectGeneration();
    }

    void close() {
        ddb::ConditionalGilRelease release;
        dbConnection_.close();
    }

    py::object upload(const py::dict &namedObjects) {
        vector<std::string> names;
        vector<ddb::RequestArgument> objs;
        bool allowArrow = isArrowProtocol(dbConnection_);
        for (auto it = namedObjects.begin(); it != namedObjects.end(); ++it) {
            if (!CHECK_INS(it->first, py_str_) && !CHECK_INS(it->first, py_bytes_)) {
                throw std::runtime_error("non-string key in upload dictionary is not allowed");
            }
            names.push_back(it->first.cast<std::string>());
            if (it->second.is_none()) {
                // An omitted argument would leave the variable uninitialized.
                objs.emplace_back(ddb::Constant::null_);
            } else {
                objs.push_back(makeRequestArgument(it->second, allowArrow));
            }
        }

        TRY py::object addr;
        {
            addr = dbConnection_.uploadPy(names, objs, ddb::REQUEST_FORMAT_AUTO);
        }
        if (addr.is_none()) {
            return py::int_(-1);
        }
        return addr;
        CATCH_EXCEPTION("<Exception> in upload: ")
    }

    ddb::ConstantSP runcpp(const std::string &script) {
        ddb::ConstantSP result;
        TRY result = dbConnection_.run(script);
        CATCH_EXCEPTION("<Exception> in runcpp: ")
        return result;
    }

    ddb::ConstantSP runcpp(const string &funcName, vector<ddb::ConstantSP> &args) {
        ddb::ConstantSP result;
        TRY result = dbConnection_.run(funcName, args);
        CATCH_EXCEPTION("<Exception> in runcpp: ")
        return result;
    }

    py::object run(const std::string &script, const py::args &args, const py::handle &clearMemory = py::none(),
                   const py::handle &pickleTableToList = py::none(), const py::handle &priority = py::none(),
                   const py::handle &parallelism = py::none(), const py::handle &disableDecimal = py::none(), const py::handle &withTableSchema = py::none(),
                   const py::handle &arrayVectorToColumns = py::bool_(false), const py::handle &compress = py::none()) {
        auto arrayColumns = parseArrayVectorToColumns(arrayVectorToColumns);
        auto compression = parseRequestCompression(compress, dbConnection_.getProtocol());
        if (enableJobCancellation_) {
            ddb::LockGuard<ddb::Mutex> LockGuard(&PyDBConnection::mapMutex_);
            if (PyDBConnection::runningMap_.count(this) == 0) {
                PyDBConnection::runningMap_.insert(pair<PyDBConnection *, int>(this, 1));
            } else {
                PyDBConnection::runningMap_[this] += 1;
            }

            sighandler_t old_handler;

            old_handler = signal(SIGINT, signal_handler_fun);
            if ((long long)old_handler != (long long)signal_handler_fun) {
                sighandler_ = old_handler;
            }
        }
        Defer df([=]() {
            if (enableJobCancellation_) {
                ddb::LockGuard<ddb::Mutex> LockGuard(&PyDBConnection::mapMutex_);

                if (PyDBConnection::runningMap_.count(this) > 0) {
                    PyDBConnection::runningMap_[this] -= 1;
                    if (PyDBConnection::runningMap_[this] <= 0) {
                        PyDBConnection::runningMap_.erase(this);
                    }
                } else {
                    throw std::runtime_error("Session: " + get_session_id() + " is not exited.");
                }

                if (!PyDBConnection::isSigint_) {
                    if (PyDBConnection::runningMap_.size() == 0) {
                        signal(SIGINT, PyDBConnection::sighandler_);
                        PyDBConnection::sighandler_ = nullptr;
                    }

                } else {
                    if (PyDBConnection::runningMap_.size() == 0) {
                        signal(SIGINT, PyDBConnection::sighandler_);
                        PyDBConnection::sighandler_ = nullptr;
                        PyDBConnection::isSigint_ = false;
#ifndef MAC
                        raise(SIGINT);
#endif
                    }
                }
            }
        });

        bool clearMemory_ = false;
        if (!clearMemory.is_none()) {
            clearMemory_ = clearMemory.cast<bool>();
        }

        bool pickleTableToList_ = false;
        if (!pickleTableToList.is_none()) {
            pickleTableToList_ = pickleTableToList.cast<bool>();
        }

        int priority_ = DEFAULT_PRIORITY;
        if (!priority.is_none()) {
            priority_ = priority.cast<int>();
        }

        int parallelism_ = DEFAULT_PARALLELISM;
        if (!parallelism.is_none()) {
            parallelism_ = parallelism.cast<int>();
        }

        bool disableDecimal_ = false;
        if (!disableDecimal.is_none()) {
            disableDecimal_ = disableDecimal.cast<bool>();
        }

        bool withTableSchema_ = false;
        if (!withTableSchema.is_none()) {
            withTableSchema_ = withTableSchema.cast<bool>();
        }

        py::object result;
        if (args.empty()) {
            // script mode
            TRY result = dbConnection_.runPy(script, priority_, parallelism_, 0, clearMemory_, pickleTableToList_,
                                             disableDecimal_, withTableSchema_, arrayColumns, compression);
            CATCH_EXCEPTION("<Exception> in run: ")
        } else {
            // function mode
            TRY std::vector<ddb::RequestArgument> requestArgs =
                    makeRequestArguments(args, isArrowProtocol(dbConnection_));
            result = dbConnection_.runPy(script, requestArgs, priority_, parallelism_, 0, clearMemory_,
                                         ddb::REQUEST_FORMAT_AUTO, pickleTableToList_, disableDecimal_, withTableSchema_, arrayColumns, compression);
            CATCH_EXCEPTION("<Exception> in run: ")
        }
        return result;
    }

    py::object exec(const std::string &script, const py::handle &clearMemory = py::none(),
                   const py::handle &pickleTableToList = py::none(), const py::handle &priority = py::none(),
                   const py::handle &parallelism = py::none(), const py::handle &disableDecimal = py::none(), const py::handle &withTableSchema = py::none(),
                   const py::handle &arrayVectorToColumns = py::bool_(false), const py::handle &compress = py::none()) {
        auto arrayColumns = parseArrayVectorToColumns(arrayVectorToColumns);
        auto compression = parseRequestCompression(compress, dbConnection_.getProtocol());
        if (enableJobCancellation_) {
            ddb::LockGuard<ddb::Mutex> LockGuard(&PyDBConnection::mapMutex_);
            if (PyDBConnection::runningMap_.count(this) == 0) {
                PyDBConnection::runningMap_.insert(pair<PyDBConnection *, int>(this, 1));
            } else {
                PyDBConnection::runningMap_[this] += 1;
            }

            sighandler_t old_handler;

            old_handler = signal(SIGINT, signal_handler_fun);
            if ((long long)old_handler != (long long)signal_handler_fun) {
                sighandler_ = old_handler;
            }
        }
        Defer df([=]() {
            if (enableJobCancellation_) {
                ddb::LockGuard<ddb::Mutex> LockGuard(&PyDBConnection::mapMutex_);

                if (PyDBConnection::runningMap_.count(this) > 0) {
                    PyDBConnection::runningMap_[this] -= 1;
                    if (PyDBConnection::runningMap_[this] <= 0) {
                        PyDBConnection::runningMap_.erase(this);
                    }
                } else {
                    throw std::runtime_error("Session: " + get_session_id() + " is not exited.");
                }

                if (!PyDBConnection::isSigint_) {
                    if (PyDBConnection::runningMap_.size() == 0) {
                        signal(SIGINT, PyDBConnection::sighandler_);
                        PyDBConnection::sighandler_ = nullptr;
                    }

                } else {
                    if (PyDBConnection::runningMap_.size() == 0) {
                        signal(SIGINT, PyDBConnection::sighandler_);
                        PyDBConnection::sighandler_ = nullptr;
                        PyDBConnection::isSigint_ = false;
#ifndef MAC
                        raise(SIGINT);
#endif
                    }
                }
            }
        });

        bool clearMemory_ = false;
        if (!clearMemory.is_none()) {
            clearMemory_ = clearMemory.cast<bool>();
        }

        bool pickleTableToList_ = false;
        if (!pickleTableToList.is_none()) {
            pickleTableToList_ = pickleTableToList.cast<bool>();
        }

        int priority_ = DEFAULT_PRIORITY;
        if (!priority.is_none()) {
            priority_ = priority.cast<int>();
        }

        int parallelism_ = DEFAULT_PARALLELISM;
        if (!parallelism.is_none()) {
            parallelism_ = parallelism.cast<int>();
        }

        bool disableDecimal_ = false;
        if (!disableDecimal.is_none()) {
            disableDecimal_ = disableDecimal.cast<bool>();
        }

        bool withTableSchema_ = false;
        if (!withTableSchema.is_none()) {
            withTableSchema_ = withTableSchema.cast<bool>();
        }

        py::object result;
        // script mode
        TRY result = dbConnection_.runPy(script, priority_, parallelism_, 0, clearMemory_, pickleTableToList_,
                                            disableDecimal_, withTableSchema_, arrayColumns, compression);
        CATCH_EXCEPTION("<Exception> in exec: ")
        return result;
    }

    py::object call(const std::string &func, const py::args &args, const py::handle &clearMemory = py::none(),
                   const py::handle &pickleTableToList = py::none(), const py::handle &priority = py::none(),
                   const py::handle &parallelism = py::none(), const py::handle &disableDecimal = py::none(), const py::handle &withTableSchema = py::none(),
                   const py::handle &arrayVectorToColumns = py::bool_(false), const py::handle &compress = py::none()) {
        auto arrayColumns = parseArrayVectorToColumns(arrayVectorToColumns);
        auto compression = parseRequestCompression(compress, dbConnection_.getProtocol());
        if (enableJobCancellation_) {
            ddb::LockGuard<ddb::Mutex> LockGuard(&PyDBConnection::mapMutex_);
            if (PyDBConnection::runningMap_.count(this) == 0) {
                PyDBConnection::runningMap_.insert(pair<PyDBConnection *, int>(this, 1));
            } else {
                PyDBConnection::runningMap_[this] += 1;
            }

            sighandler_t old_handler;

            old_handler = signal(SIGINT, signal_handler_fun);
            if ((long long)old_handler != (long long)signal_handler_fun) {
                sighandler_ = old_handler;
            }
        }
        Defer df([=]() {
            if (enableJobCancellation_) {
                ddb::LockGuard<ddb::Mutex> LockGuard(&PyDBConnection::mapMutex_);

                if (PyDBConnection::runningMap_.count(this) > 0) {
                    PyDBConnection::runningMap_[this] -= 1;
                    if (PyDBConnection::runningMap_[this] <= 0) {
                        PyDBConnection::runningMap_.erase(this);
                    }
                } else {
                    throw std::runtime_error("Session: " + get_session_id() + " is not exited.");
                }

                if (!PyDBConnection::isSigint_) {
                    if (PyDBConnection::runningMap_.size() == 0) {
                        signal(SIGINT, PyDBConnection::sighandler_);
                        PyDBConnection::sighandler_ = nullptr;
                    }

                } else {
                    if (PyDBConnection::runningMap_.size() == 0) {
                        signal(SIGINT, PyDBConnection::sighandler_);
                        PyDBConnection::sighandler_ = nullptr;
                        PyDBConnection::isSigint_ = false;
#ifndef MAC
                        raise(SIGINT);
#endif
                    }
                }
            }
        });

        bool clearMemory_ = false;
        if (!clearMemory.is_none()) {
            clearMemory_ = clearMemory.cast<bool>();
        }

        bool pickleTableToList_ = false;
        if (!pickleTableToList.is_none()) {
            pickleTableToList_ = pickleTableToList.cast<bool>();
        }

        int priority_ = DEFAULT_PRIORITY;
        if (!priority.is_none()) {
            priority_ = priority.cast<int>();
        }

        int parallelism_ = DEFAULT_PARALLELISM;
        if (!parallelism.is_none()) {
            parallelism_ = parallelism.cast<int>();
        }

        bool disableDecimal_ = false;
        if (!disableDecimal.is_none()) {
            disableDecimal_ = disableDecimal.cast<bool>();
        }

        bool withTableSchema_ = false;
        if (!withTableSchema.is_none()) {
            withTableSchema_ = withTableSchema.cast<bool>();
        }

        py::object result;
        // function mode
        TRY std::vector<ddb::RequestArgument> requestArgs =
                makeRequestArguments(args, isArrowProtocol(dbConnection_));
        result = dbConnection_.runPy(func, requestArgs, priority_, parallelism_, 0, clearMemory_,
                                     ddb::REQUEST_FORMAT_AUTO, pickleTableToList_, disableDecimal_, withTableSchema_, arrayColumns, compression);
        CATCH_EXCEPTION("<Exception> in call: ")
        return result;
    }

    BlockReader runBlock(const string &script, const py::handle &clearMemory = py::none(),
                         const py::handle &fetchSize = py::none(), const py::handle &priority = py::none(),
                         const py::handle &parallelism = py::none(), const py::handle &compress = py::none()) {
        auto compression = parseRequestCompression(compress, dbConnection_.getProtocol());
        bool clearMemory_ = false;
        if (!clearMemory.is_none()) {
            clearMemory_ = clearMemory.cast<bool>();
        }

        int fetchSize_ = 0;
        if (!fetchSize.is_none()) {
            fetchSize_ = fetchSize.cast<int>();
        }

        int priority_ = DEFAULT_PRIORITY;
        if (!priority.is_none()) {
            priority_ = priority.cast<int>();
        }

        int parallelism_ = DEFAULT_PARALLELISM;
        if (!parallelism.is_none()) {
            parallelism_ = parallelism.cast<int>();
        }

        if (fetchSize_ < 8192) {
            throw std::runtime_error(std::string("<Exception> in runBlock: fetchSize must be greater than 8192"));
        }
        ddb::ConstantSP result;
        TRY
            py::gil_scoped_release gil_release;
            result = dbConnection_.run(script, priority_, parallelism_, fetchSize_, clearMemory_, compression);
        CATCH_EXCEPTION("<Exception> in runBlock: ")
        BlockReader blockReader(result);
        return blockReader;
    }

    // static void disableJobCancellation() {
    //     if (SessionImpl::enableJobCancellation_ == true) {
    //         SessionImpl::enableJobCancellation_ = false;
    //     } else {
    //         throw std::runtime_error("Job cancellation is already disabled");
    //     }
    // }

    static void enableJobCancellation() {
        if (PyDBConnection::enableJobCancellation_ == false) {
            PyDBConnection::enableJobCancellation_ = true;
        } else {
            throw std::runtime_error("Job cancellation is already enabled");
        }
    }

    bool has_custom_auth() const { return dbConnection_.hasCustomAuth(); }

    ~PyDBConnection() {}

    ddb::DBConnection &getConnection() { return dbConnection_; }

    std::shared_ptr<dolphindb::Logger> getMsgLogger() { return dbConnection_.getMsgLogger(); }
}; // class PyDBConnection


bool PyDBConnection::isSigint_ = false;
bool PyDBConnection::enableJobCancellation_ = false;
sighandler_t PyDBConnection::sighandler_ = nullptr;
ddb::Mutex PyDBConnection::sigintMutex_ = ddb::Mutex();
ddb::Mutex PyDBConnection::mapMutex_ = ddb::Mutex();
std::map<PyDBConnection*, int> PyDBConnection::runningMap_ = {};


void signal_handler_fun(int  /*signum*/) {
    ddb::LockGuard<ddb::Mutex> LockGuard(&PyDBConnection::sigintMutex_);
    if(!PyDBConnection::isSigint_) {
        PyDBConnection::isSigint_ = true;

        for (auto &item : PyDBConnection::runningMap_) {
            if (item.first->has_custom_auth()) {
                continue;
            }
            PyDBConnection *session = new PyDBConnection(false, false, 7200, false, ddb::PARSER_TYPE::PARSER_DOLPHINDB, ddb::PROTOCOL_DDB);
            session->connect_internal(item.first->get_host_name(), item.first->get_port(), item.first->get_user_id(), item.first->get_password());
            string id = item.first->get_session_id();
            ddb::ConstantSP jobs = session->runcpp("string(exec rootJobId from getConsoleJobs() where sessionId = "+ id + ")");
            if(jobs->isVector() && jobs->size() > 0 ) {
                vector<ddb::ConstantSP> args;
                args.emplace_back(jobs);
                ddb::ConstantSP res = session->runcpp("cancelConsoleJob", args);
            }
            delete session;
        }


        // signal(SIGINT, SessionImpl::sighandler_);
        // SessionImpl::sighandler_ = nullptr;

    }
}


class EXPORT_DECL PyStreamDeserializer {
private:
    ddb::SmartPointer<ddb::StreamDeserializer> streamDeserializer_ = nullptr;
public:
    PyStreamDeserializer(const py::dict &sym2dbTableName, py::object session = py::none()) {
        std::unordered_map<string, std::pair<string, string>> sym2tableName;
        if(sym2dbTableName.size() > 0){
            pydict2map(sym2dbTableName, sym2tableName);
        }

        if (!session.is_none()) {
            auto &conn = session.cast<PyDBConnection *>()->getConnection();
            streamDeserializer_ = new ddb::StreamDeserializer(sym2tableName, &conn);
        } else {
            streamDeserializer_ = new ddb::StreamDeserializer(sym2tableName);
        }
    }
    const ddb::SmartPointer<ddb::StreamDeserializer> &get() const {
        return streamDeserializer_;
    }
private:
    static void pydict2map(const py::dict &pydict,unordered_map<string, pair<string, string>>& map){
        for (auto it = pydict.begin(); it != pydict.end(); ++it) {
            string symbol=it->first.cast<std::string>();
            string dbpath,tablename;
            if (CHECK_INS(it->second, py_str_)) {
                tablename=it->second.cast<std::string>();
            }
            else if (CHECK_INS(it->second, py_list_)) {
                py::list list=it->second.cast<py::list>();
                if(list.size() != 2){
                    throw std::runtime_error(std::string("<Exception> in StreamDeserializer: list size must be 2"));
                }
                dbpath=list[0].cast<std::string>();
                tablename=list[1].cast<std::string>();
            }
            else if (CHECK_INS(it->second, py_tuple_)) {
                py::tuple list=it->second.cast<py::tuple>();
                if(list.size() != 2){
                    throw std::runtime_error(std::string("<Exception> in StreamDeserializer: tuple size must be 2"));
                }
                dbpath=list[0].cast<std::string>();
                tablename=list[1].cast<std::string>();
            }
            else {
                throw std::runtime_error(std::string("<Exception> in StreamDeserializer: unsupported type in dict, support string, list and tuple."));
            }
            map[symbol]=std::make_pair(dbpath,tablename);
        }
    }
}; // class PyStreamDeserializer


class EXPORT_DECL AutoFitTableAppender{
public:
    AutoFitTableAppender(const std::string dbUrl, const std::string tableName, PyDBConnection & session)
    : session_(session), autoFitTableAppender_(dbUrl,tableName,session.getConnection()){}
    int append(py::object table){
        if (!CHECK_INS(table, pd_dataframe_) && !isPyArrowTable(table))
            throw std::runtime_error(std::string("table must be a DataFrame or pyarrow.Table!"));
        int insertRows;
        vector<ddb::Type> colTypes = autoFitTableAppender_.getColTypes();
        vector<std::string> colNames = autoFitTableAppender_.getColNames();
        ddb::TableChecker checker;
        for(int i=0;i<colTypes.size();++i){
            checker[colNames[i]] = colTypes[i];
        }
        TRY
            if (CHECK_INS(table, pd_dataframe_)) {
                py::object dataFrame = convertAppenderInputToDataFrame(table, colNames);
                ddb::TableSP ddbTable = Converter::toDolphinDB_Table_fromDataFrame(dataFrame, checker);
                py::gil_scoped_release release;
                insertRows = autoFitTableAppender_.append(ddbTable);
            } else {
                if (!isArrowProtocol(session_.getConnection())) {
                    py::object dataFrame = convertAppenderInputToDataFrame(table, colNames);
                    ddb::TableSP ddbTable = Converter::toDolphinDB_Table_fromDataFrame(dataFrame, checker);
                    py::gil_scoped_release release;
                    insertRows = autoFitTableAppender_.append(ddbTable);
                    return insertRows;
                }
                py::object arrowTable =
                    buildArrowTableForAppender(table, colNames, colTypes);
                std::vector<ddb::RequestArgument> args;
                args.emplace_back(
                    ddb::RequestArgument::fromArrowTable(ddb::PythonObjectHolder(arrowTable)));
                py::object result = session_.getConnection().runPy(
                    autoFitTableAppender_.getAppendScript(), args, DEFAULT_PRIORITY,
                    DEFAULT_PARALLELISM, 0, false,
                    ddb::REQUEST_FORMAT_ARROW_RETURN_LIMIT);
                insertRows = result.is_none() ? 0 : result.cast<int>();
            }
        CATCH_EXCEPTION("<Exception> in append: ")
        return insertRows;
    }
private:
    PyDBConnection &session_;
    ddb::AutoFitTableAppender autoFitTableAppender_;
};

class EXPORT_DECL AutoFitTableUpsert{
public:
    AutoFitTableUpsert(const std::string dbUrl, const std::string tableName, PyDBConnection & session,
                bool ignoreNull = false, const py::list& keyColNames = py::list(0), const py::list& sortColumns = py::list(0))
            : session_(session) {
        auto keyCols = pylist2Stringvector(keyColNames);
        auto sortCols = pylist2Stringvector(sortColumns);
        py::gil_scoped_release release;
        autoFitTableUpsert_.reset(new ddb::AutoFitTableUpsert(
            dbUrl, tableName, session.getConnection(), ignoreNull, keyCols.get(), sortCols.get()));
    }
    int upsert(py::object table){
        if (!CHECK_INS(table, pd_dataframe_) && !isPyArrowTable(table))
            throw std::runtime_error(std::string("table must be a DataFrame or pyarrow.Table!"));
        int insertRows = 0;
        vector<ddb::Type> colTypes = autoFitTableUpsert_->getColTypes();
        vector<std::string> colNames = autoFitTableUpsert_->getColNames();
        ddb::TableChecker checker;
        for(int i=0;i<colTypes.size();++i){
            checker[colNames[i]] = colTypes[i];
        }
        TRY
            if (CHECK_INS(table, pd_dataframe_)) {
                py::object dataFrame = convertAppenderInputToDataFrame(table, colNames);
                ddb::TableSP ddbTable = Converter::toDolphinDB_Table_fromDataFrame(dataFrame, checker);
                py::gil_scoped_release release;
                insertRows = autoFitTableUpsert_->upsert(ddbTable);
            } else {
                if (!isArrowProtocol(session_.getConnection())) {
                    py::object dataFrame = convertAppenderInputToDataFrame(table, colNames);
                    ddb::TableSP ddbTable = Converter::toDolphinDB_Table_fromDataFrame(dataFrame, checker);
                    py::gil_scoped_release release;
                    insertRows = autoFitTableUpsert_->upsert(ddbTable);
                    return insertRows;
                }
                py::object arrowTable =
                    buildArrowTableForAppender(table, colNames, colTypes);
                std::vector<ddb::RequestArgument> args;
                args.emplace_back(
                    ddb::RequestArgument::fromArrowTable(ddb::PythonObjectHolder(arrowTable)));
                py::object result = session_.getConnection().runPy(
                    autoFitTableUpsert_->getUpsertScript(), args, DEFAULT_PRIORITY,
                    DEFAULT_PARALLELISM, 0, false,
                    ddb::REQUEST_FORMAT_ARROW_RETURN_LIMIT);
                insertRows = result.is_none() ? 0 : result.cast<int>();
            }
        CATCH_EXCEPTION("<Exception> in append: ")
        return insertRows;
    }
private:
    static std::unique_ptr<vector<string>> pylist2Stringvector(py::list pylist){
        std::unique_ptr<vector<string>> psites(new vector<string>);
        for (py::handle o : pylist) { psites->emplace_back(py::cast<std::string>(o)); }
        return psites;
    }
    PyDBConnection &session_;
    std::unique_ptr<ddb::AutoFitTableUpsert> autoFitTableUpsert_;
};

class EXPORT_DECL BatchTableWriter{
public:
    BatchTableWriter(const std::string& hostName, int port, const std::string& userId, const std::string& password, bool acquireLock=true)
    : writer_(hostName, port, userId, password, acquireLock){}
    ~BatchTableWriter(){}
    void addTable(const string& dbName="", const string& tableName="", bool partitioned=true){
        TRY
            writer_.addTable(dbName, tableName, partitioned);
        CATCH_EXCEPTION("<Exception> in addTable: ")
    }
    py::object getStatus(const string& dbName, const string& tableName=""){
        TRY
            std::tuple<int,bool,bool> tem = writer_.getStatus(dbName, tableName);
            py::list ret;
            ret.append(py::int_(std::get<0>(tem)));
            ret.append(py::bool_(std::get<1>(tem)));
            ret.append(py::bool_(std::get<2>(tem)));
            return ret;
        CATCH_EXCEPTION("<Exception> in getStatus: ")
    }
    py::object getAllStatus(){
        TRY
            ddb::ConstantSP ret = writer_.getAllStatus();
            return Converter::toPython_Old(ret);
        CATCH_EXCEPTION("<Exception> in getAllStatus: ")
    }
    py::object getUnwrittenData(const string& dbName, const string& tableName=""){
        TRY
            ddb::ConstantSP ret = writer_.getUnwrittenData(dbName, tableName);
            return Converter::toPython_Old(ret);
        CATCH_EXCEPTION("<Exception> in getUnwrittenData: ")
    }
    void removeTable(const string& dbName, const string& tableName=""){
        TRY
            writer_.removeTable(dbName, tableName);
        CATCH_EXCEPTION("<Exception> in removeTable: ")
    }
    void insert(const string& dbName, const string& tableName, const py::args &args){
        ddb::SmartPointer<vector<ddb::ConstantSP>> ddbArgs(new std::vector<ddb::ConstantSP>());
        int size = args.size();
        TRY
            for (int i = 0; i < size; ++i){
                ddb::ConstantSP test = Converter::toDolphinDB(args[i]);
                ddbArgs->push_back(test);
            }
            writer_.insertRow(dbName, tableName, ddbArgs.get());
        CATCH_EXCEPTION("<Exception> in insert: ")
    }
private:
    ddb::BatchTableWriter writer_;
};

class EXPORT_DECL MultithreadedTableWriter{
public:
    MultithreadedTableWriter(const std::string& host, int port, const std::string& userId, const std::string& password,
                                const string& dbPath, const string& tableName, bool useSSL, bool enableHighAvailability = false,
                                const py::list &highAvailabilitySites = py::list(0),
                                int batchSize = 1, float throttle = 0.01f,int threadCount = 1, const string& partitionCol ="",
                                const py::list &compressMethods = py::list(0),
                                const string &mode = "", const py::list &modeOption = py::list(0), bool reconnect = true,
                                bool enableStreamTableTimestamp = false, int tryReconnectNums = -1, bool usePublicName = false){
        TRY writer_ = new ddb::MultithreadedTableWriter(
            host, port, userId, password, dbPath, tableName, useSSL, enableHighAvailability,
            pylist2Stringvector(highAvailabilitySites).get(), batchSize, throttle, threadCount, partitionCol,
            pylist2Compressvector(compressMethods).get(), pymode2Mtwmode(mode), pymodelist2Vector(modeOption).get(),
            reconnect, enableStreamTableTimestamp, tryReconnectNums, usePublicName);
        CATCH_EXCEPTION("<Exception> in MultithreadedTableWriter: ")
    }
    ~MultithreadedTableWriter(){}
    void waitForThreadCompletion(){
        writer_->waitForThreadCompletion();
    }
    py::object getStatus(){
        py::dict pystatus;
        ddb::MultithreadedTableWriter::Status status;
        writer_->getPytoDdb()->getStatus(status);
        pystatus["isExiting"]=status.isExiting;
        pystatus["errorCode"]=status.errorCode;
        pystatus["errorInfo"]=status.errorInfo;
        pystatus["sentRows"]=status.sentRows;
        pystatus["unsentRows"]=status.unsentRows;
        pystatus["sendFailedRows"]=status.sendFailedRows;
        {
            py::list list(status.threadStatus.size());
            int index=0;
            for(auto thread : status.threadStatus){
                py::dict pythreadstatus;
                pythreadstatus["threadId"] = thread.threadId;
                pythreadstatus["sentRows"] = thread.sentRows;
                pythreadstatus["unsentRows"] = thread.unsentRows;
                pythreadstatus["sendFailedRows"] = thread.sendFailedRows;
                list[index++] = pythreadstatus;
            }
            pystatus["threadStatus"]=list;
        }
        return pystatus;
    }
    py::object getUnwrittenData(){
        TRY
            std::vector<std::vector<ddb::ConstantSP>*> unwriteDdbVecs;
            std::vector<std::vector<py::object>*> unwritePyVecs;
            writer_->getPytoDdb()->getUnwrittenData(unwritePyVecs, unwriteDdbVecs);
            py::list pyunwrite(unwriteDdbVecs.size() + unwritePyVecs.size());
            int rowindex, colindex;
            rowindex = 0;
            for(auto &dbvec : unwriteDdbVecs){
                py::list pyrow(dbvec->size());
                colindex=0;
                for(auto &dvone : *dbvec){
                    pyrow[colindex++] = Converter::toPython_Old(dvone);
                }
                pyunwrite[rowindex++] = pyrow;
                delete dbvec;
            }
            for(auto &pyvec : unwritePyVecs){
                py::list pyrow(pyvec->size());
                colindex = 0;
                for(auto &pyone : *pyvec){
                    pyrow[colindex++] =  pyone;
                }
                pyunwrite[rowindex++] = pyrow;
                delete pyvec;
            }
            return pyunwrite;
        CATCH_EXCEPTION("<Exception> in getUnwrittenData: ")
    }
    py::dict insert(const py::args &args){
        if(writer_->isExit()){
            throw std::runtime_error(std::string("<Exception> in insert: thread is exiting."));
        }
        TRY
            py::dict errorinfo;
            int size = args.size();
            if(size != writer_->getColSize()){
                errorinfo["errorCode"] = ddb::ErrorCodeInfo::formatApiCode(ddb::ErrorCodeInfo::EC_InvalidParameter);
                errorinfo["errorInfo"] = std::string("Column counts don't match ") + std::to_string(writer_->getColSize());
                return errorinfo;
            }
            std::vector<py::object> *pobjs=new std::vector<py::object>;
            pobjs->reserve(size);
            for (int i = 0; i < size; ++i){
                pobjs->push_back(py::reinterpret_borrow<py::object>(args[i]));
            }
            if(writer_->getPytoDdb()->add(pobjs) == false){
                delete pobjs;
                if(writer_->isExit()){
                    throw std::runtime_error(std::string("<Exception> in insert: thread is exiting."));
                }
                errorinfo["errorCode"] = ddb::ErrorCodeInfo::formatApiCode(ddb::ErrorCodeInfo::EC_InvalidObject);
                errorinfo["errorInfo"] = std::string("Invalid object");
                return errorinfo;
            }
            errorinfo["errorCode"] = "";
            //ddb::g_OutputDestroyMsg=false;
            return errorinfo;
        CATCH_EXCEPTION("<Exception> in insert: ")
    }
    py::dict insertUnwrittenData(const py::list &records){
        if(writer_->isExit()){
            throw std::runtime_error(std::string("<Exception> in insert: thread is exiting."));
        }
        TRY
            py::dict errorinfo;
            //std::vector<std::vector<ddb::ConstantSP>*> vectorOfVector(records.size());
            for(pybind11::size_t row = 0; row < records.size(); row++){
                py::list pylist = records[row];
                int size = pylist.size();
                if(size != writer_->getColSize()){
                    errorinfo["errorCode"] = ddb::ErrorCodeInfo::formatApiCode(ddb::ErrorCodeInfo::EC_InvalidObject);
                    errorinfo["errorInfo"] = std::string("arg size mismatch col size ") + std::to_string(writer_->getColSize());
                    return errorinfo;
                }
                std::vector<py::object> *pobjs=new std::vector<py::object>;
                pobjs->reserve(size);
                for (int i = 0; i < size; ++i){
                    pobjs->push_back(py::reinterpret_borrow<py::object>(pylist[i]));
                }
                if(writer_->getPytoDdb()->add(pobjs) == false){
                    delete pobjs;
                    if(writer_->isExit()){
                        throw std::runtime_error(std::string("<Exception> in insert: thread is exiting."));
                    }
                    errorinfo["errorCode"] = ddb::ErrorCodeInfo::formatApiCode(ddb::ErrorCodeInfo::EC_InvalidObject);
                    errorinfo["errorInfo"] = std::string("Invalid object");
                    return errorinfo;
                }
            }
            errorinfo["errorCode"] = "";
            return errorinfo;
        CATCH_EXCEPTION("<Exception> in insertUnwrittenData: ")
    }
private:
    static ddb::MultithreadedTableWriter::Mode pymode2Mtwmode(string mode){
        if(mode.empty())
            return ddb::MultithreadedTableWriter::M_Append;
        transform(mode.begin(), mode.end(), mode.begin(), ::toupper);
        if(mode=="APPEND")
            return ddb::MultithreadedTableWriter::M_Append;
        else if(mode=="UPSERT")
            return ddb::MultithreadedTableWriter::M_Upsert;
        else{
            throw std::runtime_error(std::string("Unsupported mtw mode ") + mode);
        }
    }
    static std::unique_ptr<vector<string>> pymodelist2Vector(py::list pylist){
        std::unique_ptr<vector<string>> pvector(new vector<string>);
        for (auto &one : pylist) {
            pvector->push_back(one.cast<std::string>());
        }
        return pvector;
    }
    static std::unique_ptr<vector<string>> pylist2Stringvector(py::list pylist){
        std::unique_ptr<vector<string>> psites(new vector<string>);
        for (py::handle o : pylist) { psites->emplace_back(py::cast<std::string>(o)); }
        return psites;
    }
    static std::unique_ptr<vector<ddb::COMPRESS_METHOD>> pylist2Compressvector(py::list pylist){
        std::unique_ptr<vector<ddb::COMPRESS_METHOD>> pcompresstypes(new vector<ddb::COMPRESS_METHOD>);
        for (py::handle o : pylist) {
            std::string typeStr = py::cast<std::string>(o);
            transform(typeStr.begin(), typeStr.end(), typeStr.begin(), ::toupper);
            ddb::COMPRESS_METHOD type;
            if(typeStr == "LZ4"){
                type=ddb::COMPRESS_LZ4;
            }else if(typeStr == "DELTA"){
                type=ddb::COMPRESS_DELTA;
            }else{
                throw std::runtime_error(std::string("Unsupported compression method ") + typeStr);
            }
            pcompresstypes->emplace_back(type);
        }
        return pcompresstypes;
    }
    ddb::SmartPointer<ddb::MultithreadedTableWriter> writer_;
};


class EXPORT_DECL PyEventScheme {
public:
    PyEventScheme(py::object pyScheme) {
        pyScheme_ = pyScheme;
        name_ = py::cast<std::string>(pyScheme.attr("_event_name"));
        std::vector<std::string> attrKeys;
        std::vector<ddb::DATA_TYPE> attrTypes;
        std::vector<ddb::DATA_FORM> attrForms;
        std::vector<int> attrExtraParams;
        py::dict typeCache = py::reinterpret_borrow<py::dict>(pyScheme.attr("_type_cache"));
        for (auto &item : typeCache) {
            attrKeys.push_back(py::cast<std::string>(item.first));
            py::list tmpList = py::reinterpret_borrow<py::list>(item.second);
            attrTypes.push_back((ddb::DATA_TYPE)(py::cast<int>(tmpList[0])));
            attrForms.push_back((ddb::DATA_FORM)(py::cast<int>(tmpList[1])));
            attrExtraParams.push_back(py::cast<int>(tmpList[2]));
        }
        scheme_ = ddb::EventSchema{name_, attrKeys, attrTypes, attrForms, attrExtraParams};
    }
    py::object createEvent(const std::vector<ddb::ConstantSP> &attrs) {
        py::object event = pyScheme_();
        int len = scheme_.fieldNames_.size();
        for (int i = 0; i < len; ++i) {
            py::setattr(event, scheme_.fieldNames_[i].c_str(), Converter::toPython_Old(attrs[i]));
        }
        return event;
    }
    ddb::EventSchema scheme() {
        return scheme_;
    }
    py::object pyScheme() {
        return pyScheme_;
    }
    std::string name() {
        return name_;
    }
private:
    std::string         name_;
    py::object          pyScheme_;
    ddb::EventSchema    scheme_;
};


class EXPORT_DECL PyEventSender {
public:
    PyEventSender(
        PyDBConnection &session,
        const std::string& tableName,
        const py::list &eventSchemes,
        const std::vector<std::string>& eventTimeKeys,
        const std::vector<std::string>& commonKeys): isReleased_(false) {
        std::vector<ddb::EventSchema> schemes;
        for (auto &scheme : eventSchemes) {
            ddb::SmartPointer<PyEventScheme> pyScheme = new PyEventScheme(py::reinterpret_borrow<py::object>(scheme));
            schemeMap_[pyScheme->name()] = pyScheme;
            schemes.push_back(pyScheme->scheme());
        }
        sender_ = new ddb::EventSender(session.getConnection(), tableName, schemes, eventTimeKeys, commonKeys);
    }
    ~PyEventSender() {
        release();
    }
    void release() {
        if (!isReleased_) {
            sender_.clear();
            isReleased_ = true;
        }
    }
    void sendEvent(const py::object& event) {
        std::string eventType = py::cast<std::string>(event.attr("_event_name"));
        if (schemeMap_.find(eventType) == schemeMap_.end()) {
            throw std::runtime_error("Unknown eventType " + eventType);
        }
        ddb::EventSchema scheme = schemeMap_[eventType]->scheme();
        std::vector<ddb::ConstantSP> attributes;
        int len = scheme.fieldNames_.size();
        attributes.reserve(len);

        for (int i = 0; i < len; ++i) {
            py::object obj = py::reinterpret_borrow<py::object>(event.attr(py::cast(scheme.fieldNames_[i])));
            switch (scheme.fieldForms_[i])
            {
            case ddb::DATA_FORM::DF_SCALAR: {
                attributes.push_back(Converter::toDolphinDB_Scalar(
                    obj, createType(scheme.fieldTypes_[i], scheme.fieldExtraParams_[i])
                ));
                break;
            }
            case ddb::DATA_FORM::DF_VECTOR: {
                attributes.push_back(Converter::toDolphinDB_Vector(
                    obj, createType(scheme.fieldTypes_[i], scheme.fieldExtraParams_[i]),
                    ddb::CHILD_VECTOR_OPTION::ARRAY_VECTOR
                ));
                break;
            }
            default:
                throw std::runtime_error("Invalid data form for the field " + scheme.fieldNames_[i] + " of event " + scheme.eventType_ + ".");
                break;
            }
        }
        sender_->sendEvent(eventType, attributes);
    }
private:
    std::map<std::string, ddb::SmartPointer<PyEventScheme>> schemeMap_;
    ddb::SmartPointer<ddb::EventSender> sender_;
    bool isReleased_;
};


class EXPORT_DECL PyStreamingClient {
public:
    PyStreamingClient() {}
    virtual ~PyStreamingClient() {}
public:
    py::list getSubscriptionTopics() {
        collectRetiredSubscriptions();
        ddb::LockGuard<ddb::Mutex> LockGuard(&mutex_);
        py::list topics;
        for (auto &it : topicThread_) { topics.append(it.first); }
        return topics;
    }
    // Builds the C++-side state callback bridging into the Python callable.
    // The borrowed pointer stays valid because stateCallback_ holds a strong
    // reference until after all native threads have been joined in the
    // destructor (same discipline as handlerKeep_).
    ddb::SubscribeStateCallback makeStateCallback() {
        if (stateCallback_.is_none() || !stateCallback_) {
            return nullptr;
        }
        PyObject *cbPtr = stateCallback_.ptr();
        return [cbPtr](ddb::SubscribeState state, const ddb::SubscribeStateInfo &info,
                       const std::string &error) -> bool {
            if (!Py_IsInitialized()) {
                return false;
            }
            py::gil_scoped_acquire acquire;
            try {
                py::object cb = py::reinterpret_borrow<py::object>(cbPtr);
                py::object streaming = py::module_::import("dolphindb.streaming");
                py::object pyInfo = streaming.attr("SubscribeInfo")(
                    py::arg("host") = info.host, py::arg("port") = info.port,
                    py::arg("table_name") = info.tableName, py::arg("action_name") = info.actionName);
                py::object pyState = py::cast(state);
                py::object pyError = error.empty() ? py::none() : py::cast(error);
                py::object ret = cb(pyState, pyInfo, pyError);
                if (ret.is_none()) {
                    return true;
                }
                if (py::isinstance<py::bool_>(ret)) {
                    return py::cast<bool>(ret);
                }
                PyErr_WarnEx(PyExc_RuntimeWarning,
                             "streaming state callback should return bool or None; treating as continue", 1);
                return true;
            } catch (py::error_already_set &e) {
                e.restore();
                PyErr_Print();
                PyErr_Clear();
                return true;
            } catch (...) {
                return true;
            }
        };
    }
    void initStateCallback(const py::object &cb) {
        if (!cb.is_none() && !PyCallable_Check(cb.ptr())) {
            throw py::type_error("callback must be callable or None");
        }
        stateCallback_ = cb.is_none() ? py::object() : cb;
    }
    // Converts one native status record to a plain dict; the Python wrapper
    // assembles the public SubscribeStatus object from it.
    static py::dict statusRecordToDict(const ddb::SubscribeStatusRecord &rec) {
        py::dict d;
        d["host"] = rec.info.host;
        d["port"] = rec.info.port;
        d["table_name"] = rec.info.tableName;
        d["action_name"] = rec.info.actionName;
        d["state"] = py::cast(rec.state);
        d["last_error"] = rec.lastError.empty() ? py::none() : py::cast(rec.lastError);
        d["reconnect_attempts"] = rec.reconnectAttempts;
        return d;
    }
    template <typename ClientT>
    py::dict getSubscriptionStatusImpl(ClientT &client, const std::string &host, int port,
                                       const std::string &tableName, const std::string &actionName) {
        const std::string subKey = concatTopic(host, port, tableName, actionName);
        ddb::SubscribeStatusRecord rec;
        {
            py::gil_scoped_release release;
            rec = client->getSubscriptionStatus(subKey);
        }
        return statusRecordToDict(rec);
    }
    template <typename ClientT>
    py::dict getSubscriptionStatusesImpl(ClientT &client) {
        std::vector<ddb::SubscribeStatusRecord> recs;
        {
            py::gil_scoped_release release;
            recs = client->getSubscriptionStatuses();
        }
        py::dict out;
        for (const auto &rec : recs) {
            const std::string key = concatTopic(rec.info.host, rec.info.port, rec.info.tableName, rec.info.actionName);
            out[py::str(key)] = statusRecordToDict(rec);
        }
        return out;
    }
    // Destructor step shared by all clients: join native threads without the
    // GIL, then drop the Python callback reference while holding it.
    template <typename ClientT>
    void shutdownClientImpl(ClientT &client) {
        {
            py::gil_scoped_release release;
            if (!client.isNull()) {
                client->exit();
            }
        }
        stateCallback_ = py::object();
    }
protected:
    void unsubscribeImpl(
        const std::string   &host,
        const int           &port,
        const std::string   &tableName,
        const std::string   &actionName,
        std::function<void(std::string, int, std::string, std::string)> unsubscribe) {
        const std::string topic = concatTopic(host, port, tableName, actionName);
        {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            if (!hasTopic(topic) || inFlightUnsubscribes_.count(topic)) {
                throw std::runtime_error("subscription " + topic + " not exists");
            }
            inFlightUnsubscribes_.insert(topic);
        }
        auto dropUnsubInFlight = [&]() {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            inFlightUnsubscribes_.erase(topic);
        };
        try {
            TRY
            py::gil_scoped_release release;
            unsubscribe(host, port, tableName, actionName);
            CATCH_EXCEPTION("<Exception> in unsubscribe: ")
        } catch (...) {
            dropUnsubInFlight();
            throw;
        }
        std::vector<ddb::ThreadSP> retiringThreads;
        py::object retiringHandler;
        {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            inFlightUnsubscribes_.erase(topic);
            auto threadIt = topicThread_.find(topic);
            if (threadIt != topicThread_.end()) {
                for (auto &thread : threadIt->second) {
                    retiringThreads.push_back(std::move(thread));
                }
                topicThread_.erase(threadIt);
            }
            auto handlerIt = handlerKeep_.find(topic);
            if (handlerIt != handlerKeep_.end()) {
                retiringHandler = std::move(handlerIt->second);
                handlerKeep_.erase(handlerIt);
            }
            std::vector<ddb::ThreadSP> pendingThreads;
            for (auto &thread : retiringThreads) {
                // Native unsubscribe joins handlers other than the calling worker
                // and removes their metadata. Retain a self-unsubscribing worker
                // until it exits; only binding will join it afterwards.
                if (!thread->isComplete()) {
                    pendingThreads.push_back(std::move(thread));
                }
            }
            if (!pendingThreads.empty()) {
                retiredSubscriptions_.push_back({std::move(retiringHandler), std::move(pendingThreads)});
            }
        }
        retiringThreads.clear();
        retiringHandler = py::object();
        collectRetiredSubscriptions();
    }
    void clearAllSubscribeImpl(std::function<void(std::string, int, std::string, std::string)> unsubscribe) {
        vector<std::string> topics;
        {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            for (auto &it : topicThread_) {
                topics.emplace_back(it.first);
            }
        }
        for (auto &it : topics) {
            std::vector<std::string> args = _split(it, '/');
            try {
                unsubscribeImpl(args[0], std::stoi(args[1]), args[2], args[3], unsubscribe);
            }
            catch (...) { }
        }
        collectRetiredSubscriptions(true);
    }
    inline std::string concatTopic(
        const std::string   &host,
        const int           &port,
        const std::string   &tableName,
        const std::string   &actionName) {
        return host + "/" + std::to_string(port) + "/" + tableName + "/" + actionName;
    }
    inline bool hasTopic(const std::string &topic) {
        return topicThread_.find(topic) != topicThread_.end();
    }
protected:
    struct RetiredSubscription {
        py::object handler;
        std::vector<ddb::ThreadSP> threads;
    };
    void collectRetiredSubscriptions(bool wait = false) {
        std::vector<RetiredSubscription> finished;
        {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            auto it = retiredSubscriptions_.begin();
            while (it != retiredSubscriptions_.end()) {
                if (wait || std::all_of(it->threads.begin(), it->threads.end(),
                                       [](const ddb::ThreadSP &thread) { return thread->isComplete(); })) {
                    finished.push_back(std::move(*it));
                    it = retiredSubscriptions_.erase(it);
                } else {
                    ++it;
                }
            }
        }
        if (finished.empty()) {
            return;
        }
        {
            py::gil_scoped_release release;
            for (auto &subscription : finished) {
                for (auto &thread : subscription.threads) {
                    thread->join();
                }
            }
        }
        // Workers can no longer invoke callbacks. Release Python owners with
        // the GIL and without mutex_: finalizers may reenter public methods.
    }
    void keepHandler(const std::string &topic, py::object callback) {
        handlerKeep_[topic] = std::move(callback);
    }
protected:
    // Python entry points hold the GIL. Derived clients stop active workers and
    // wait for retired workers before these Python callback owners are released.
    ddb::Mutex mutex_;
    py::object stateCallback_;
    std::unordered_set<std::string> inFlightSubscribes_;
    std::unordered_set<std::string> inFlightUnsubscribes_;
    std::unordered_map<std::string, py::object> handlerKeep_;
    std::unordered_map<std::string, std::vector<ddb::ThreadSP>> topicThread_;
    std::vector<RetiredSubscription> retiredSubscriptions_;
};


class EXPORT_DECL PyThreadedClient : public PyStreamingClient {

private:
    ddb::SmartPointer<ddb::ThreadedClient> client_;

public:
    PyThreadedClient(py::dict config) {
        const int listeningPort = py::cast<int>(config["port"]);
        client_ = new ddb::ThreadedClient(listeningPort);
        client_->setDeferInitialConnect(true);
        if (config.contains("callback") && !config["callback"].is_none()) {
            initStateCallback(py::cast<py::object>(config["callback"]));
            client_->setStateCallback(makeStateCallback());
        }
    }
    ~PyThreadedClient() override {
        clearAllSubscribeImpl([this](std::string host, int port, std::string tableName, std::string actionName) {
            this->client_->unsubscribe(host, port, tableName, actionName);
        });
        shutdownClientImpl(client_);
    }
    std::string subscribe(py::dict config) {
        collectRetiredSubscriptions();
        const std::string host = py::cast<std::string>(config["host"]);
        const int port = py::cast<int>(config["port"]);
        const std::string tableName = py::cast<std::string>(config["table_name"]);
        const std::string actionName = py::cast<std::string>(config["action_name"]);
        const std::string userName = py::cast<std::string>(config["userid"]);
        const std::string passWord = py::cast<std::string>(config["password"]);
        const std::string topic = concatTopic(host, port, tableName, actionName);
        const int batch_size = py::cast<int>(config["batch_size"]);
        const double throttle = py::cast<double>(config["throttle"]);
        const long long offset = py::cast<long long>(config["offset"]);
        const bool resub = py::cast<bool>(config["resub"]);
        const bool msg_as_table = py::cast<bool>(config["msg_as_table"]);
        const bool has_stream_deser = !config["stream_deserializer"].is_none();
        const std::vector<std::string> backup_sites = config["backup_sites"].is_none()
                                                          ? std::vector<std::string>()
                                                          : py::cast<std::vector<std::string>>(config["backup_sites"]);
        const int resub_timeout = py::cast<int>(config["resubscribe_interval"]);
        const bool sub_once = py::cast<bool>(config["sub_once"]);
        ddb::SmartPointer<ddb::StreamDeserializer> stream_deser_ptr;
        if (has_stream_deser) {
            stream_deser_ptr = config["stream_deserializer"].cast<PyStreamDeserializer>().get();
        }
        ddb::VectorSP ddb_filter;
        if (py::isinstance<py::array>(config["filter"])) {
            py::array arr_filter = py::cast<py::array>(config["filter"]);
            ddb_filter = arr_filter.size() ? Converter::toDolphinDB(arr_filter) : nullptr;
        } else if (py::isinstance<py::str>(config["filter"])) {
            std::string str_filter = py::str(config["filter"]);
            ddb::ConstantSP ddb_str_filter = new ddb::String(str_filter);
            ddb_filter = (ddb::VectorSP)ddb_str_filter;
        }
        if (batch_size <= 0 && msg_as_table) {
            throw py::value_error("msg_as_table must be False when batch_size is 0");
        }
        {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            if (hasTopic(topic) || inFlightSubscribes_.count(topic) || inFlightUnsubscribes_.count(topic)) {
                throw std::runtime_error("subscription " + topic + " already exists");
            }
            inFlightSubscribes_.insert(topic);
        }
        auto dropInFlight = [&]() {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            inFlightSubscribes_.erase(topic);
        };
        py::object callback = py::cast<py::object>(config["handler"]);
        PyObject *callbackPtr = callback.ptr();

        try {
        if (batch_size > 0) {
            ddb::MessageBatchHandler ddbHanlder = [callbackPtr, msg_as_table,
                                                   has_stream_deser](const std::vector<ddb::Message> &msgs) {
                // handle GIL
                py::gil_scoped_acquire acquire;
                py::object handler = py::reinterpret_borrow<py::object>(callbackPtr);
                size_t size = msgs.size();
                py::list pyMsg(size);
                if (has_stream_deser) {
                    for (size_t i = 0; i < size; ++i) {
                        py::list row = Converter::toPython_Old(msgs[i]);
                        row.append(msgs[i].getSymbol());
                        pyMsg[i] = row;
                    }
                } else {
                    for (size_t i = 0; i < size; ++i) {
                        pyMsg[i] = Converter::toPython_Old(msgs[i]);
                    }
                }
                if (msg_as_table && !has_stream_deser) {
                    handler(pyMsg[0]);
                } else {
                    handler(pyMsg);
                }
            };
            std::vector<ddb::ThreadSP> threads;
            ddb::ThreadSP thread;
            {
                TRY
                py::gil_scoped_release release;
                thread = client_->subscribe(
                    host, port, ddbHanlder, tableName, actionName, offset, resub, ddb_filter, false, batch_size, throttle,
                    msg_as_table, userName, passWord, stream_deser_ptr, backup_sites, resub_timeout, sub_once);
                CATCH_EXCEPTION("<Exception> in subscribe: ")
            }
            threads.push_back(thread);
            {
                ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
                inFlightSubscribes_.erase(topic);
                topicThread_[topic] = threads;
                keepHandler(topic, std::move(callback));
            }
        } else {
            ddb::MessageHandler ddbHanlder = [callbackPtr, has_stream_deser](const ddb::Message &msg) {
                // handle GIL
                py::gil_scoped_acquire acquire;
                py::object handler = py::reinterpret_borrow<py::object>(callbackPtr);
                py::list row = Converter::toPython_Old(msg);
                if (has_stream_deser) {
                    row.append(msg.getSymbol());
                }
                handler(row);
            };
            std::vector<ddb::ThreadSP> threads;
            ddb::ThreadSP thread;
            {
                TRY
                py::gil_scoped_release release;
                thread = client_->subscribe(host, port, ddbHanlder, tableName, actionName, offset, resub,
                                            ddb_filter, false, false, userName, passWord,
                                            stream_deser_ptr, backup_sites, resub_timeout, sub_once);
                CATCH_EXCEPTION("<Exception> in subscribe: ")
            }
            threads.push_back(thread);
            {
                ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
                inFlightSubscribes_.erase(topic);
                topicThread_[topic] = threads;
                keepHandler(topic, std::move(callback));
            }
        }
        } catch (...) {
            dropInFlight();
            throw;
        }
        {
            py::gil_scoped_release release;
            client_->completeInitialConnect(topic);
        }
        return topic;
    }
    py::dict getSubscriptionStatus(const std::string &host, int port, const std::string &tableName, const std::string &actionName) {
        return getSubscriptionStatusImpl(client_, host, port, tableName, actionName);
    }
    py::dict getSubscriptionStatuses() {
        return getSubscriptionStatusesImpl(client_);
    }
    void unsubscribe(
        const std::string &host,
        const int &port,
        const std::string &tableName,
        const std::string &actionName) {
        unsubscribeImpl(host, port, tableName, actionName, [this](std::string host_, int port_, std::string tableName_, std::string actionName_) {
            this->client_->unsubscribe(host_, port_, tableName_, actionName_);
        });
    }
}; // class PyThreadedClient


class EXPORT_DECL PyThreadPooledClient : public PyStreamingClient {

private:
    ddb::SmartPointer<ddb::ThreadPooledClient> client_;

public:
    PyThreadPooledClient(py::dict config) {
        const int listeningPort = py::cast<int>(config["port"]);
        const int threadPoolSize = py::cast<int>(config["thread_count"]);
        client_ = new ddb::ThreadPooledClient(listeningPort, threadPoolSize);
        client_->setDeferInitialConnect(true);
        if (config.contains("callback") && !config["callback"].is_none()) {
            initStateCallback(py::cast<py::object>(config["callback"]));
            client_->setStateCallback(makeStateCallback());
        }
    }
    ~PyThreadPooledClient() override {
        clearAllSubscribeImpl([this](std::string host, int port, std::string tableName, std::string actionName) {
            this->client_->unsubscribe(host, port, tableName, actionName);
        });
        shutdownClientImpl(client_);
    }
    std::string subscribe(const py::dict &config) {
        collectRetiredSubscriptions();
        const std::string host = py::cast<std::string>(config["host"]);
        const int port = py::cast<int>(config["port"]);
        const std::string tableName = py::cast<std::string>(config["table_name"]);
        const std::string actionName = py::cast<std::string>(config["action_name"]);
        const std::string userName = py::cast<std::string>(config["userid"]);
        const std::string passWord = py::cast<std::string>(config["password"]);
        const std::string topic = concatTopic(host, port, tableName, actionName);
        const int batch_size = py::cast<int>(config["batch_size"]);
        // const double throttle = py::cast<double>(config["throttle"]);
        const long long offset = py::cast<long long>(config["offset"]);
        const bool resub = py::cast<bool>(config["resub"]);
        const bool msg_as_table = py::cast<bool>(config["msg_as_table"]);
        const bool has_stream_deser = !config["stream_deserializer"].is_none();
        const std::vector<std::string> backup_sites = config["backup_sites"].is_none()
                                                          ? std::vector<std::string>()
                                                          : py::cast<std::vector<std::string>>(config["backup_sites"]);
        const int resub_timeout = py::cast<int>(config["resubscribe_interval"]);
        const bool sub_once = py::cast<bool>(config["sub_once"]);
        ddb::SmartPointer<ddb::StreamDeserializer> stream_deser_ptr;
        if (has_stream_deser) {
            stream_deser_ptr = config["stream_deserializer"].cast<PyStreamDeserializer>().get();
        }
        ddb::VectorSP ddb_filter;
        if (py::isinstance<py::array>(config["filter"])) {
            py::array arr_filter = py::cast<py::array>(config["filter"]);
            ddb_filter = arr_filter.size() ? Converter::toDolphinDB(arr_filter) : nullptr;
        } else if (py::isinstance<py::str>(config["filter"])) {
            std::string str_filter = py::str(config["filter"]);
            ddb::ConstantSP ddb_str_filter = new ddb::String(str_filter);
            ddb_filter = (ddb::VectorSP)ddb_str_filter;
        }
        if (batch_size > 0) {
            throw std::runtime_error("Thread pool streaming doesn't support batch subscribe");
        }
        if (msg_as_table) {
            throw py::value_error("msg_as_table must be False when batch_size is 0");
        }
        {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            if (hasTopic(topic) || inFlightSubscribes_.count(topic) || inFlightUnsubscribes_.count(topic)) {
                throw std::runtime_error("subscription " + topic + " already exists");
            }
            inFlightSubscribes_.insert(topic);
        }
        auto dropInFlight = [&]() {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            inFlightSubscribes_.erase(topic);
        };
        py::object callback = py::cast<py::object>(config["handler"]);
        PyObject *callbackPtr = callback.ptr();

        try {
        ddb::MessageHandler ddbHanlder = [callbackPtr, has_stream_deser](const ddb::Message &msg) {
            // handle GIL
            py::gil_scoped_acquire acquire;
            py::object handler = py::reinterpret_borrow<py::object>(callbackPtr);
            py::list row = Converter::toPython_Old(msg);
            if (has_stream_deser) {
                row.append(msg.getSymbol());
            }
            handler(row);
        };
        std::vector<ddb::ThreadSP> threads;
        {
            TRY
            py::gil_scoped_release release;
            threads =
                client_->subscribe(host, port, ddbHanlder, tableName, actionName, offset, resub, ddb_filter, false, false,
                                   userName, passWord, stream_deser_ptr, backup_sites, resub_timeout, sub_once);
            CATCH_EXCEPTION("<Exception> in subscribe: ")
        }
        {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            inFlightSubscribes_.erase(topic);
            topicThread_[topic] = threads;
            keepHandler(topic, std::move(callback));
        }
        } catch (...) {
            dropInFlight();
            throw;
        }
        {
            py::gil_scoped_release release;
            client_->completeInitialConnect(topic);
        }
        return topic;
    }
    py::dict getSubscriptionStatus(const std::string &host, int port, const std::string &tableName, const std::string &actionName) {
        return getSubscriptionStatusImpl(client_, host, port, tableName, actionName);
    }
    py::dict getSubscriptionStatuses() {
        return getSubscriptionStatusesImpl(client_);
    }
    void unsubscribe(
        const std::string &host,
        const int &port,
        const std::string &tableName,
        const std::string &actionName) {
        unsubscribeImpl(host, port, tableName, actionName, [this](std::string host_, int port_, std::string tableName_, std::string actionName_) {
            this->client_->unsubscribe(host_, port_, tableName_, actionName_);
        });
    }
}; // class PyThreadPooledClient


class EXPORT_DECL PyEventClient : public PyStreamingClient {
public:
    PyEventClient(
        const py::list &eventSchemes,
        const std::vector<std::string> &eventTimeKeys,
        const std::vector<std::string> &commonKeys,
        const py::object &callback) : PyStreamingClient() {
        std::vector<ddb::EventSchema> schemes;
        for (const auto &scheme : eventSchemes) {
            ddb::SmartPointer<PyEventScheme> pyScheme = new PyEventScheme(py::reinterpret_borrow<py::object>(scheme));
            schemeMap_[pyScheme->name()] = pyScheme;
            schemes.push_back(pyScheme->scheme());
        }
        client_ = new ddb::EventClient(schemes, eventTimeKeys, commonKeys);
        client_->setDeferInitialConnect(true);
        if (!callback.is_none()) {
            initStateCallback(callback);
            client_->setStateCallback(makeStateCallback());
        }
    }
    ~PyEventClient() override {
        clearAllSubscribeImpl([this](std::string host, int port, std::string tableName, std::string actionName) {
            this->client_->unsubscribe(host, port, tableName, actionName);
        });
        shutdownClientImpl(client_);
    }
    void subscribe(
        const std::string &host,
        const int &port,
        py::object handler,
        const std::string &tableName,
        const std::string &actionName,
        const long long &offset,
        const bool &resub,
        const std::string &userName,
        const std::string &passWord) {
        collectRetiredSubscriptions();
        std::string topic = concatTopic(host, port, tableName, actionName);
        {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            if (hasTopic(topic) || inFlightSubscribes_.count(topic) || inFlightUnsubscribes_.count(topic)) {
                throw std::runtime_error("subscription " + topic + " already exists");
            }
            inFlightSubscribes_.insert(topic);
        }
        auto dropInFlight = [&]() {
            ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
            inFlightSubscribes_.erase(topic);
        };
        PyObject *callbackPtr = handler.ptr();
        ddb::EventMessageHandler ddbHanlder = [callbackPtr, this](const std::string &name, const std::vector<ddb::ConstantSP> &attributes) {
            // handle GIL
            py::gil_scoped_acquire acquire;
            py::object callback = py::reinterpret_borrow<py::object>(callbackPtr);
            ddb::SmartPointer<PyEventScheme> pyScheme = this->schemeMap_[name];
            callback(pyScheme->createEvent(attributes));
        };
        try {
            ddb::ThreadSP thread;
            {
                TRY
                py::gil_scoped_release release;
                thread = client_->subscribe(host, port, ddbHanlder, tableName, actionName, offset, resub, userName, passWord);
                CATCH_EXCEPTION("<Exception> in subscribe: ")
            }
            std::vector<ddb::ThreadSP> threads;
            threads.push_back(thread);
            {
                ddb::LockGuard<ddb::Mutex> lockGuard(&mutex_);
                inFlightSubscribes_.erase(topic);
                topicThread_[topic] = threads;
                keepHandler(topic, std::move(handler));
            }
        } catch (...) {
            dropInFlight();
            throw;
        }
        {
            py::gil_scoped_release release;
            client_->completeInitialConnect(topic);
        }
    }
    py::dict getSubscriptionStatus(const std::string &host, int port, const std::string &tableName, const std::string &actionName) {
        return getSubscriptionStatusImpl(client_, host, port, tableName, actionName);
    }
    py::dict getSubscriptionStatuses() {
        return getSubscriptionStatusesImpl(client_);
    }
    void unsubscribe(
        const std::string &host,
        const int &port,
        const std::string &tableName,
        const std::string &actionName) {
        unsubscribeImpl(host, port, tableName, actionName, [this](std::string host_, int port_, std::string tableName_, std::string actionName_) {
            this->client_->unsubscribe(host_, port_, tableName_, actionName_);
        });
    }
private:
    std::map<std::string, ddb::SmartPointer<PyEventScheme>> schemeMap_;
    ddb::SmartPointer<ddb::EventClient> client_;
};


std::shared_ptr<dolphindb::Logger> dolphindb::DLogger::defaultLogger_ = std::make_shared<dolphindb::Logger>();


py::object hashBucket(const py::object& obj, int nBucket) {
    auto c = Converter::toDolphinDB(obj);
    const static auto errMsg = "Key must be integer, date/time, or string.";
    auto dt = c->getType();
    auto cat = ddb::Util::getCategory(dt);
    if (cat != ddb::INTEGRAL && cat != ddb::TEMPORAL && dt != ddb::DT_STRING) {
        throw std::runtime_error(errMsg);
    }

    if(c->isVector()) {
        int n = c->size();
        py::array h(py::dtype("int32"), n, {});
        c->getHash(0, n, nBucket, (int*)h.mutable_data());
        return h;
    } else {
        int h = c->getHash(nBucket);
        return py::int_(h);
    }
}


PYBIND11_MODULE(_dolphindbcpp, m) {
    m.doc() = R"pbdoc(_dolphindbcpp: this is a C++ boosted DolphinDB Python API)pbdoc";
    m.def("init", &ddbinit);
    m.def("setArrowUploadType", &applyArrowUploadTypeHints, py::arg("table"), py::arg("ddb_type"));

    m.def("_util_hash_bucket", &hashBucket);

    py::enum_<dolphindb::Logger::Level>(m, "Level")
        .value("DEBUG", dolphindb::Logger::LevelDebug)
        .value("INFO", dolphindb::Logger::LevelInfo)
        .value("WARNING", dolphindb::Logger::LevelWarn)
        .value("ERROR", dolphindb::Logger::LevelError)
        .export_values();

    py::class_<dolphindb::LogMessage>(m, "LogMessage")
        .def(py::init<dolphindb::Logger::Level, const std::string &>())
        .def_readwrite("level", &dolphindb::LogMessage::level_)
        .def_readwrite("log", &dolphindb::LogMessage::msg_);

    py::class_<dolphindb::custom_sink, std::shared_ptr<dolphindb::custom_sink>, dolphindb::py_custom_sink>(m, "Sink")
        .def(py::init<const std::string &>())
        .def("handle", &dolphindb::custom_sink::handle)
        .def("flush", &dolphindb::custom_sink::pyflush)
        .def("__str__", &dolphindb::custom_sink::print)
        .def_property_readonly("name", &dolphindb::custom_sink::get_identifier);

    py::class_<dolphindb::Logger, std::shared_ptr<dolphindb::Logger>>(m, "Logger")
        .def("enable_stdout_sink", [](dolphindb::Logger& self) {
            self.setStdoutFlag(true);
        })
        .def("disable_stdout_sink", [](dolphindb::Logger& self) {
            self.setStdoutFlag(false);
        })
        .def("enable_file_sink", &dolphindb::Logger::setFilePath)
        .def("disable_file_sink", [](dolphindb::Logger& self) {
            self.setFilePath("");
        })
        .def("add_sink", &dolphindb::Logger::addSink)
        .def("remove_sink", &dolphindb::Logger::removeSink)
        .def("list_sinks", &dolphindb::Logger::listSinks)
        .def_property(
            "min_level",
            [](dolphindb::Logger& self) {
                return self.GetMinLevel();
            },
            [](dolphindb::Logger& self, dolphindb::Logger::Level level) {
                self.SetMinLevel(level);
            }
        );

    m.add_object("default_logger", py::cast(dolphindb::DLogger::defaultLogger_));

    py::class_<ddb::AuthState, std::shared_ptr<ddb::AuthState>>(m, "_AuthState")
        .def_static("create_ticket", &ddb::AuthState::createTicket, py::arg("ticket"))
        .def_static(
            "create_oauth",
            [](const std::string &accessToken, const std::string &tokenType, int expiresIn,
               py::object tokenProvider, int refreshMarginSeconds) {
                std::function<ddb::OAuthTokenInfo()> provider;
                if (!tokenProvider.is_none()) {
                    if (!PyCallable_Check(tokenProvider.ptr())) {
                        throw py::type_error("token_provider must be callable.");
                    }
                    SafePyCallback cb(std::move(tokenProvider), tokenType, expiresIn);
                    provider = [cb = std::move(cb)]() mutable { return cb(); };
                }
                return ddb::AuthState::createOAuth(accessToken, tokenType, expiresIn, std::move(provider), refreshMarginSeconds);
            },
            py::arg("access_token"),
            py::arg("token_type"),
            py::arg("expires_in"),
            py::arg("token_provider") = py::none(),
            py::arg("refresh_margin_seconds") = 60
        );

    py::class_<DBConnectionPoolImpl>(m, "dbConnectionPoolImpl")
        .def(py::init<const std::string &, int, int, const std::string &, const std::string &, bool, bool, bool, bool,
                      int, int, bool, int, int, bool, int, std::shared_ptr<ddb::AuthState>, bool>(),
             py::arg("hostName"), py::arg("port"), py::arg("threadNum"),
             py::arg("userId"), py::arg("password"), py::arg("loadBalance"),
             py::arg("highAvailability"), py::arg("compress"), py::arg("reConnect"),
             py::arg("parser"), py::arg("protocol"), py::arg("show_output"),
             py::arg("sqlStd"), py::arg("tryReconnectNums"), py::arg("usePublicName"),
             py::arg("netTimeout") = 3000,
             py::arg("auth") = nullptr,
             py::arg("enableSSL") = false,
             py::call_guard<py::gil_scoped_release>())
        .def("run", &DBConnectionPoolImpl::run,
            py::arg("script"),
            py::arg("taskId"),
            py::kw_only(),
            py::arg("clearMemory") = py::none(),
            py::arg("pickleTableToList") = py::none(),
            py::arg("priority") = py::none(),
            py::arg("parallelism") = py::none(),
            py::arg("disableDecimal") = py::none(),
            py::arg("compress") = py::none()
        )
        .def("isFinished",(bool(DBConnectionPoolImpl::*)(int)) & DBConnectionPoolImpl::isFinished, py::arg("taskId"))
        .def("getData",(py::object(DBConnectionPoolImpl::*)(int)) & DBConnectionPoolImpl::getData, py::arg("taskId"))
        .def("shutDown", &DBConnectionPoolImpl::shutDown, py::arg("abort_in_flight") = false)
        .def("isWorkerThread", &DBConnectionPoolImpl::isWorkerThread)
        .def("isInCallback", &DBConnectionPoolImpl::isInCallback)
        .def("getSessionId",&DBConnectionPoolImpl::getSessionId);

    py::class_<PyDBConnection>(m, "sessionimpl")
        .def(py::init<bool, bool, int, bool, int, int, bool, int>())
        .def("connect", &PyDBConnection::connect, py::arg("config"), py::arg("auth") = nullptr,
             py::arg("connect_gen") = py::none())
        .def("capture_connect_generation", &PyDBConnection::capture_connect_generation)
        .def("login", &PyDBConnection::login)
        .def("close", &PyDBConnection::close)
        .def("run", &PyDBConnection::run, py::arg("script"), py::kw_only(), py::arg("clearMemory") = py::none(),
             py::arg("pickleTableToList") = py::none(), py::arg("priority") = py::none(),
             py::arg("parallelism") = py::none(), py::arg("disableDecimal") = py::none(),
             py::arg("withTableSchema") = py::none(), py::arg("arrayVectorToColumns") = false,
             py::arg("compress") = py::none())
        .def("exec", &PyDBConnection::exec, py::arg("script"), py::kw_only(), py::arg("clearMemory") = py::none(),
             py::arg("pickleTableToList") = py::none(), py::arg("priority") = py::none(),
             py::arg("parallelism") = py::none(), py::arg("disableDecimal") = py::none(),
             py::arg("withTableSchema") = py::none(), py::arg("arrayVectorToColumns") = false,
             py::arg("compress") = py::none())
        .def("call", &PyDBConnection::call, py::arg("script"), py::kw_only(), py::arg("clearMemory") = py::none(),
             py::arg("pickleTableToList") = py::none(), py::arg("priority") = py::none(),
             py::arg("parallelism") = py::none(), py::arg("disableDecimal") = py::none(),
             py::arg("withTableSchema") = py::none(), py::arg("arrayVectorToColumns") = false,
             py::arg("compress") = py::none())
        .def("runBlock", &PyDBConnection::runBlock, py::arg("script"), py::kw_only(),
             py::arg("clearMemory") = py::none(), py::arg("fetchSize") = py::none(), py::arg("priority") = py::none(),
             py::arg("parallelism") = py::none(), py::arg("compress") = py::none())
        .def("upload", &PyDBConnection::upload)
        // .def_static("disableJobCancellation", &SessionImpl::disableJobCancellation)
        .def_static("enableJobCancellation", &PyDBConnection::enableJobCancellation)
        .def_property_readonly("msg_logger", &PyDBConnection::getMsgLogger)
        .def_property_readonly("session_id", &PyDBConnection::get_session_id)
        .def_property_readonly("host", &PyDBConnection::get_host_name)
        .def_property_readonly("port", &PyDBConnection::get_port)
        // .def_property_readonly("userid", &PyDBConnection::get_user_id)
        // .def_property_readonly("passwd", &PyDBConnection::get_password)
        .def_property_readonly("is_alive", &PyDBConnection::is_alive)
        .def_property_readonly("is_closed", &PyDBConnection::is_closed)
        .def_property("startup", &PyDBConnection::get_startup, &PyDBConnection::set_startup);

    py::class_<PyStreamDeserializer>(m, "streamDeserializer")
        .def(py::init<py::dict, py::object>());

    py::class_<BlockReader>(m, "blockReader")
        .def(py::init<ddb::BlockReaderSP>())
        .def("read", (py::object(BlockReader::*)()) &BlockReader::read)
        .def("skipAll", &BlockReader::skipAll)
        .def("hasNext", (py::bool_(BlockReader::*)())&BlockReader::hasNext);

    py::class_<PartitionedTableAppender>(m, "partitionedTableAppender")
        .def(py::init<const std::string &,const std::string &,const std::string &,DBConnectionPoolImpl&>(),
             py::call_guard<py::gil_scoped_release>())
        .def("append", &PartitionedTableAppender::append);

    py::class_<AutoFitTableAppender>(m, "autoFitTableAppender")
        .def(py::init<const std::string &, const std::string&, PyDBConnection&>(),
             py::call_guard<py::gil_scoped_release>())
        .def("append", &AutoFitTableAppender::append);

    py::class_<AutoFitTableUpsert>(m, "autoFitTableUpsert")
        .def(py::init<const std::string &, const std::string&, PyDBConnection&,bool,const py::list &,const py::list &>())
        .def("upsert", &AutoFitTableUpsert::upsert);

    py::class_<BatchTableWriter>(m, "batchTableWriter")
        .def(py::init<const std::string &,int,const std::string &,const std::string &,bool>())
        .def("addTable", &BatchTableWriter::addTable)
        .def("getStatus", &BatchTableWriter::getStatus)
        .def("getAllStatus", &BatchTableWriter::getAllStatus)
        .def("getUnwrittenData", &BatchTableWriter::getUnwrittenData)
        .def("removeTable", &BatchTableWriter::removeTable)
        .def("insert", &BatchTableWriter::insert);

    py::class_<MultithreadedTableWriter>(m, "multithreadedTableWriter")
        .def(py::init<const std::string &, int, const std::string &, const std::string &,const std::string &, const std::string &,
                bool, bool,const py::list &,int, float,int, const std::string&,const py::list &,
                const string &, const py::list &, bool, bool, int, bool>())
        .def("getStatus", &MultithreadedTableWriter::getStatus)
        .def("getUnwrittenData", &MultithreadedTableWriter::getUnwrittenData)
        .def("insert", &MultithreadedTableWriter::insert)
        .def("insertUnwrittenData", &MultithreadedTableWriter::insertUnwrittenData)
        .def("waitForThreadCompletion", &MultithreadedTableWriter::waitForThreadCompletion);

    py::class_<ddb::InputStreamWrapper>(m, "InputStreamWrapper")
        .def(py::init<>())
        .def_property_readonly("closed", &ddb::InputStreamWrapper::closed)
        .def("read", &ddb::InputStreamWrapper::read);

    py::class_<ddb::OutputStreamWrapper>(m, "OutputStreamWrapper")
        .def(py::init<>())
        .def_property_readonly("closed", &ddb::OutputStreamWrapper::closed)
        .def("writable", &ddb::OutputStreamWrapper::writable)
        .def("write", &ddb::OutputStreamWrapper::write)
        .def("flush", &ddb::OutputStreamWrapper::flush)
        .def("close", &ddb::OutputStreamWrapper::close);

    py::class_<ddb::TableChecker>(m, "TableChecker")
        .def(py::init<const py::dict &>());

    py::class_<PyEventSender>(m, "EventSender")
        .def(py::init<PyDBConnection&, const std::string&, const py::list&, const std::vector<std::string>&, const std::vector<std::string>&>())
        .def("sendEvent", &PyEventSender::sendEvent);

    py::enum_<ddb::SubscribeState>(m, "SubscribeState")
        .value("Connected", ddb::SubscribeState::Connected)
        .value("Disconnected", ddb::SubscribeState::Disconnected)
        .value("Resubscribing", ddb::SubscribeState::Resubscribing)
        .value("ResubscribeFailed", ddb::SubscribeState::ResubscribeFailed)
        .export_values();

    py::class_<PyEventClient>(m, "EventClient")
        .def(py::init<const py::list &, const std::vector<std::string> &, const std::vector<std::string> &, const py::object &>(),
             py::arg("eventSchema"), py::arg("eventTimeFields"), py::arg("commonFields"), py::arg("callback") = py::none())
        .def("subscribe", &PyEventClient::subscribe)
        .def("unsubscribe", &PyEventClient::unsubscribe)
        .def("getSubscriptionTopics", &PyEventClient::getSubscriptionTopics)
        .def("getSubscriptionStatus", &PyEventClient::getSubscriptionStatus)
        .def("getSubscriptionStatuses", &PyEventClient::getSubscriptionStatuses);

    py::class_<PyThreadedClient>(m, "ThreadedClient")
        .def(py::init<py::dict>())
        .def("subscribe", &PyThreadedClient::subscribe)
        .def("unsubscribe", &PyThreadedClient::unsubscribe)
        .def("getSubscriptionTopics", &PyThreadedClient::getSubscriptionTopics)
        .def("getSubscriptionStatus", &PyThreadedClient::getSubscriptionStatus)
        .def("getSubscriptionStatuses", &PyThreadedClient::getSubscriptionStatuses);

    py::class_<PyThreadPooledClient>(m, "ThreadPooledClient")
        .def(py::init<py::dict>())
        .def("subscribe", &PyThreadPooledClient::subscribe)
        .def("unsubscribe", &PyThreadPooledClient::unsubscribe)
        .def("getSubscriptionTopics", &PyThreadPooledClient::getSubscriptionTopics)
        .def("getSubscriptionStatus", &PyThreadPooledClient::getSubscriptionStatus)
        .def("getSubscriptionStatuses", &PyThreadPooledClient::getSubscriptionStatuses);

#ifdef VERSION_INFO
    m.attr("__version__") = VERSION_INFO;
#else
    m.attr("__version__") = "dev";
#endif

    pybind_dolphindb::Init_Module_Exception(m);
    pybind_dolphindb::Init_Module_IO(m);
}
