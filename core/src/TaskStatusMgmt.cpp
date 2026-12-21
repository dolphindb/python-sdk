#include "TaskStatusMgmt.h"
#include "PyGilGuard.h"

namespace dolphindb {

namespace {

[[noreturn]] void throwTaskError(int identity, const TaskStatusMgmt::Result &res) {
    std::string msg = "Task [" + std::to_string(identity) + "] come across exception : " + res.errMsg;
    if (res.isAuthError) {
        throw AuthenticationException(msg);
    }
    throw RuntimeException(msg);
}

} // namespace

TaskStatusMgmt::~TaskStatusMgmt() {
    std::vector<py::object> leftover;
    {
        LockGuard<Mutex> guard(&mutex_);
        leftover.reserve(results.size());
        for (auto &entry : results) {
            if (entry.second.pyResult.ptr() != nullptr) {
                leftover.push_back(std::move(entry.second.pyResult));
            }
        }
        results.clear();
    }
    for (auto &obj : leftover) {
        releasePyObjectSafely(obj);
    }
}

bool TaskStatusMgmt::isFinished(int identity){
    LockGuard<Mutex> guard(&mutex_);
    auto it = results.find(identity);
    if(it == results.end())
        throw RuntimeException("Task [" + std::to_string(identity) + "] does not exist.");
    if(it->second.stage == ERRORED) {
        throwTaskError(identity, it->second);
    }
    return it->second.stage == FINISHED;
}

void TaskStatusMgmt::setResult(int identity, Result r){
    py::object oldPyResult;
    {
        LockGuard<Mutex> guard(&mutex_);
        auto it = results.find(identity);
        if (it != results.end()) {
            oldPyResult = std::move(it->second.pyResult);
            it->second = std::move(r);
        } else {
            results.emplace(identity, std::move(r));
        }
    }
    releasePyObjectSafely(oldPyResult);
}

ConstantSP TaskStatusMgmt::getData(int identity){
    LockGuard<Mutex> guard(&mutex_);
    auto it = results.find(identity);
    if(it == results.end())
        throw RuntimeException("Task [" + std::to_string(identity) + "] does not exist, the result may be fetched yet.");
    if(it->second.stage == ERRORED) {
        Result errRes = std::move(it->second);
        results.erase(it);
        throwTaskError(identity, errRes);
    }
    if(it->second.stage != FINISHED)
        return Constant::void_;
    ConstantSP re = it->second.result;
    results.erase(it);
    return re;
}

py::object TaskStatusMgmt::getPyData(int identity){
    LockGuard<Mutex> guard(&mutex_);
    auto it = results.find(identity);
    if(it == results.end())
        throw RuntimeException("Task [" + std::to_string(identity) + "] does not exist, the result may be fetched yet.");
    if(it->second.stage == ERRORED) {
        Result errRes = std::move(it->second);
        results.erase(it);
        throwTaskError(identity, errRes);
    }
    if(it->second.stage != FINISHED)
        return py::none();
    py::object re = std::move(it->second.pyResult);
    results.erase(it);
    return re.ptr() != nullptr ? re : py::none();
}

void TaskStatusMgmt::failAllWaiting(const string &errMsg){
    LockGuard<Mutex> guard(&mutex_);
    for(auto &entry : results){
        if(entry.second.stage == WAITING){
            entry.second.stage = ERRORED;
            entry.second.errMsg = errMsg;
            entry.second.isAuthError = false;
        }
    }
}

}