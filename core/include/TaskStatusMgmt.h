#pragma once

#include "Constant.h"
#include "Concurrent.h"
#include "pybind11/pybind11.h"

namespace py = pybind11;

namespace dolphindb {

class EXPORT_DECL TaskStatusMgmt{
public:
    enum TASK_STAGE{WAITING, FINISHED, ERRORED};
    struct Result{
        Result(TASK_STAGE s = WAITING, const ConstantSP c = Constant::void_, const string &msg = "", bool authErr = false)
            : stage(s), result(c), pyResult(), errMsg(msg), isAuthError(authErr){}
        Result(TASK_STAGE s, const ConstantSP c, py::object pc, const string &msg = "", bool authErr = false)
            : stage(s), result(c), pyResult(std::move(pc)), errMsg(msg), isAuthError(authErr){}
        TASK_STAGE stage;
        ConstantSP result;
        py::object pyResult;
        string errMsg;
        bool isAuthError;
    };

    ~TaskStatusMgmt();
    bool isFinished(int identity);
    ConstantSP getData(int identity);
    py::object getPyData(int identity);
    void setResult(int identity, Result);
    void failAllWaiting(const string &errMsg);
private:
    Mutex mutex_;
    std::unordered_map<int, Result> results;
};

}