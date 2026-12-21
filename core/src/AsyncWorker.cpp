#include "AsyncWorker.h"
#include "DolphinDB.h"
#include "PyGilGuard.h"
#include "ScalarImp.h"

namespace dolphindb {
void AsyncWorker::run() {
    struct WorkerPoolGuard {
        const DBConnectionPoolImpl *prev;
        explicit WorkerPoolGuard(const DBConnectionPoolImpl *current)
            : prev(DBConnectionPoolImpl::currentWorkerPool()) {
            DBConnectionPoolImpl::currentWorkerPool() = current;
        }
        ~WorkerPoolGuard() {
            DBConnectionPoolImpl::currentWorkerPool() = prev;
        }
    } workerGuard(&pool_);

    struct WorkerExitGuard {
        SmartPointer<DBConnection>& conn;
        CountDownLatchSP& latch;
        bool counted = false;
        ~WorkerExitGuard() {
            try {
                if (!conn.isNull()) {
                    conn->close();
                }
            } catch (...) {
            }
            if (!counted && !latch.isNull()) {
                latch->countDown();
                counted = true;
            }
        }
    } exitGuard{conn_, latch_};

    while(true) {
        if(pool_.isShutDown() || !isPythonAlive()){
            break;
        }
        Task task;
        ConstantSP result = new Void();
        py::object pyResult;
        struct PyResultGuard {
            py::object &obj;
            ~PyResultGuard() { releasePyObjectSafely(obj); }
        } pyResultGuard{pyResult};
        bool errorFlag = false;
        if (!queue_->blockingPop(task, 1000))
            continue;
        if (task.script.empty())
            continue;
        while(true) {
            try {
                if(task.isPyTask){
                    if(task.isFunc){
                        pyResult = conn_->runPy(task.script, task.arguments, task.priority, task.parallelism, 0,
                                                task.clearMemory, task.requestFormat, task.pickleTableToList,
                                                task.disableDecimal, false, {}, task.compression);
                    }
                    else{
                        pyResult = conn_->runPy(task.script, task.priority, task.parallelism, 0, task.clearMemory,
                                                task.pickleTableToList, task.disableDecimal, false, {}, task.compression);
                    }
                }
                else {
                    if(task.isFunc){
                        std::vector<ConstantSP> args;
                        args.reserve(task.arguments.size());
                        for (const auto& arg : task.arguments) {
                            if (!arg.isConstant()) {
                                throw RuntimeException("Non-ConstantSP arguments are only supported for Python tasks.");
                            }
                            args.push_back(arg.constant);
                        }
                        result = conn_->run(task.script, args, task.priority, task.parallelism, 0, task.clearMemory, task.compression);
                    }
                    else{
                        result = conn_->run(task.script, task.priority, task.parallelism, 0, task.clearMemory, task.compression);
                    }
                }
                break;
            }
            catch(const AuthenticationException & ex){
                errorFlag = true;
                if (isPythonAlive()) {
                    LOG_ERR("Async task worker failed authentication for task", task.identity);
                }
                taskStatus_.setResult(task.identity, TaskStatusMgmt::Result(TaskStatusMgmt::ERRORED, Constant::void_, ex.what(), true));
                break;
            }
            catch(std::exception & ex){
                errorFlag = true;
                if (isPythonAlive() && !pool_.isShutDown()) {
                    LOG_ERR("Async task worker come across exception :", ex.what());
                }
                taskStatus_.setResult(task.identity, TaskStatusMgmt::Result(TaskStatusMgmt::ERRORED, Constant::void_, ex.what()));
                break;
            }
        }
        if(!errorFlag) {
            if (task.isPyTask) {
                if (!isPythonAlive()) {
                    releasePyObjectSafely(pyResult);
                    break;
                }
                py::gil_scoped_acquire gil;
                taskStatus_.setResult(task.identity, TaskStatusMgmt::Result(TaskStatusMgmt::FINISHED, result, std::move(pyResult)));
                pyResult = py::object();
            }
            else {
                taskStatus_.setResult(task.identity, TaskStatusMgmt::Result(TaskStatusMgmt::FINISHED, result));
            }
        }
    }
}
}
