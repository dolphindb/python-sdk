#include "AsyncWorker.h"
#include "DolphinDB.h"
#include "ScalarImp.h"

namespace dolphindb {
void AsyncWorker::run() {
    while(true) {
        if(pool_.isShutDown()){
            conn_->close();
            latch_->countDown();
            break;
        }
        Task task;
        ConstantSP result = new Void();
        py::object pyResult;
        bool errorFlag = false;
        if (!queue_->blockingPop(task, 1000))
            continue;
        if (task.script.empty())
            continue;
        while(true) {
            try {
                if(task.isPyTask){
                    py::gil_scoped_acquire gil;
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
            catch(std::exception & ex){
                errorFlag = true;
                LOG_ERR("Async task worker come across exception :", ex.what());
                taskStatus_.setResult(task.identity, TaskStatusMgmt::Result(TaskStatusMgmt::ERRORED, Constant::void_, py::none(), ex.what()));
                break;
            }
        }
        if(!errorFlag) {
            if (task.isPyTask) {
                py::gil_scoped_acquire gil;
                taskStatus_.setResult(task.identity, TaskStatusMgmt::Result(TaskStatusMgmt::FINISHED, result, pyResult));
                pyResult = py::none();
            }
            else {
                taskStatus_.setResult(task.identity, TaskStatusMgmt::Result(TaskStatusMgmt::FINISHED, result, pyResult));
            }
        }
    }
}
}
