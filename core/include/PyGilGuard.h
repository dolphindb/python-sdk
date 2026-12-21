#pragma once

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <thread>
#include <vector>

#include "pybind11/pybind11.h"

namespace py = pybind11;

namespace dolphindb {

inline bool isPyFinalizing() {
#if PY_VERSION_HEX >= 0x030D0000
    return Py_IsFinalizing() != 0;
#else
    return _Py_IsFinalizing() != 0;
#endif
}

inline bool isPythonAlive() {
    return Py_IsInitialized() != 0 && !isPyFinalizing();
}

// Release the GIL only when Python is alive and the current thread holds it;
// restore on destruction only when Python is still alive (never during finalization).
class ConditionalGilRelease {
public:
    ConditionalGilRelease() {
        if (isPythonAlive() && PyGILState_Check()) {
            state_ = PyEval_SaveThread();
        }
    }

    ~ConditionalGilRelease() {
        if (state_ == nullptr) {
            return;
        }
        if (isPythonAlive()) {
            PyEval_RestoreThread(state_);
            return;
        }
        // Python is finalizing or already finalized, and this thread released the
        // GIL inside a Python-driven native call, so control would return into
        // pybind11/CPython code after this frame. Restoring the GIL now either
        // force-unwinds the thread through noexcept frames (before 3.14, aborting
        // the process) or blocks it inside PyEval_RestoreThread (3.14+), while
        // returning without the GIL runs Python code with no thread state and
        // crashes the interpreter. Only threads that the runtime no longer waits
        // for can observe this state: Py_FinalizeEx sets the finalizing flag
        // (which isPythonAlive() reads) only after joining non-daemon threads and
        // running exit funcs, so any thread still needed for a clean shutdown is
        // guaranteed to take the restore path above. Park the thread instead;
        // process exit reaps it together with the remaining daemon threads.
        for (;;) {
            std::this_thread::sleep_for(std::chrono::hours(24));
        }
    }

    ConditionalGilRelease(const ConditionalGilRelease &) = delete;
    ConditionalGilRelease &operator=(const ConditionalGilRelease &) = delete;

private:
    PyThreadState *state_ = nullptr;
};

inline void releasePyObjectSafely(py::object &obj) {
    if (obj.ptr() == nullptr) {
        return;
    }
    if (!isPythonAlive()) {
        obj.release();
        return;
    }
    if (PyGILState_Check()) {
        obj = py::object();
    } else {
        py::gil_scoped_acquire gil;
        obj = py::object();
    }
}

std::vector<const void *> &activeAuthCallbackStates();

inline bool isInAuthCallbackFor(const void *statePtr) {
    if (statePtr == nullptr) {
        return false;
    }
    const auto &states = activeAuthCallbackStates();
    return std::find(states.begin(), states.end(), statePtr) != states.end();
}

class ActiveAuthCallbackGuard {
public:
    explicit ActiveAuthCallbackGuard(const void *statePtr) : statePtr_(statePtr) {
        activeAuthCallbackStates().push_back(statePtr);
    }

    ~ActiveAuthCallbackGuard() {
        auto &states = activeAuthCallbackStates();
        for (size_t i = states.size(); i > 0; --i) {
            if (states[i - 1] == statePtr_) {
                states.erase(states.begin() + static_cast<std::ptrdiff_t>(i - 1));
                break;
            }
        }
    }

    ActiveAuthCallbackGuard(const ActiveAuthCallbackGuard &) = delete;
    ActiveAuthCallbackGuard &operator=(const ActiveAuthCallbackGuard &) = delete;

private:
    const void *statePtr_;
};

}  // namespace dolphindb
