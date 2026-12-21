#include "TypeException.h"

namespace pybind_dolphindb {

void Init_Module_Exception(py::module &m) {

    py::register_exception<BindException>(m, "BindError", PyExc_RuntimeError);

    py::register_exception<ConversionException>(m, "ConversionError", m.attr("BindError").ptr());

    py::register_exception<dolphindb::AuthenticationException>(m, "AuthenticationError", PyExc_RuntimeError);

}



} // namespace pybind_dolphindb