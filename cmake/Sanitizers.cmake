# Global sanitizer flags, from KAFKA_COROSIO_SANITIZERS.
#
# They apply to every target defined after this file is included, so the
# compiled capy/corosio libraries are instrumented as well. Instrumenting only
# our own code would leave the reactor blind to TSan and can make ASan report
# false container overflows.

if(NOT KAFKA_COROSIO_SANITIZERS)
    return()
endif()

if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang|GNU")
    message(FATAL_ERROR "KAFKA_COROSIO_SANITIZERS needs Clang or GCC")
endif()

# The loop variable is scoped to the loop (CMP0124), so it needs no prefix.
foreach(sanitizer IN LISTS KAFKA_COROSIO_SANITIZERS)
    if(NOT sanitizer MATCHES "^(address|undefined|thread)$")
        message(
            FATAL_ERROR "Unknown sanitizer '${sanitizer}' (expected address, undefined or thread)")
    endif()
endforeach()

if("thread" IN_LIST KAFKA_COROSIO_SANITIZERS AND "address" IN_LIST KAFKA_COROSIO_SANITIZERS)
    message(FATAL_ERROR "The thread and address sanitizers cannot be combined")
endif()

list(JOIN KAFKA_COROSIO_SANITIZERS "," _kc_sanitizers)
add_compile_options(-fsanitize=${_kc_sanitizers} -fno-omit-frame-pointer)
add_link_options(-fsanitize=${_kc_sanitizers})

if("undefined" IN_LIST KAFKA_COROSIO_SANITIZERS)
    # Make UB fatal so it fails the test run instead of only being printed.
    add_compile_options(-fno-sanitize-recover=undefined)
endif()

message(STATUS "kafka_corosio: sanitizers: ${_kc_sanitizers}")
