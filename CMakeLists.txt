cmake_minimum_required(VERSION 3.28)

project(
    kafka_corosio
    VERSION 0.1.0
    DESCRIPTION "Header-only Kafka client on capy/corosio"
    LANGUAGES CXX)

option(KAFKA_COROSIO_BUILD_TESTS "Build the Boost.Test suite" ${PROJECT_IS_TOP_LEVEL})
option(KAFKA_COROSIO_BUILD_EXAMPLES "Build the examples" ${PROJECT_IS_TOP_LEVEL})
option(KAFKA_COROSIO_WARNINGS_AS_ERRORS "Treat compiler warnings as errors in our own targets" OFF)
option(KAFKA_COROSIO_CLANG_TIDY "Run clang-tidy while compiling our own targets" OFF)
set(KAFKA_COROSIO_SANITIZERS
    ""
    CACHE STRING
          "Sanitizers for the whole build, capy/corosio included: address, undefined, thread (list)"
)

if(PROJECT_IS_TOP_LEVEL)
    set(CMAKE_CXX_STANDARD 20)
    set(CMAKE_CXX_STANDARD_REQUIRED ON)
    set(CMAKE_CXX_EXTENSIONS OFF)
    set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
endif()

list(APPEND CMAKE_MODULE_PATH "${PROJECT_SOURCE_DIR}/cmake")

# Order matters: sanitizer flags are global and must be set before the
# dependencies are added, so capy/corosio get instrumented too.
include(Sanitizers)
include(Dependencies)
include(Tooling)

# Internal: the include path without capy/corosio. The codec tests build
# against this target alone, so a capy/corosio include in detail/wire/ fails
# to compile.
add_library(kafka_corosio_wire INTERFACE)
target_include_directories(
    kafka_corosio_wire INTERFACE $<BUILD_INTERFACE:${PROJECT_SOURCE_DIR}/include>)
target_compile_features(kafka_corosio_wire INTERFACE cxx_std_20)

# The library: header-only on our side, built on the compiled capy/corosio.
add_library(kafka_corosio INTERFACE)
add_library(kafka_corosio::kafka_corosio ALIAS kafka_corosio)
target_link_libraries(kafka_corosio INTERFACE kafka_corosio_wire Boost::corosio Boost::capy)

if(KAFKA_COROSIO_BUILD_TESTS)
    enable_testing()
    add_subdirectory(test)
endif()

if(KAFKA_COROSIO_BUILD_EXAMPLES)
    add_subdirectory(example)
endif()
