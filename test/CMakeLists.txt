# Boost.Test in its header-only form: main.cpp compiles the framework itself,
# so the runner gets the same sanitizer flags as everything else and no prebuilt
# Boost library has to be linked. Boost is a test-only dependency: the library
# itself uses capy/corosio only.
find_package(Boost CONFIG REQUIRED)

# One test executable. Every one compiles main.cpp (the Boost.Test runner).
function(kafka_corosio_add_test_executable name library)
    add_executable(${name} main.cpp ${ARGN})
    target_link_libraries(${name} PRIVATE ${library} Boost::headers)
    kafka_corosio_target_defaults(${name})
    add_test(NAME ${name} COMMAND ${name} --report_level=short --log_level=test_suite)
endfunction()

# The codec, built against kafka_corosio_wire only: no capy, no corosio.
# If a detail/wire/ header includes capy or corosio, this fails to compile.
kafka_corosio_add_test_executable(kafka_corosio_wire_tests kafka_corosio_wire wire_test.cpp)

# Golden bytes written from the Kafka protocol guide, independently of the
# encoder. Also built without capy and corosio.
kafka_corosio_add_test_executable(kafka_corosio_golden_tests kafka_corosio_wire golden_test.cpp)

# The connection over capy test streams, and the smoke test.
kafka_corosio_add_test_executable(
    kafka_corosio_tests kafka_corosio::kafka_corosio smoke_test.cpp connection_test.cpp)

# A real broker. Each test is skipped unless KAFKA_COROSIO_BROKER is set
# (host:port), for example:
#   KAFKA_COROSIO_BROKER=127.0.0.1:9092 ctest --test-dir build/debug -L integration
kafka_corosio_add_test_executable(
    kafka_corosio_integration_tests kafka_corosio::kafka_corosio integration_test.cpp)
set_tests_properties(kafka_corosio_integration_tests PROPERTIES LABELS integration)
