# kafka-corosio

A header-only C++20 Kafka client built on [capy](https://github.com/cppalliance/capy) and
[corosio](https://github.com/cppalliance/corosio), using coroutines.

Status: proof of concept. It connects to one broker, runs the ApiVersions v2 handshake and
sends Metadata v8. It is tested against capy/corosio test streams, local TCP and a real Kafka
4.4.0 broker. The design and its reasons are in [docs/poc-design.md](docs/poc-design.md).

```cpp
namespace kc = kafka_corosio;

// namespace capy = kc::capy; namespace corosio = kc::corosio;
// A coroutine takes no reference parameters, so the io_context is passed by pointer.
capy::task<> list_topics(corosio::io_context* ioc)
{
    auto [ec, conn] = co_await corosio::timeout(kc::connect(*ioc, "localhost", 9092), 10s);
    if (ec) { /* resolve, connect or handshake failed */ co_return; }
    auto [mec, md] = co_await corosio::timeout(conn.metadata(), 10s);   // all topics
    for (auto const& t : md.topics) { /* t.name, t.partitions.size(), t.error */ }
}
```

The full program is `example/list_topics.cpp`.

## Requirements

- CMake 3.28+, Ninja
- A C++20 compiler (capy needs Clang 17+, GCC 13+ or MSVC 14.44+)
- Boost headers, for Boost.Test only. The library itself depends on capy and corosio alone.
- Optional: `clang-tidy` and `clang-format`. On macOS, Homebrew's `llvm` is found even though
  it is not on `PATH`.
- Optional: `cmake-format` and `cmake-lint`, from [cmakelang](https://github.com/cheshirekow/cmake_format)
  0.6.13. It does not run on Python 3.15, so install it on an older Python:
  `uv tool install --python 3.13 --with pyyaml cmakelang==0.6.13`. Both read `.cmake-format.yaml`.

capy and corosio are fetched at configure time and pinned to a `develop` commit in
`cmake/Dependencies.cmake`, because neither has release tags yet. Both are **compiled**
libraries: "header-only" describes this project's own code.

## Build and test

Each preset configures, builds and runs the tests in `build/<preset>`:

```sh
cmake --workflow --preset debug     # Debug, warnings as errors
cmake --workflow --preset release   # RelWithDebInfo
cmake --workflow --preset asan      # AddressSanitizer
cmake --workflow --preset ubsan     # UndefinedBehaviorSanitizer (UB is fatal)
cmake --workflow --preset tsan      # ThreadSanitizer
cmake --workflow --preset tidy      # Debug + clang-tidy on our sources, findings are errors
```

The sanitizer flags apply to the whole build, capy and corosio included.

The suite has four test programs:

| Program                           | What it tests                                                  |
|-----------------------------------|----------------------------------------------------------------|
| `kafka_corosio_wire_tests`        | the Kafka codec, built without capy/corosio                    |
| `kafka_corosio_golden_tests`      | bytes written by hand from the Kafka protocol guide            |
| `kafka_corosio_tests`             | the connection over capy test streams and local TCP            |
| `kafka_corosio_integration_tests` | a real broker; each case is skipped unless `KAFKA_COROSIO_BROKER` is set |

Against a real broker (Docker):

```sh
docker run -d --name kafka-poc -p 127.0.0.1:9092:9092 apache/kafka:4.4.0
KAFKA_COROSIO_BROKER=127.0.0.1:9092 ctest --test-dir build/debug -L integration --output-on-failure
build/debug/example/kafka_corosio_list_topics 127.0.0.1 9092
docker rm -f kafka-poc
```

Formatting and linting:

```sh
cmake --build build/debug --target format         # rewrite
cmake --build build/debug --target format-check   # check only
cmake --build build/debug --target lint-cmake     # cmake-lint on the CMake files
```

`format` and `format-check` run clang-format on the C++ sources and cmake-format on the CMake
files, whichever are installed. `format-cxx`, `format-cmake` and their `-check` variants run one
tool alone.

For clangd (and editors that use it, such as Neovim or VS Code), run `cmake --preset debug` once.
`.clangd` points clangd at `build/debug/compile_commands.json`, which holds our sources only, not
capy's or corosio's. It also silences the `impl/` headers, which cannot compile on their own.

## Options

| Option                             | Default        | Meaning                                                |
|------------------------------------|----------------|--------------------------------------------------------|
| `KAFKA_COROSIO_BUILD_TESTS`        | ON (top level) | Build the Boost.Test suite                             |
| `KAFKA_COROSIO_BUILD_EXAMPLES`     | ON (top level) | Build `example/list_topics.cpp`                        |
| `KAFKA_COROSIO_WARNINGS_AS_ERRORS` | OFF            | `-Werror` on our targets (ON in every preset)          |
| `KAFKA_COROSIO_CLANG_TIDY`         | OFF            | Run clang-tidy while compiling our targets             |
| `KAFKA_COROSIO_SANITIZERS`         | empty          | List of `address`, `undefined`, `thread`. `address;undefined` combines them |

## Use from another project

```cmake
add_subdirectory(kafka-corosio)   # or FetchContent
target_link_libraries(my_app PRIVATE kafka_corosio::kafka_corosio)
```

```cpp
#include <kafka_corosio/kafka_corosio.hpp>
```

## Layout

Only `.hpp` files. A header `X.hpp` holds declarations and docs. Its bodies are in
`impl/X.hpp`, which `X.hpp` includes on its last line. Every non-template function is
`inline`. Code in `detail/` and `kafka_corosio::detail` is internal and may change at any time.

```
include/kafka_corosio/
  kafka_corosio.hpp          umbrella header: the public headers below
  connection.hpp             connection, connect()                 (capy + corosio)
  error.hpp                  error, broker_error                   (std only)
  messages.hpp               request and response structs          (std only)
  options.hpp                connection_options                    (std only)
  version.hpp                version constants
  impl/                      bodies of the public headers
  detail/config.hpp          the capy and corosio namespace aliases
  detail/wire/               Kafka codec: std only, never capy or corosio
example/list_topics.cpp      connect, then list the brokers and topics
docs/poc-design.md           design, research, decisions, status
cmake/Dependencies.cmake     capy + corosio (FetchContent, pinned)
cmake/Sanitizers.cmake       global sanitizer flags
cmake/Tooling.cmake          warnings, clang-tidy, format and lint targets
.cmake-format.yaml           cmake-format and cmake-lint settings
.clangd                      clangd: compile database, impl/ diagnostics
test/main.cpp                Boost.Test runner (header-only variant)
test/smoke_test.cpp          proves the stack links and runs
test/wire_test.cpp           codec tests
test/golden_test.cpp         golden bytes from the Kafka guide
test/connection_test.cpp     connection tests
test/integration_test.cpp    real-broker tests
```

The CMake target `kafka_corosio_wire` (internal) has the include path but no capy/corosio. The
codec tests link it alone, so an include of capy or corosio in `detail/wire/` fails to compile.
