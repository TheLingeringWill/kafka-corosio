# kafka-corosio: header-only build model and PoC API design

Revision 2 (2026-12-16):
- The PoC uses **only `.hpp` files**. Revision 1 used `.ipp` files and a `KAFKA_COROSIO_DECL` macro. Parts 1 and 2 still describe that research and the first decisions; Part 3 describes what is built.
- The PoC is **implemented and tested**, against capy/corosio test streams, local TCP and a real Kafka 4.4.0 broker. See "Status" at the end of Part 3.

## Part 1: How Boost header-only libraries are built

The research read 26 sources. Three voters checked each of 25 claims: 23 were confirmed and 2 were refuted. The sources are the boostorg repositories (develop branch) and the official docs.

### The parts

| File | What it holds | Example |
|---|---|---|
| `include/boost/<lib>/<name>.hpp` | Public declarations | `asio/io_context.hpp` |
| `impl/<name>.hpp` | Template and inline bodies. Always included. | `asio/impl/io_context.hpp` |
| `impl/<name>.ipp` | Bodies of non-template functions | `asio/impl/io_context.ipp` |
| `detail/config.hpp` | Mode macros and `BOOST_<LIB>_DECL` | `asio/detail/config.hpp` |
| `detail/` | Internal code | |
| `src.hpp` | Includes every `.ipp`, to compile them once | `beast/src.hpp` |

The exact folders differ between libraries. Two layout claims were refuted: one on how JSON splits its `.ipp` files, one on the MySQL `impl/internal/` folder. So read this table as the common pattern, not as one fixed rule.

### The trick: one macro with two meanings

```cpp
// detail/config.hpp  (same idea in Asio, Beast and MySQL)
#if defined(BOOST_LIB_SEPARATE_COMPILATION)
#  define BOOST_LIB_DECL                 // normal function: compiled once, in src.hpp
#else
#  define BOOST_LIB_HEADER_ONLY 1
#  define BOOST_LIB_DECL inline          // may be defined in every TU
#endif

// thing.hpp
class thing { public: BOOST_LIB_DECL void run(); };

#include <boost/lib/impl/thing.hpp>      // templates: always
#if defined(BOOST_LIB_HEADER_ONLY)
#  include <boost/lib/impl/thing.ipp>    // non-template bodies: header-only mode only
#endif
```

Verified findings:

1. **Header-only mode.** `DECL` expands to `inline`. C++ lets you define an `inline` function in many translation units (TUs) if every definition is the same. So each TU can include the same `.ipp` body. Votes: 3-0.
   - [Asio config.hpp](https://github.com/boostorg/asio/blob/develop/include/boost/asio/detail/config.hpp)
   - [Beast config.hpp](https://github.com/boostorg/beast/blob/develop/include/boost/beast/core/detail/config.hpp)
   - [MySQL config.hpp](https://github.com/boostorg/mysql/blob/develop/include/boost/mysql/detail/config.hpp)
   - [Asio io_context.hpp](https://github.com/boostorg/asio/blob/develop/include/boost/asio/io_context.hpp): the include pattern at the end of the file.
2. **Separate mode.** `DECL` expands to nothing. The user puts `#include <boost/<lib>/src.hpp>` in exactly one `.cpp` file. `src.hpp` does four things: it defines `BOOST_<LIB>_SOURCE`, includes `detail/config.hpp`, stops with `#error` in the wrong mode, and includes every `.ipp`. Asio's `src.hpp` includes 75 `.ipp` files. SSL has a separate `ssl/impl/src.hpp`. Votes: 3-0.
   - [Asio src.hpp](https://github.com/boostorg/asio/blob/develop/include/boost/asio/impl/src.hpp)
   - [Asio docs](https://www.boost.org/doc/libs/1_77_0/doc/html/boost_asio/using.html)
   - [Beast src.hpp](https://github.com/boostorg/beast/blob/develop/include/boost/beast/src.hpp)
   - [MySQL src.hpp](https://github.com/boostorg/mysql/blob/develop/include/boost/mysql/src.hpp)
3. **Three models exist:**
   - Asio, Beast and MySQL are header-only by default. Separate mode is opt-in.
   - Boost.JSON is the reverse: it is compiled by default. To use it header-only, you include `src.hpp` in one TU. Its `DECL` is never `inline`. See [JSON src.hpp](https://github.com/boostorg/json/blob/develop/include/boost/json/src.hpp) and the [JSON overview](https://www.boost.org/doc/libs/1_81_0/libs/json/doc/html/json/overview.html).
   - Boost.Redis always needs `src.hpp` in exactly one `.cpp`. It has no `DECL` and no mode switch, and its CMake target is `INTERFACE`. Confidence: medium. See the [Redis docs](https://www.boost.org/library/latest/redis/) and [Redis src.hpp](https://github.com/boostorg/redis/blob/develop/include/boost/redis/src.hpp).
4. **Every TU must use the same macros.** If two TUs use different modes, the program breaks the one-definition rule (ODR), and you often get no link error. MySQL stops with `#error` and asks for `target_compile_definitions` on the whole project. See [MySQL: integrating](https://www.boost.org/doc/libs/1_85_0/libs/mysql/doc/html/mysql/integrating.html) and [Beast: configuration](https://www.boost.org/doc/libs/latest/libs/beast/doc/html/beast/config/configuration_preprocessor_defin.html).
5. **Why separate mode exists: compile time.** Header-only mode compiles the `.ipp` code again in each TU. Templates compile in each TU in both modes. The research verified no measured speed-up.
6. **Export and import.** `DECL` also gives `dllexport`/`dllimport` when a `DYN_LINK` macro is set (Asio, JSON). Beast has no export branch.

### The `detail/` trick

The web research found no written Boost rule for `detail/`. The pinned corosio confirms the usual meaning: its documentation config marks `boost::corosio::detail` as "implementation-defined" (`corosio-src/doc/mrdocs.yml:33-35`).

- Code in `detail/` is internal. It has no documentation and no stability promise.
- A compiled library can hide files with a private include path. A header-only library cannot, because the compiler must see every file. So the `detail/` folder and the `detail` namespace are the only way to mark code as private.
- A folder is not always a namespace. corosio uses one flat `boost::corosio::detail` namespace at every folder depth.
- capy and corosio are compiled libraries. They have no `.ipp` files. Their `DECL` handles only export and import.

### The closest model for us

This part was not checked by the voters. One agent read a personal fork branch at commit `788912b`: [anarthal/boost-redis, feature/corosio](https://github.com/anarthal/boost-redis/tree/feature/corosio/include/boost/redis).

Boost.Redis has an experimental Corosio port (branch `feature/corosio`). It has two parts:
- `src/proto.hpp`: the protocol code, with no I/O.
- `src/corosio.hpp`: the corosio binding.

It also has three `INTERFACE` targets: protocol only (no Asio, no corosio), Asio, and corosio.

Not covered: no claim about Boost.URL survived verification. No compile-time numbers were measured.

## Part 2: What the three agents said

1. **API shape.**
   - Use one `connection` for each broker.
   - Every operation returns `capy::task<capy::results<T>>`, like `corosio::connect` and `capy::read`.
   - Report errors with `std::error_code`, not exceptions.
   - Cancellation comes from the caller's stop token.
   - Keep timeouts out of the connection.
   - Do not use `corosio::io_stream&` to get test doubles. corosio's own header says that `io_stream&` means "real kernel I/O" (`io_stream.hpp:44-49`), and the capy test stream does not derive from it.
2. **Physical layout.**
   - The PoC is header-only, but its files use the Asio layout. `DECL` is `inline` from day one, and bodies go in `impl/*.ipp`. There is no `src.hpp` yet.
   - A separate mode added later changes nothing for users.
   - Do not use the Redis model ("always compile `src.hpp`"). It breaks the README promise: link the target, include a header.
3. **Scope and critic.**
   - Implement ApiVersions and Metadata only.
   - Use the highest non-flexible versions. Then you need no varints and no tagged fields.
   - Kafka 4.0 removed old versions (KIP-896), so check the versions at connect time.
   - Write the codec without I/O and test it with byte vectors.
   - Top risk: capy and corosio change fast. The Redis port uses seven headers that do not exist in our pinned commits.

### Where they disagreed, and my decision

| Question | Options | Decision | Reason |
|---|---|---|---|
| What the connection holds | `capy::any_stream` (agent 1) or `tcp_socket` plus templates (agent 3) | `capy::any_stream` | The public class is not a template, so its bodies can live in `impl/` (and could be compiled once later). The same class works on TCP, TLS or a test stream. The cost is one indirect call for each I/O operation. |
| Namespace for the codec | public `proto` (agent 3) or `detail` (agent 2) | `detail`, in folder `detail/wire/` | A public struct cannot change later. You can move code from `detail` to public without breaking anyone, but not the other way. |
| Does `connect()` send Kafka bytes? | no (agent 1) or the ApiVersions handshake (agent 3) | The handshake | The user gets a ready connection or an error. The versions are checked once. |

## Part 3: The PoC design (as built)

### The `.hpp`-only pattern

Every header that has real code is two files:
- `X.hpp` holds the declarations and the docs. A user reads this file.
- `impl/X.hpp` holds the bodies. `X.hpp` includes it on its last line.

```cpp
// connection.hpp
namespace kafka_corosio {

class connection
{
public:
    inline capy::task<capy::results<metadata_response>> metadata(metadata_request req = {});
    // ...
};

} // namespace kafka_corosio

#include <kafka_corosio/impl/connection.hpp>   // the bodies, always
```

Rules:
1. The public API is in namespace `kafka_corosio`. Everything else is in `kafka_corosio::detail`, one flat namespace. `detail/` is the "private" marker: it has no documentation promise and may change at any time.
2. Every non-template function is `inline`, on its declaration and on its definition. This includes coroutines that return `capy::task<>`. They are not templates, so without `inline`, two translation units that include the header fail to link.
3. `impl/X.hpp` never includes `X.hpp` back. clang-tidy (`misc-header-include-cycle`) rejects the cycle. Only the end of `X.hpp` includes it.
4. Do not use anonymous namespaces or `static` free functions in headers.
5. `detail/wire/` includes only the standard library and the std-only headers (`detail/config.hpp`, `error.hpp`, `messages.hpp`). It never includes capy or corosio. The CMake target `kafka_corosio_wire` enforces this: the codec tests build without capy or corosio on the include path.
6. Coroutines take no reference parameters (clang-tidy `cppcoreguidelines-avoid-reference-coroutine-parameters`). So `connect()` is a plain function. It takes the context by reference, builds the resolver and the socket, and moves them into the coroutine `detail::connect_with`.
7. Each header includes only what it uses. Never include `<boost/capy.hpp>` or `<boost/corosio.hpp>`.
8. Do not use `operator[]` on containers or spans (clang-tidy 22, `cppcoreguidelines-pro-bounds-avoid-unchecked-container-access`). Use iterators, range-for or `.at()`.

What this layout costs: there is no separate-compilation mode. If compile time becomes a problem, split each `impl/X.hpp` in two. Templates stay in `impl/X.hpp`, and non-template bodies move to `.ipp` files behind a `src.hpp`, as Part 1 describes. User code does not change.

### Tree

```
include/kafka_corosio/
  kafka_corosio.hpp          umbrella: public headers only
  version.hpp                version constants
  error.hpp                  error, broker_error, make_error_code        std only
  options.hpp                connection_options                         std only
  messages.hpp               the request/response structs users see     std only
  connection.hpp             class connection, connect()                capy + corosio
  impl/
    error.hpp                the two error categories
    connection.hpp           connection bodies, detail::connect_with
  detail/
    config.hpp               namespace aliases kafka_corosio::capy and ::corosio
    wire/                    Kafka codec: no I/O, no capy, no corosio
      protocol.hpp           api_key, the versions sent, frame prefix, load_i32
      buffer.hpp             byte_writer, byte_reader (bounds-checked, big-endian)
      header.hpp             request header v1, response header v0, broker codes
      api_versions.hpp       ApiVersions v2: encode, decode, supports()
      metadata.hpp           Metadata v8: encode, decode
      impl/                  the bodies of buffer, header, api_versions, metadata
example/list_topics.cpp      connect, then print the brokers and the topics
test/
  wire_test.cpp              the codec (47 cases); built without capy/corosio
  golden_test.cpp            bytes written from the Kafka guide (17 cases); without capy/corosio
  connection_test.cpp        test streams and local TCP (21 cases)
  smoke_test.cpp             the original stack check (1 case)
  integration_test.cpp       a real broker (3 cases); skipped unless KAFKA_COROSIO_BROKER is set
```

### Kafka slice

| API | Key | PoC version | Request / response header | First flexible version | Range in Kafka 4.4 |
|---|---|---|---|---|---|
| ApiVersions | 18 | v2 | v1 / v0 | v3 | 0-5 |
| Metadata | 3 | v8 | v1 / v0 | v9 | 0-13 |

The wire format:
- A frame is an `int32` big-endian size, followed by that many bytes. The size does not count itself.
- Request header v1: `api_key i16, api_version i16, correlation_id i32, client_id nullable_string`.
- Response header v0: `correlation_id i32`.

Sources:
- The [Kafka 4.4 protocol guide](https://kafka.apache.org/44/design/protocol/).
- [KIP-896](https://cwiki.apache.org/confluence/display/KAFKA/KIP-896%3A+Remove+old+client+protocol+API+versions+in+Kafka+4.0).

The codec writes every field of the request v8 schema, and reads every field of the response v8 schema. Both agents that wrote codec code copied the schemas from the guide, field by field, into comments above the code. The guide agrees with `messages.hpp`; only some names differ (`partition_index` is `partition`, `leader_id` is `leader`, `replica_nodes` is `replicas`, `isr_nodes` is `isr`). The two `*_authorized_operations` fields are read and dropped.

### Public API

```cpp
namespace kafka_corosio {

struct connection_options { std::string client_id = "kafka-corosio"; std::size_t max_frame_size = 64 MiB; };

class connection
{
public:
    connection();                                                       // closed
    explicit connection(capy::any_stream stream, connection_options opts = {});
    connection(connection&&) noexcept;                                  // the source becomes closed
    connection& operator=(connection&&) noexcept;
    bool is_open() const noexcept;
    capy::task<capy::results<api_versions_response>> api_versions();
    capy::task<capy::results<metadata_response>> metadata(metadata_request req = {});
};

capy::task<capy::results<connection>>
connect(capy::execution_context& ctx, std::string host, std::uint16_t port,
        connection_options opts = {});

} // namespace kafka_corosio
```

`connection.hpp` holds the full contract. User code looks like this (see `example/list_topics.cpp`):

```cpp
auto [ec, conn] = co_await corosio::timeout(kc::connect(ioc, host, port), 10s);
auto [mec, md]  = co_await corosio::timeout(conn.metadata(), 10s);
for (auto const& t : md.topics) { /* t.name, t.partitions, t.error */ }
```

Note: `capy::run_async` accepts a task, not a `corosio::timeout(...)` awaitable. Await the timeout inside a coroutine.

### Error model

- **Errors are returned** as the `std::error_code` in `capy::results`. They are not thrown, with two exceptions: `std::bad_alloc`, and `std::length_error` for a request larger than 2 GiB (more than 2^31 - 1 topics, or a frame larger than 2^31 - 1 bytes).
- **`kafka_corosio::error`** ("kafka_corosio" category) holds what the library detects: `malformed_response`, `frame_too_large`, `correlation_mismatch`, `unsupported_version` and `connection_broken`.
- **`kafka_corosio::broker_error`** ("kafka_corosio.broker" category) holds the broker's int16 codes, with their wire values. A code that is not listed still works.
- **Broker code 0** decodes to a default `std::error_code{}`.
- **ApiVersions:** a top-level broker error becomes the returned code. **Metadata:** per-topic and per-partition codes stay in the `error` members of the response.
- **Too-long strings:** a `client_id` or topic name longer than 32767 bytes fails with `std::errc::invalid_argument`, before any I/O. The connection stays open.
- **Broken connections:** an I/O error, a cancel, a timeout or a decode failure breaks the connection. `is_open()` then returns false, and every later call fails with `connection_broken`. A broker error code does not break it, because the broker sent a complete frame.
- **Version fallback:** with error 35 (UNSUPPORTED_VERSION), the ApiVersions decoder accepts the v0 body and the v2 body. With any other code, it requires the v2 body.

### Who built what

The lead wrote the contract, and three agents filled it in. Each agent owned its own files and used its own build folders. The checker did not read the codec, so its expected bytes come only from the Kafka guide.

| Part | Owner | Files |
|---|---|---|
| Contract, build, integration | lead | `detail/config.hpp`, `error.hpp`, `impl/error.hpp`, `options.hpp`, `messages.hpp`, `version.hpp`, `connection.hpp` (public part), `detail/wire/{protocol,api_versions,metadata}.hpp`, the umbrella header, all CMake files, `.clang-tidy`, `test/smoke_test.cpp` |
| Kafka codec | wire | `detail/wire/{buffer,header}.hpp`, `detail/wire/impl/*`, `test/wire_test.cpp` |
| I/O layer | connection | `impl/connection.hpp`, the private part of `connection.hpp`, `test/connection_test.cpp` |
| Independent checks | checker | `test/golden_test.cpp`, `test/integration_test.cpp`, `example/list_topics.cpp` |

Decisions made during the build:
- `.clang-tidy` uses `concurrency-mt-unsafe.FunctionSet: glibc`, so `std::getenv` in the integration test is allowed. `strtok`, `localtime` and the like stay flagged.
- `.clang-tidy` lists `broker_error` and `detail::api_key` in `performance-enum-size.EnumIgnoreList`, because their wire type is int16.
- The new clang-tidy 22 check on `operator[]` stays on. The code uses iterators, range-for and `.at()` instead.
- Broker code 0 maps to `std::error_code{}`. Error 35 accepts both ApiVersions body shapes. Too-long strings fail with `invalid_argument` before any I/O.

### Status (checked 2026-12-16)

| Check | Result |
|---|---|
| `cmake --workflow --preset debug` | pass: 4/4 CTest tests |
| `asan`, `ubsan`, `tsan`, `release` presets | pass: 4/4 each |
| `tidy` preset (clang-tidy 22, warnings are errors) | pass: 0 findings, no NOLINT |
| `format-check` (clang-format and cmake-format), `lint-cmake` | clean |
| Test cases | wire 47, golden 17, connection + smoke 22, integration 3 |
| ASan with `max_allocation_size_mb=16` | pass: hostile lengths do not allocate |
| Real broker: `apache/kafka:4.4.0`, one KRaft node | integration 3/3 (26 assertions), also under ASan. The example lists the brokers and the topics. |

Without a broker, the integration test skips its 3 cases and exits 0.

### How to run

```sh
cmake --workflow --preset debug          # build + unit tests (integration tests skip)

# Against a real broker:
docker run -d --name kafka-poc -p 127.0.0.1:9092:9092 apache/kafka:4.4.0
docker exec kafka-poc /opt/kafka/bin/kafka-topics.sh --create --topic poc --partitions 3 \
    --bootstrap-server localhost:9092
KAFKA_COROSIO_BROKER=127.0.0.1:9092 ctest --test-dir build/debug -L integration --output-on-failure
build/debug/example/kafka_corosio_list_topics 127.0.0.1 9092
docker rm -f kafka-poc
```

### Not in the PoC

The PoC leaves out:
- Produce (the next step: RecordBatch v2 and CRC-32C)
- Fetch
- consumer groups
- TLS and SASL
- compression
- idempotence and transactions
- more than one broker
- pipelining
- flexible versions
- retries
- the `client`, `producer` and `consumer` classes

### Risks

1. **capy and corosio change fast.** Their names appear only in `connection.hpp` and `impl/connection.hpp`. Bump both pins together.
2. **Version removal.** The non-flexible versions are the oldest that remain, so the next removal can hit them. Add flexible encoding first after the PoC.
3. **Memory per frame.** Hostile counts fail before any allocation. A valid frame can still use about 4 to 6 times its size in memory, because the structs are bigger than the smallest wire encoding.
4. **Error categories in header-only code.** Two shared libraries built with hidden visibility can each get their own copy of a category. Then their error codes do not compare equal.
5. **Compile time.** Every translation unit compiles all the bodies. Measure before you add separate compilation.
