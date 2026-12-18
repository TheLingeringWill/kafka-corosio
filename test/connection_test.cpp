// Tests for kafka_corosio::connection and connect().
//
// Most tests use a capy test stream pair: the client end goes into a
// connection, and the test plays the broker on the other end. The last tests
// use a real TCP socket on 127.0.0.1.
//
// The frames are written here by hand, byte by byte, from the Kafka protocol
// guide (https://kafka.apache.org/44/design/protocol/), not with the codec.
// Response header v0 = correlation_id INT32. Request header v1 = api_key
// INT16, api_version INT16, correlation_id INT32, client_id NULLABLE_STRING.

#include <kafka_corosio/connection.hpp>
#include <kafka_corosio/error.hpp>
#include <kafka_corosio/messages.hpp>
#include <kafka_corosio/options.hpp>

#include <boost/capy/buffers.hpp>
#include <boost/capy/cond.hpp>
#include <boost/capy/ex/run_async.hpp>
#include <boost/capy/io/any_stream.hpp>
#include <boost/capy/io/read.hpp>
#include <boost/capy/io/write.hpp>
#include <boost/capy/results.hpp>
#include <boost/capy/task.hpp>
#include <boost/capy/test/fuse.hpp>
#include <boost/capy/test/run_blocking.hpp>
#include <boost/capy/test/stream.hpp>
#include <boost/corosio/endpoint.hpp>
#include <boost/corosio/io_context.hpp>
#include <boost/corosio/ipv4_address.hpp>
#include <boost/corosio/tcp_acceptor.hpp>
#include <boost/corosio/tcp_socket.hpp>
#include <boost/corosio/timeout.hpp>
#include <boost/test/unit_test.hpp>

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace {

namespace capy    = kafka_corosio::capy;
namespace corosio = kafka_corosio::corosio;
namespace kc      = kafka_corosio;

// ---- Bytes written by hand ---------------------------------------------------

// Appends Kafka primitive types, big-endian, to a std::string. The test
// streams take std::string_view.
class wire_bytes
{
public:
    wire_bytes& int16(std::int16_t v)
    {
        return put(static_cast<std::uint16_t>(v), 2);
    }
    wire_bytes& int32(std::int32_t v)
    {
        return put(static_cast<std::uint32_t>(v), 4);
    }

    wire_bytes& boolean(bool v)
    {
        data_.push_back(v ? '\x01' : '\x00');
        return *this;
    }

    // STRING: INT16 length, then the bytes.
    wire_bytes& string(std::string_view s)
    {
        int16(static_cast<std::int16_t>(s.size()));
        data_.append(s);
        return *this;
    }

    // NULLABLE_STRING null: length -1, no bytes.
    wire_bytes& null_string()
    {
        return int16(-1);
    }

    [[nodiscard]] std::string const& bytes() const noexcept
    {
        return data_;
    }

    // One frame: an INT32 size prefix, then the bytes.
    [[nodiscard]] std::string frame() const
    {
        wire_bytes out;
        out.int32(static_cast<std::int32_t>(data_.size()));
        out.data_ += data_;
        return out.data_;
    }

private:
    wire_bytes& put(std::uint32_t v, std::size_t n)
    {
        for (std::size_t i = n; i > 0; --i)
        {
            data_.push_back(static_cast<char>((v >> ((i - 1) * 8U)) & 0xFFU));
        }
        return *this;
    }

    std::string data_;
};

constexpr std::int32_t int32_min = std::numeric_limits<std::int32_t>::min();

std::string
default_client_id()
{
    return kc::connection_options{}.client_id;
}

// ApiVersions v2 request: header v1 (api_key 18, version 2), empty body.
std::string
api_versions_request(
    std::int32_t correlation_id,
    std::string const& client_id = default_client_id())
{
    return wire_bytes{}
        .int16(18)
        .int16(2)
        .int32(correlation_id)
        .string(client_id)
        .frame();
}

// ApiVersions v2 response: error_code INT16, api_keys ARRAY of
// {api_key INT16, min_version INT16, max_version INT16}, throttle_time_ms INT32.
std::string
api_versions_response(
    std::int32_t correlation_id,
    std::int16_t error_code           = 0,
    std::int16_t metadata_max_version = 12)
{
    return wire_bytes{}
        .int32(correlation_id)
        .int16(error_code)
        .int32(2) // api_keys: 2 entries
        .int16(3)
        .int16(0)
        .int16(metadata_max_version) // Metadata
        .int16(18)
        .int16(0)
        .int16(4)  // ApiVersions
        .int32(25) // throttle_time_ms
        .frame();
}

// Metadata v8 request: header v1 (api_key 3, version 8), then topics
// ARRAY of {name STRING} (null = all topics), allow_auto_topic_creation
// BOOLEAN, include_cluster_authorized_operations BOOLEAN,
// include_topic_authorized_operations BOOLEAN.
std::string
metadata_request(
    std::int32_t correlation_id,
    std::optional<std::vector<std::string>> const& topics,
    std::string const& client_id = default_client_id())
{
    wire_bytes b;
    b.int16(3).int16(8).int32(correlation_id).string(client_id);
    if (topics)
    {
        b.int32(static_cast<std::int32_t>(topics->size()));
        for (auto const& name : *topics)
        {
            b.string(name);
        }
    }
    else
    {
        b.int32(-1);
    }
    b.boolean(false).boolean(false).boolean(false);
    return b.frame();
}

// Metadata v8 response, from the v8 schema of the guide:
//   throttle_time_ms INT32
//   brokers ARRAY of {node_id INT32, host STRING, port INT32, rack NULLABLE_STRING}
//   cluster_id NULLABLE_STRING
//   controller_id INT32
//   topics ARRAY of {error_code INT16, name STRING, is_internal BOOLEAN,
//     partitions ARRAY of {error_code INT16, partition_index INT32,
//       leader_id INT32, leader_epoch INT32, replica_nodes ARRAY of INT32,
//       isr_nodes ARRAY of INT32, offline_replicas ARRAY of INT32},
//     topic_authorized_operations INT32}
//   cluster_authorized_operations INT32
// Topic "orders" has one partition. Topic "missing" has error 3
// (UNKNOWN_TOPIC_OR_PARTITION) and no partitions.
std::string
metadata_response(std::int32_t correlation_id)
{
    return wire_bytes{}
        .int32(correlation_id)
        .int32(0) // throttle_time_ms
        .int32(1) // brokers: 1 entry
        .int32(1)
        .string("broker-1")
        .int32(9092)
        .null_string()       // rack
        .string("cluster-a") // cluster_id
        .int32(1)            // controller_id
        .int32(2)            // topics: 2 entries
        .int16(0)            // error_code
        .string("orders")    // name
        .boolean(false)      // is_internal
        .int32(1)            // partitions: 1 entry
        .int16(0)            // error_code
        .int32(0)            // partition_index
        .int32(1)            // leader_id
        .int32(5)            // leader_epoch
        .int32(1)            // replica_nodes: 1 entry
        .int32(1)            //
        .int32(1)            // isr_nodes: 1 entry
        .int32(1)            //
        .int32(0)            // offline_replicas: empty
        .int32(int32_min)    // topic_authorized_operations
        .int16(3)            // error_code
        .string("missing")   // name
        .boolean(false)      // is_internal
        .int32(0)            // partitions: empty
        .int32(int32_min)    // topic_authorized_operations
        .int32(int32_min)    // cluster_authorized_operations
        .frame();
}

// ---- Test stream helpers -----------------------------------------------------

// Runs a task to completion on the calling thread and returns its result.
// The broker end must hold enough bytes, or be closed: a read with no data
// waits for ever.
template<class T>
capy::results<T>
run(capy::task<capy::results<T>> task)
{
    capy::results<T> out;
    capy::test::run_blocking(
        [&out](capy::results<T> r) { out = std::move(r); })(std::move(task));
    return out;
}

// A test stream pair. max_read_size 0 means no limit for the client end.
std::pair<capy::test::stream, capy::test::stream>
make_streams(std::size_t max_read_size)
{
    auto streams = capy::test::make_stream_pair();
    if (max_read_size != 0)
    {
        streams.first.set_max_read_size(max_read_size);
    }
    return streams;
}

// A connection on the client end of a test stream pair, and the broker end.
// The members are built in place: clang-analyzer reports a false leak in
// capy::any_stream when a session is returned by value from a function.
class session
{
public:
    explicit session(
        kc::connection_options opts = {}, std::size_t max_read_size = 0)
        : session(make_streams(max_read_size), std::move(opts))
    {
    }

    capy::test::stream broker;
    kc::connection conn;

private:
    session(
        std::pair<capy::test::stream, capy::test::stream> streams,
        kc::connection_options opts)
        : broker(std::move(streams.second))
        , conn(capy::any_stream(std::move(streams.first)), std::move(opts))
    {
    }
};

std::error_code const no_error{};

std::error_code
broken()
{
    return kc::make_error_code(kc::error::connection_broken);
}

// Runs api_versions() then metadata() on `s`, with correlation ids 0 and 1,
// and checks the bytes in both directions.
void
check_two_round_trips(session& s)
{
    s.broker.provide(api_versions_response(0));
    auto [ec, versions] = run(s.conn.api_versions());
    BOOST_TEST(ec == no_error);
    BOOST_TEST(s.conn.is_open());
    BOOST_TEST(std::string(s.broker.data()) == api_versions_request(0));
    BOOST_TEST(versions.error.value() == 0);
    BOOST_TEST(versions.throttle_time_ms == 25);
    BOOST_TEST_REQUIRE(versions.api_keys.size() == 2U);
    BOOST_TEST(versions.api_keys.at(0).api_key == 3);
    BOOST_TEST(versions.api_keys.at(0).max_version == 12);
    BOOST_TEST(versions.api_keys.at(1).api_key == 18);

    // b.data() keeps every byte the client wrote: the second request
    // starts after the first one.
    std::size_t const offset = s.broker.data().size();
    kc::metadata_request req;
    req.topics = std::vector<std::string>{"orders", "missing"};
    s.broker.provide(metadata_response(1));
    auto [mec, meta] = run(s.conn.metadata(req));
    BOOST_TEST(mec == no_error);
    BOOST_TEST(s.conn.is_open());
    BOOST_TEST(
        std::string(s.broker.data().substr(offset)) ==
        metadata_request(1, req.topics));

    BOOST_TEST_REQUIRE(meta.brokers.size() == 1U);
    BOOST_TEST(meta.brokers.at(0).host == "broker-1");
    BOOST_TEST(meta.brokers.at(0).port == 9092);
    BOOST_TEST(!meta.brokers.at(0).rack.has_value());
    BOOST_TEST(meta.cluster_id.value_or("<null>") == "cluster-a");
    BOOST_TEST(meta.controller_id == 1);
    BOOST_TEST_REQUIRE(meta.topics.size() == 2U);
    BOOST_TEST(meta.topics.at(0).name == "orders");
    BOOST_TEST(meta.topics.at(0).error.value() == 0);
    BOOST_TEST_REQUIRE(meta.topics.at(0).partitions.size() == 1U);
    BOOST_TEST(meta.topics.at(0).partitions.at(0).leader_epoch == 5);
    // A per-topic broker error stays in the response.
    BOOST_TEST(
        meta.topics.at(1).error ==
        kc::make_error_code(kc::broker_error::unknown_topic_or_partition));
}

// After a failed request: the connection is closed, and the next request
// fails with connection_broken without writing a byte.
void
check_broken_after_failure(session& s)
{
    BOOST_TEST(!s.conn.is_open());
    std::size_t const written = s.broker.data().size();
    auto [ec, versions]       = run(s.conn.api_versions());
    BOOST_TEST(ec == broken());
    BOOST_TEST(s.broker.data().size() == written);
}

// The longest Kafka STRING: its length is an INT16.
constexpr std::size_t max_string_size = 32767;

std::error_code
invalid_argument()
{
    return std::make_error_code(std::errc::invalid_argument);
}

// The targets of the moves in moved_from_is_closed.
struct pair_of_connections
{
    kc::connection moved;
    kc::connection assigned;
};

// ---- Fuse ---------------------------------------------------------------------

struct fuse_counts
{
    int successes  = 0;
    int errors     = 0;
    int exceptions = 0;
    // Rounds where the connection broke a rule.
    int violations = 0;
};

// One round of fuse::armed. The fuse injects an error code (first phase) or
// throws std::system_error (second phase) at one stream operation.
capy::task<>
fuse_round(capy::test::fuse f, fuse_counts* counts)
{
    auto [client, broker] = capy::test::make_stream_pair(std::move(f));
    broker.provide(api_versions_response(0));
    kc::connection conn(capy::any_stream(std::move(client)));
    try
    {
        auto [ec, versions] = co_await conn.api_versions();
        if (ec)
        {
            ++counts->errors;
            auto [next_ec, next] = co_await conn.api_versions();
            if (conn.is_open() || next_ec != broken())
            {
                ++counts->violations;
            }
            co_return;
        }
        ++counts->successes;
        if (!conn.is_open() || versions.api_keys.size() != 2U)
        {
            ++counts->violations;
        }
    }
    catch (std::system_error const&)
    {
        ++counts->exceptions;
        if (conn.is_open())
        {
            ++counts->violations;
        }
        throw;
    }
}

// ---- TCP helpers ----------------------------------------------------------------

// Every network step in these tests has this deadline, so a bug fails the
// test instead of hanging it.
constexpr std::chrono::seconds deadline{5};

std::int32_t
load_i32(std::string_view s)
{
    std::uint32_t v = 0;
    for (char const c : s.substr(0, 4))
    {
        v = (v << 8U) | static_cast<unsigned char>(c);
    }
    return static_cast<std::int32_t>(v);
}

// Reads one frame from `peer`: the size prefix and the body.
capy::task<capy::results<std::string>>
read_request(corosio::tcp_socket* peer)
{
    std::string prefix(4, '\0');
    auto [ec, n] = co_await corosio::timeout(
        capy::read(*peer, capy::mutable_buffer(prefix.data(), prefix.size())),
        deadline);
    if (ec)
    {
        co_return {ec, std::string{}};
    }
    std::int32_t const size = load_i32(prefix);
    if (size < 0)
    {
        co_return {make_error_code(std::errc::protocol_error), std::string{}};
    }
    std::string body(static_cast<std::size_t>(size), '\0');
    auto [body_ec, body_n] = co_await corosio::timeout(
        capy::read(*peer, capy::mutable_buffer(body.data(), body.size())),
        deadline);
    if (body_ec)
    {
        co_return {body_ec, std::string{}};
    }
    co_return {no_error, prefix + body};
}

// Plays the broker for one connection. It sends `response` at once, before
// it reads, so it does not wait for ever if the client sends nothing. Then it
// stores the first request in *request and reads until the client closes.
capy::task<>
serve_once(
    corosio::io_context* ioc,
    corosio::tcp_acceptor* acceptor,
    std::string response,
    std::string* request)
{
    corosio::tcp_socket peer(*ioc);
    auto [accept_ec] =
        co_await corosio::timeout(acceptor->accept(peer), deadline);
    if (accept_ec)
    {
        co_return;
    }
    auto [write_ec, written] = co_await corosio::timeout(
        capy::write(peer, capy::const_buffer(response.data(), response.size())),
        deadline);
    if (write_ec)
    {
        co_return;
    }
    auto [read_ec, first] = co_await read_request(&peer);
    if (read_ec)
    {
        co_return;
    }
    *request = std::move(first);
    // Wait for the client to close. Any later request gets no answer.
    std::array<char, 256> buf{};
    for (;;)
    {
        auto [ec, n] = co_await corosio::timeout(
            capy::read(peer, capy::mutable_buffer(buf.data(), buf.size())),
            deadline);
        if (ec)
        {
            co_return;
        }
    }
}

struct timeout_outcome
{
    std::error_code connect_ec;
    std::error_code metadata_ec;
    bool open_after_timeout = true;
    std::error_code next_ec;
};

// Connects, then sends a Metadata request that the broker never answers.
capy::task<>
timeout_client(
    corosio::io_context* ioc, std::uint16_t port, timeout_outcome* out)
{
    auto [connect_ec, conn] = co_await kc::connect(*ioc, "127.0.0.1", port);
    out->connect_ec         = connect_ec;
    if (connect_ec)
    {
        co_return;
    }
    auto [metadata_ec, meta] = co_await corosio::timeout(
        conn.metadata(), std::chrono::milliseconds{100});
    out->metadata_ec        = metadata_ec;
    out->open_after_timeout = conn.is_open();
    auto [next_ec, next]    = co_await conn.metadata();
    out->next_ec            = next_ec;
}

// The result of connect() against a local broker.
struct connect_outcome
{
    std::error_code ec;
    bool open = false;
    // The first request the broker received.
    std::string request;
};

capy::task<>
connect_client(
    corosio::io_context* ioc, std::uint16_t port, connect_outcome* out)
{
    auto [ec, conn] = co_await corosio::timeout(
        kc::connect(*ioc, "127.0.0.1", port), deadline);
    out->ec   = ec;
    out->open = conn.is_open();
}

// Runs connect() against a broker on 127.0.0.1 that sends `response`.
// The connection ends inside the client task, before the io_context.
connect_outcome
connect_to_local_broker(std::string response)
{
    corosio::io_context ioc;
    corosio::tcp_acceptor acceptor(
        ioc, corosio::endpoint(corosio::ipv4_address::loopback(), 0));
    connect_outcome out;
    capy::run_async(ioc.get_executor())(
        serve_once(&ioc, &acceptor, std::move(response), &out.request));
    capy::run_async(ioc.get_executor())(
        connect_client(&ioc, acceptor.local_endpoint().port(), &out));
    ioc.run();
    return out;
}

} // namespace

BOOST_AUTO_TEST_SUITE(connection)

BOOST_AUTO_TEST_CASE(api_versions_then_metadata)
{
    session s;
    check_two_round_trips(s);
}

BOOST_AUTO_TEST_CASE(one_byte_reads)
{
    session s({}, 1);
    check_two_round_trips(s);
}

BOOST_AUTO_TEST_CASE(metadata_for_all_topics_sends_a_null_array)
{
    session s;
    s.broker.provide(metadata_response(0));
    auto [ec, meta] = run(s.conn.metadata());
    BOOST_TEST(ec == no_error);
    BOOST_TEST(
        std::string(s.broker.data()) == metadata_request(0, std::nullopt));
}

BOOST_AUTO_TEST_CASE(frame_at_max_frame_size_is_accepted)
{
    std::string const frame = api_versions_response(0);
    kc::connection_options opts;
    opts.max_frame_size = frame.size() - 4;
    session s(opts);
    s.broker.provide(frame);
    auto [ec, versions] = run(s.conn.api_versions());
    BOOST_TEST(ec == no_error);
    BOOST_TEST(s.conn.is_open());
}

BOOST_AUTO_TEST_CASE(frame_too_large_before_the_body_is_read)
{
    // Only the prefix is sent, then the broker closes. If the connection
    // read the body, it would fail with eof instead of frame_too_large.
    kc::connection_options opts;
    opts.max_frame_size = 16;
    session s(opts);
    s.broker.provide(wire_bytes{}.int32(17).bytes());
    s.broker.close();
    auto [ec, versions] = run(s.conn.api_versions());
    BOOST_TEST(ec == kc::make_error_code(kc::error::frame_too_large));
    check_broken_after_failure(s);
}

BOOST_AUTO_TEST_CASE(frame_too_large_with_default_limit)
{
    session s;
    s.broker.provide(
        wire_bytes{}.int32(std::numeric_limits<std::int32_t>::max()).bytes());
    s.broker.close();
    auto [ec, versions] = run(s.conn.api_versions());
    BOOST_TEST(ec == kc::make_error_code(kc::error::frame_too_large));
    check_broken_after_failure(s);
}

BOOST_AUTO_TEST_CASE(size_below_4_is_malformed)
{
    for (std::int32_t const size : {int32_min, -1, 0, 3})
    {
        BOOST_TEST_CONTEXT("size " << size)
        {
            session s;
            s.broker.provide(wire_bytes{}.int32(size).bytes());
            s.broker.close();
            auto [ec, versions] = run(s.conn.api_versions());
            BOOST_TEST(
                ec == kc::make_error_code(kc::error::malformed_response));
            check_broken_after_failure(s);
        }
    }
}

BOOST_AUTO_TEST_CASE(eof_mid_frame)
{
    std::string const frame = api_versions_response(0);
    // 0: no byte, 2: inside the prefix, 10: inside the body.
    for (std::size_t const sent :
         {std::size_t{0}, std::size_t{2}, std::size_t{10}})
    {
        BOOST_TEST_CONTEXT("bytes sent " << sent)
        {
            session s;
            s.broker.provide(std::string_view(frame).substr(0, sent));
            s.broker.close();
            auto [ec, versions] = run(s.conn.api_versions());
            BOOST_TEST((ec == capy::cond::eof));
            check_broken_after_failure(s);
        }
    }
}

BOOST_AUTO_TEST_CASE(injected_errors_break_the_connection)
{
    fuse_counts counts;
    capy::test::fuse f;
    auto const r = f.armed([&counts](capy::test::fuse round) {
        return fuse_round(std::move(round), &counts);
    });
    BOOST_TEST(r.success);
    BOOST_TEST(counts.successes > 0);
    BOOST_TEST(counts.errors > 0);
    BOOST_TEST(counts.exceptions > 0);
    BOOST_TEST(counts.violations == 0);
}

BOOST_AUTO_TEST_CASE(broker_error_keeps_the_connection_open)
{
    session s;
    s.broker.provide(api_versions_response(0, 35));
    auto [ec, versions] = run(s.conn.api_versions());
    BOOST_TEST(
        ec == kc::make_error_code(kc::broker_error::unsupported_version));
    BOOST_TEST(
        versions.error ==
        kc::make_error_code(kc::broker_error::unsupported_version));
    BOOST_TEST(s.conn.is_open());

    // The next request works and uses the next correlation id.
    std::size_t const offset = s.broker.data().size();
    s.broker.provide(metadata_response(1));
    auto [mec, meta] = run(s.conn.metadata());
    BOOST_TEST(mec == no_error);
    BOOST_TEST(
        std::string(s.broker.data().substr(offset)) ==
        metadata_request(1, std::nullopt));
}

BOOST_AUTO_TEST_CASE(correlation_mismatch_breaks_the_connection)
{
    session s;
    s.broker.provide(api_versions_response(7));
    auto [ec, versions] = run(s.conn.api_versions());
    BOOST_TEST(ec == kc::make_error_code(kc::error::correlation_mismatch));
    // A valid frame is waiting, but a broken connection does not read it.
    s.broker.provide(api_versions_response(1));
    check_broken_after_failure(s);
}

BOOST_AUTO_TEST_CASE(bytes_left_over_break_the_connection)
{
    // A valid ApiVersions body plus one byte, inside one frame.
    std::string const frame = api_versions_response(0);
    std::string body        = frame.substr(4);
    body.push_back('\x00');
    wire_bytes padded;
    padded.int32(static_cast<std::int32_t>(body.size()));
    session s;
    s.broker.provide(padded.bytes() + body);
    auto [ec, versions] = run(s.conn.api_versions());
    BOOST_TEST(ec == kc::make_error_code(kc::error::malformed_response));
    check_broken_after_failure(s);
}

BOOST_AUTO_TEST_CASE(client_id_too_long_fails_before_io)
{
    kc::connection_options opts;
    opts.client_id = std::string(max_string_size + 1, 'c');
    session s(opts);
    auto [ec, versions] = run(s.conn.api_versions());
    BOOST_TEST(ec == invalid_argument());
    BOOST_TEST(s.conn.is_open());
    auto [mec, meta] = run(s.conn.metadata());
    BOOST_TEST(mec == invalid_argument());
    BOOST_TEST(s.conn.is_open());
    // Nothing was written: the broker end has no byte to read.
    BOOST_TEST(s.broker.data().empty());
}

BOOST_AUTO_TEST_CASE(client_id_of_max_size_is_sent)
{
    kc::connection_options opts;
    opts.client_id = std::string(max_string_size, 'c');
    session s(opts);
    s.broker.provide(api_versions_response(0));
    auto [ec, versions] = run(s.conn.api_versions());
    BOOST_TEST(ec == no_error);
    BOOST_TEST(s.conn.is_open());
    BOOST_TEST(
        std::string(s.broker.data()) ==
        api_versions_request(0, opts.client_id));
}

BOOST_AUTO_TEST_CASE(topic_name_too_long_fails_before_io)
{
    session s;
    kc::metadata_request bad;
    bad.topics = std::vector<std::string>{
        "orders", std::string(max_string_size + 1, 't')};
    auto [ec, meta] = run(s.conn.metadata(bad));
    BOOST_TEST(ec == invalid_argument());
    BOOST_TEST(s.conn.is_open());
    BOOST_TEST(s.broker.data().empty());

    // The next request works, and it uses correlation id 0: the failed
    // request did not take one.
    kc::metadata_request good;
    good.topics = std::vector<std::string>{"orders"};
    s.broker.provide(metadata_response(0));
    auto [next_ec, next] = run(s.conn.metadata(good));
    BOOST_TEST(next_ec == no_error);
    BOOST_TEST(s.conn.is_open());
    BOOST_TEST(
        std::string(s.broker.data()) == metadata_request(0, good.topics));
}

BOOST_AUTO_TEST_CASE(topic_name_of_max_size_is_sent)
{
    session s;
    kc::metadata_request req;
    req.topics = std::vector<std::string>{std::string(max_string_size, 't')};
    s.broker.provide(metadata_response(0));
    auto [ec, meta] = run(s.conn.metadata(req));
    BOOST_TEST(ec == no_error);
    BOOST_TEST(s.conn.is_open());
    BOOST_TEST(std::string(s.broker.data()) == metadata_request(0, req.topics));
}

BOOST_AUTO_TEST_CASE(default_constructed_is_closed)
{
    kc::connection conn;
    BOOST_TEST(!conn.is_open());
    auto [ec, versions] = run(conn.api_versions());
    BOOST_TEST(ec == broken());
    auto [mec, meta] = run(conn.metadata());
    BOOST_TEST(mec == broken());
}

BOOST_AUTO_TEST_CASE(moved_from_is_closed)
{
    session s;
    // The moved-from objects are reached through pointers, and the targets
    // are fields: checking a moved-from object is the point of this test.
    kc::connection* const source = &s.conn;
    pair_of_connections c{
        .moved = kc::connection(std::move(*source)), .assigned = {}};
    BOOST_TEST(!source->is_open());
    BOOST_TEST(c.moved.is_open());

    kc::connection* const middle = &c.moved;
    c.assigned                   = std::move(*middle);
    BOOST_TEST(!middle->is_open());
    BOOST_TEST(c.assigned.is_open());

    // A moved-from connection fails without touching the stream.
    auto [ec, versions] = run(source->api_versions());
    BOOST_TEST(ec == broken());
    auto [mec, mversions] = run(middle->api_versions());
    BOOST_TEST(mec == broken());
    BOOST_TEST(s.broker.data().empty());

    // The stream and the correlation ids moved with the connection.
    s.broker.provide(api_versions_response(0));
    auto [aec, aversions] = run(c.assigned.api_versions());
    BOOST_TEST(aec == no_error);
    BOOST_TEST(std::string(s.broker.data()) == api_versions_request(0));
}

BOOST_AUTO_TEST_CASE(connect_over_tcp)
{
    auto const out = connect_to_local_broker(api_versions_response(0));
    BOOST_TEST(out.ec == no_error);
    BOOST_TEST(out.open);
    BOOST_TEST(out.request == api_versions_request(0));
}

BOOST_AUTO_TEST_CASE(connect_rejects_a_broker_without_metadata_v8)
{
    auto const out = connect_to_local_broker(api_versions_response(0, 0, 7));
    BOOST_TEST(out.ec == kc::make_error_code(kc::error::unsupported_version));
    BOOST_TEST(!out.open);
}

BOOST_AUTO_TEST_CASE(timeout_breaks_the_connection)
{
    corosio::io_context ioc;
    corosio::tcp_acceptor acceptor(
        ioc, corosio::endpoint(corosio::ipv4_address::loopback(), 0));
    std::string request;
    timeout_outcome outcome;
    capy::run_async(ioc.get_executor())(
        serve_once(&ioc, &acceptor, api_versions_response(0), &request));
    capy::run_async(ioc.get_executor())(
        timeout_client(&ioc, acceptor.local_endpoint().port(), &outcome));
    ioc.run();

    BOOST_TEST(outcome.connect_ec == no_error);
    BOOST_TEST((outcome.metadata_ec == capy::cond::timeout));
    BOOST_TEST(!outcome.open_after_timeout);
    BOOST_TEST(outcome.next_ec == broken());
}

BOOST_AUTO_TEST_SUITE_END()
