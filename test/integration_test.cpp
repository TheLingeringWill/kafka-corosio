// Tests against a real Kafka broker.
//
// Every test case is skipped unless KAFKA_COROSIO_BROKER is set to host:port:
//   KAFKA_COROSIO_BROKER=127.0.0.1:9092 ctest --test-dir build/debug -L integration
// A run where every test case is skipped exits with 0.

#include <kafka_corosio/kafka_corosio.hpp>

#include <boost/capy/ex/run_async.hpp>
#include <boost/capy/task.hpp>
#include <boost/corosio/io_context.hpp>
#include <boost/corosio/timeout.hpp>
#include <boost/test/unit_test.hpp>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace {

namespace kc      = kafka_corosio;
namespace capy    = kc::capy;
namespace corosio = kc::corosio;

constexpr char const* broker_variable = "KAFKA_COROSIO_BROKER";
constexpr auto time_limit             = std::chrono::seconds{10};

struct broker_address
{
    std::string host;
    std::uint16_t port = 0;
};

// Parses "host:port". Returns port 0 if the text is not valid.
broker_address
parse_address(std::string_view text)
{
    auto const colon = text.rfind(':');
    if (colon == std::string_view::npos || colon == 0)
    {
        return {};
    }
    auto const port_text    = text.substr(colon + 1);
    auto const* const first = port_text.data();
    auto const* const last  = first + port_text.size();
    std::uint16_t port      = 0;
    auto const [ptr, ec]    = std::from_chars(first, last, port);
    if (ec != std::errc{} || ptr != last)
    {
        return {};
    }
    return broker_address{
        .host = std::string(text.substr(0, colon)), .port = port};
}

// A failed precondition skips the test case.
boost::test_tools::assertion_result
broker_is_set(boost::unit_test::test_unit_id /*unused*/)
{
    boost::test_tools::assertion_result result(
        std::getenv(broker_variable) != nullptr);
    result.message() << broker_variable << " is not set (host:port)";
    return result;
}

// What one session with the broker returned. The test body checks it.
struct session_result
{
    bool finished = false; // The coroutine ran to its end.
    std::error_code connect_error;
    bool is_open = false;
    std::error_code api_versions_error;
    kc::api_versions_response versions;
    std::error_code metadata_error;
    kc::metadata_response metadata;
};

// Connects, then sends ApiVersions, then Metadata. Each step has a time limit.
// A coroutine takes no reference parameter, so `ioc` and `out` are pointers.
capy::task<>
run_session(
    corosio::io_context* ioc,
    broker_address broker,
    kc::metadata_request req,
    session_result* out)
{
    auto [connect_error, conn] = co_await corosio::timeout(
        kc::connect(*ioc, broker.host, broker.port), time_limit);
    out->connect_error = connect_error;
    if (!connect_error)
    {
        out->is_open = conn.is_open();

        auto [versions_error, versions] =
            co_await corosio::timeout(conn.api_versions(), time_limit);
        out->api_versions_error = versions_error;
        out->versions           = std::move(versions);

        auto [metadata_error, metadata] = co_await corosio::timeout(
            conn.metadata(std::move(req)), time_limit);
        out->metadata_error = metadata_error;
        out->metadata       = std::move(metadata);
    }
    out->finished = true;
}

// Runs one session on a new io_context and requires that the connection worked.
session_result
talk_to_broker(kc::metadata_request req)
{
    char const* const value = std::getenv(broker_variable);
    auto broker             = parse_address(value == nullptr ? "" : value);
    BOOST_TEST_REQUIRE(
        broker.port != 0, broker_variable << " must be host:port");

    session_result out;
    corosio::io_context ioc;
    capy::run_async(ioc.get_executor())(
        run_session(&ioc, std::move(broker), std::move(req), &out));
    ioc.run();

    BOOST_TEST_REQUIRE(out.finished);
    BOOST_TEST_REQUIRE(
        out.connect_error.value() == 0,
        "connect: " << out.connect_error.message());
    return out;
}

// A topic name that no broker has.
std::string
unique_topic_name()
{
    auto const now = std::chrono::system_clock::now().time_since_epoch();
    return "kafka-corosio-missing-" + std::to_string(now.count());
}

} // namespace

BOOST_AUTO_TEST_SUITE(integration)

BOOST_AUTO_TEST_CASE(
    connect_and_api_versions, *boost::unit_test::precondition(broker_is_set))
{
    auto const out = talk_to_broker(
        {.topics = std::nullopt, .allow_auto_topic_creation = false});
    BOOST_TEST(out.is_open);
    BOOST_TEST_REQUIRE(
        out.api_versions_error.value() == 0,
        "api_versions: " << out.api_versions_error.message());
    BOOST_TEST(out.versions.error.value() == 0);

    // Metadata is api key 3, and this library sends Metadata v8.
    auto const& keys    = out.versions.api_keys;
    auto const metadata = std::ranges::find(
        keys, std::int16_t{3}, &kc::api_version_range::api_key);
    BOOST_TEST_REQUIRE(
        (metadata != keys.end()),
        "the broker does not list Metadata (api key 3)");
    BOOST_TEST(metadata->min_version <= 8);
    BOOST_TEST(metadata->max_version >= 8);
}

BOOST_AUTO_TEST_CASE(
    metadata_all_topics, *boost::unit_test::precondition(broker_is_set))
{
    auto const out = talk_to_broker(
        {.topics = std::nullopt, .allow_auto_topic_creation = false});
    BOOST_TEST_REQUIRE(
        out.metadata_error.value() == 0,
        "metadata: " << out.metadata_error.message());
    BOOST_TEST(!out.metadata.brokers.empty());
    BOOST_TEST(out.metadata.cluster_id.has_value());
    BOOST_TEST(out.metadata.controller_id >= 0);
    for (auto const& broker : out.metadata.brokers)
    {
        BOOST_TEST(!broker.host.empty());
        BOOST_TEST(broker.port > 0);
    }
}

// A topic error stays in the topic: the call itself succeeds.
BOOST_AUTO_TEST_CASE(
    metadata_unknown_topic, *boost::unit_test::precondition(broker_is_set))
{
    auto const name = unique_topic_name();

    kc::metadata_request req;
    req.topics                    = std::vector<std::string>{name};
    req.allow_auto_topic_creation = false;
    auto const out                = talk_to_broker(std::move(req));
    BOOST_TEST_REQUIRE(
        out.metadata_error.value() == 0,
        "metadata: " << out.metadata_error.message());
    BOOST_TEST_REQUIRE(out.metadata.topics.size() == 1U);
    auto const& topic = out.metadata.topics.at(0);
    BOOST_TEST(topic.name == name);
    BOOST_TEST(
        topic.error ==
        kc::make_error_code(kc::broker_error::unknown_topic_or_partition));
    BOOST_TEST(topic.partitions.empty());
}

BOOST_AUTO_TEST_SUITE_END()
