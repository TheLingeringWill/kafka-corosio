// Golden bytes for the Kafka codec, written by hand from the Kafka protocol guide:
// https://kafka.apache.org/44/design/protocol/
//
// The encoder and decoder bodies were not read to write these tests. Every
// expected frame comes from the schemas quoted below, field by field, so a
// bug in the codec cannot be copied into the tests.
//
// Primitive types, from the guide:
//   INT16            "The values are encoded using two bytes in network byte order (big-endian)."
//   INT32            "The values are encoded using four bytes in network byte order (big-endian)."
//   BOOLEAN          "Values 0 and 1 are used to represent false and true respectively."
//   STRING           "First the length N is given as an INT16. Then N bytes follow
//                    which are the UTF-8 encoding of the character sequence."
//   NULLABLE_STRING  as STRING, and "A null value is encoded with length of -1 and
//                    there are no following bytes."
//   [T]  (ARRAY)     "First, the length N is given as an INT32. Then N instances of
//                    type T follow."
//   ?[T] (NULLABLE_ARRAY)  as ARRAY, and "A null array is represented with a length of -1."
//
// Framing, from the guide:
//   RequestOrResponse => Size (RequestMessage | ResponseMessage)
//     Size => int32
//   "The message_size field gives the size of the subsequent request or
//   response message in bytes."
// The encoders return the whole frame, Size included. decode_response()
// takes the bytes after Size.
//
// Headers, from the guide:
//   Request Header v1 => { request_api_key request_api_version correlation_id client_id }
//     request_api_key => INT16
//     request_api_version => INT16
//     correlation_id => INT32
//     client_id => NULLABLE_STRING
//   Response Header v0 => { correlation_id }
//     correlation_id => INT32
// API keys, from the guide: "Metadata API (Key: 3)", "ApiVersions API (Key: 18)".

#include <kafka_corosio/detail/wire/api_versions.hpp>
#include <kafka_corosio/detail/wire/metadata.hpp>
#include <kafka_corosio/detail/wire/protocol.hpp>
#include <kafka_corosio/error.hpp>
#include <kafka_corosio/messages.hpp>

#include <boost/test/unit_test.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <format>
#include <initializer_list>
#include <limits>
#include <optional>
#include <span>
#include <string>
#include <system_error>
#include <vector>

namespace {

namespace kc     = kafka_corosio;
namespace detail = kafka_corosio::detail;

using boost::test_tools::per_element;

// Builds a byte vector from a list of byte values.
std::vector<std::byte>
bytes(std::initializer_list<std::uint8_t> values)
{
    std::vector<std::byte> out;
    out.reserve(values.size());
    for (auto const v : values)
    {
        out.push_back(static_cast<std::byte>(v));
    }
    return out;
}

// "00 0c 00 12 ...": two bytes that differ show up in the failure message.
std::string
to_hex(std::span<std::byte const> data)
{
    std::string out;
    for (auto const b : data)
    {
        if (!out.empty())
        {
            out += ' ';
        }
        out += std::format("{:02x}", std::to_integer<unsigned>(b));
    }
    return out;
}

// A broker error code as text. Every code with value 0 means "no error",
// whatever its category, so all of them print as "none".
std::string
show(std::error_code ec)
{
    if (ec.value() == 0)
    {
        return "none";
    }
    return std::string(ec.category().name()) + ":" + std::to_string(ec.value());
}

std::string
show(std::optional<std::string> const& s)
{
    return s ? '"' + *s + '"' : std::string("null");
}

std::error_code
code(kc::broker_error e)
{
    return kc::make_error_code(e);
}

std::error_code
code(kc::error e)
{
    return kc::make_error_code(e);
}

// The lengths of the proper prefixes of `frame` that decode_response() does
// not reject with error::malformed_response, as "3 7 12". Empty if all are rejected.
template<class Response>
std::string
accepted_prefixes(
    std::vector<std::byte> const& frame, std::int32_t correlation_id)
{
    std::string accepted;
    for (std::size_t n = 0; n < frame.size(); ++n)
    {
        // A copy of exactly n bytes: under ASan, a read past the end fails.
        std::vector<std::byte> const prefix(
            frame.begin(), frame.begin() + static_cast<std::ptrdiff_t>(n));
        Response out;
        auto const ec = detail::decode_response(prefix, correlation_id, out);
        if (ec != code(kc::error::malformed_response))
        {
            accepted += std::to_string(n) + ' ';
        }
    }
    return accepted;
}

void
check_range(
    kc::api_version_range const& actual,
    std::int16_t api_key,
    std::int16_t min_version,
    std::int16_t max_version)
{
    BOOST_TEST(actual.api_key == api_key);
    BOOST_TEST(actual.min_version == min_version);
    BOOST_TEST(actual.max_version == max_version);
}

void
check_broker(kc::broker_info const& actual, kc::broker_info const& expected)
{
    BOOST_TEST(actual.node_id == expected.node_id);
    BOOST_TEST(actual.host == expected.host);
    BOOST_TEST(actual.port == expected.port);
    BOOST_TEST(show(actual.rack) == show(expected.rack));
}

void
check_partition(
    kc::partition_info const& actual, kc::partition_info const& expected)
{
    BOOST_TEST(show(actual.error) == show(expected.error));
    BOOST_TEST(actual.partition == expected.partition);
    BOOST_TEST(actual.leader == expected.leader);
    BOOST_TEST(actual.leader_epoch == expected.leader_epoch);
    BOOST_TEST(actual.replicas == expected.replicas, per_element());
    BOOST_TEST(actual.isr == expected.isr, per_element());
    BOOST_TEST(
        actual.offline_replicas == expected.offline_replicas, per_element());
}

void
check_topic(kc::topic_info const& actual, kc::topic_info const& expected)
{
    BOOST_TEST(show(actual.error) == show(expected.error));
    BOOST_TEST(actual.name == expected.name);
    BOOST_TEST(actual.is_internal == expected.is_internal);
    BOOST_TEST_REQUIRE(actual.partitions.size() == expected.partitions.size());
    for (std::size_t i = 0; i < expected.partitions.size(); ++i)
    {
        BOOST_TEST_CONTEXT("partition [" << i << "]")
        {
            check_partition(actual.partitions.at(i), expected.partitions.at(i));
        }
    }
}

void
check_metadata(
    kc::metadata_response const& actual, kc::metadata_response const& expected)
{
    BOOST_TEST(actual.throttle_time_ms == expected.throttle_time_ms);
    BOOST_TEST(show(actual.cluster_id) == show(expected.cluster_id));
    BOOST_TEST(actual.controller_id == expected.controller_id);
    BOOST_TEST_REQUIRE(actual.brokers.size() == expected.brokers.size());
    for (std::size_t i = 0; i < expected.brokers.size(); ++i)
    {
        BOOST_TEST_CONTEXT("broker [" << i << "]")
        {
            check_broker(actual.brokers.at(i), expected.brokers.at(i));
        }
    }
    BOOST_TEST_REQUIRE(actual.topics.size() == expected.topics.size());
    for (std::size_t i = 0; i < expected.topics.size(); ++i)
    {
        BOOST_TEST_CONTEXT("topic [" << i << "]")
        {
            check_topic(actual.topics.at(i), expected.topics.at(i));
        }
    }
}

std::int32_t
load(std::uint8_t b0, std::uint8_t b1, std::uint8_t b2, std::uint8_t b3)
{
    auto const p =
        std::array{std::byte{b0}, std::byte{b1}, std::byte{b2}, std::byte{b3}};
    return detail::load_i32(p);
}

// ---- Frames ---------------------------------------------------------------------

// ApiVersions Response (Version: 2) => { error_code [api_keys] throttle_time_ms }
//   error_code => INT16
//   api_keys => { api_key min_version max_version }
//     api_key => INT16
//     min_version => INT16
//     max_version => INT16
//   throttle_time_ms => INT32
// Response header version: 0
std::vector<std::byte>
api_versions_v2_frame()
{
    return bytes({
        0x00, 0x00, 0x00, 0x07, // correlation_id: 7
        0x00, 0x00,             // error_code: 0
        0x00, 0x00, 0x00, 0x03, // api_keys: 3 entries
        0x00, 0x00,             //   api_key: 0 (Produce)
        0x00, 0x03,             //   min_version: 3
        0x00, 0x0B,             //   max_version: 11
        0x00, 0x03,             //   api_key: 3 (Metadata)
        0x00, 0x01,             //   min_version: 1
        0x00, 0x0C,             //   max_version: 12
        0x00, 0x12,             //   api_key: 18 (ApiVersions)
        0x00, 0x02,             //   min_version: 2
        0x00, 0x04,             //   max_version: 4
        0x00, 0x00, 0x00, 0x00, // throttle_time_ms: 0
    });
}

// Metadata Response (Version: 8) => { throttle_time_ms [brokers] cluster_id controller_id
//                                     [topics] cluster_authorized_operations }
//   throttle_time_ms => INT32
//   brokers => { node_id host port rack }
//     node_id => INT32
//     host => STRING
//     port => INT32
//     rack => NULLABLE_STRING
//   cluster_id => NULLABLE_STRING
//   controller_id => INT32
//   topics => { error_code name is_internal [partitions] topic_authorized_operations }
//     error_code => INT16
//     name => STRING
//     is_internal => BOOLEAN
//     partitions => { error_code partition_index leader_id leader_epoch [replica_nodes]
//                     [isr_nodes] [offline_replicas] }
//       error_code => INT16
//       partition_index => INT32
//       leader_id => INT32
//       leader_epoch => INT32
//       replica_nodes => INT32
//       isr_nodes => INT32
//       offline_replicas => INT32
//     topic_authorized_operations => INT32
//   cluster_authorized_operations => INT32
// Response header version: 0
std::vector<std::byte>
metadata_v8_frame()
{
    return bytes({
        0x00, 0x00, 0x04, 0xD2, // correlation_id: 1234
        0x00, 0x00, 0x00, 0xFA, // throttle_time_ms: 250
        0x00, 0x00, 0x00, 0x02, // brokers: 2 entries
        0x00, 0x00, 0x00, 0x01, //   node_id: 1
        0x00, 0x02, 'b',  '1',  //   host: "b1"
        0x00, 0x00, 0x23, 0x84, //   port: 9092
        0x00, 0x02, 'r',  '1',  //   rack: "r1"
        0x00, 0x00, 0x00, 0x02, //   node_id: 2
        0x00, 0x02, 'b',  '2',  //   host: "b2"
        0x00, 0x00, 0x23, 0x85, //   port: 9093
        0xFF, 0xFF,             //   rack: null (length -1)
        0x00, 0x03, 'a',  'b',  // cluster_id: "abc"
        'c',                    //
        0x00, 0x00, 0x00, 0x02, // controller_id: 2
        0x00, 0x00, 0x00, 0x02, // topics: 2 entries
        0x00, 0x03,             //   error_code: 3 (UNKNOWN_TOPIC_OR_PARTITION)
        0x00, 0x07, 'm',  'i',  //   name: "missing"
        's',  's',  'i',  'n',  //
        'g',                    //
        0x00,                   //   is_internal: false
        0x00, 0x00, 0x00, 0x00, //   partitions: 0 entries
        0x80, 0x00, 0x00, 0x00, //   topic_authorized_operations: -2147483648
        0x00, 0x00,             //   error_code: 0
        0x00, 0x02, 't',  '1',  //   name: "t1"
        0x01,                   //   is_internal: true
        0x00, 0x00, 0x00, 0x02, //   partitions: 2 entries
        0x00, 0x00,             //     error_code: 0
        0x00, 0x00, 0x00, 0x00, //     partition_index: 0
        0x00, 0x00, 0x00, 0x01, //     leader_id: 1
        0x00, 0x00, 0x00, 0x07, //     leader_epoch: 7
        0x00, 0x00, 0x00, 0x02, //     replica_nodes: 2 entries
        0x00, 0x00, 0x00, 0x01, //       1
        0x00, 0x00, 0x00, 0x02, //       2
        0x00, 0x00, 0x00, 0x01, //     isr_nodes: 1 entry
        0x00, 0x00, 0x00, 0x01, //       1
        0x00, 0x00, 0x00, 0x00, //     offline_replicas: 0 entries
        0x00, 0x05,             //     error_code: 5 (LEADER_NOT_AVAILABLE)
        0x00, 0x00, 0x00, 0x01, //     partition_index: 1
        0xFF, 0xFF, 0xFF, 0xFF, //     leader_id: -1
        0xFF, 0xFF, 0xFF, 0xFF, //     leader_epoch: -1
        0x00, 0x00, 0x00, 0x03, //     replica_nodes: 3 entries
        0x00, 0x00, 0x00, 0x02, //       2
        0x00, 0x00, 0x00, 0x01, //       1
        0x00, 0x00, 0x00, 0x03, //       3
        0x00, 0x00, 0x00, 0x00, //     isr_nodes: 0 entries
        0x00, 0x00, 0x00, 0x01, //     offline_replicas: 1 entry
        0x00, 0x00, 0x00, 0x03, //       3
        0x00, 0x00, 0x0F, 0x00, //   topic_authorized_operations: 0x00000F00
        0x00, 0x00, 0x01, 0x80, // cluster_authorized_operations: 0x00000180
    });
}

} // namespace

// ---- load_i32 -------------------------------------------------------------------

BOOST_AUTO_TEST_SUITE(golden_load_i32)

BOOST_AUTO_TEST_CASE(big_endian_values)
{
    BOOST_TEST(load(0x00, 0x00, 0x00, 0x00) == 0);
    BOOST_TEST(load(0x00, 0x00, 0x00, 0x01) == 1);
    BOOST_TEST(load(0x00, 0x00, 0x01, 0x00) == 256);
    BOOST_TEST(load(0x12, 0x34, 0x56, 0x78) == 0x12345678);
    BOOST_TEST(
        load(0x7F, 0xFF, 0xFF, 0xFF) ==
        std::numeric_limits<std::int32_t>::max());
}

BOOST_AUTO_TEST_CASE(negative_values)
{
    BOOST_TEST(load(0xFF, 0xFF, 0xFF, 0xFF) == -1);
    BOOST_TEST(load(0xFF, 0xFF, 0xFF, 0xFE) == -2);
    BOOST_TEST(load(0xFF, 0xFF, 0xFF, 0x00) == -256);
    BOOST_TEST(
        load(0x80, 0x00, 0x00, 0x00) ==
        std::numeric_limits<std::int32_t>::min());
}

BOOST_AUTO_TEST_SUITE_END()

// ---- ApiVersions ----------------------------------------------------------------

BOOST_AUTO_TEST_SUITE(golden_api_versions)

// ApiVersions Request (Version: 2) => { }
// Request header version: 1
// The body has no fields, so the frame is the header alone.
BOOST_AUTO_TEST_CASE(request_v2)
{
    // clang-format off: short lists lose the one-field-per-line layout.
    auto const expected = bytes({
        0x00, 0x00, 0x00, 0x0C, // Size: 12 (header 12 + body 0)
        0x00, 0x12,             // request_api_key: 18
        0x00, 0x02,             // request_api_version: 2
        0x00, 0x00, 0x00, 0x07, // correlation_id: 7
        0x00, 0x02, 'k', 'c',   // client_id: "kc"
    });
    // clang-format on
    BOOST_TEST(
        to_hex(detail::encode_api_versions_request(7, "kc")) ==
        to_hex(expected));
}

BOOST_AUTO_TEST_CASE(response_v2)
{
    auto const frame = api_versions_v2_frame();
    kc::api_versions_response out;
    BOOST_TEST_REQUIRE(detail::decode_response(frame, 7, out).value() == 0);
    BOOST_TEST(show(out.error) == "none");
    BOOST_TEST(out.throttle_time_ms == 0);
    BOOST_TEST_REQUIRE(out.api_keys.size() == 3U);
    check_range(out.api_keys.at(0), 0, 3, 11);
    check_range(out.api_keys.at(1), 3, 1, 12);
    check_range(out.api_keys.at(2), 18, 2, 4);
}

BOOST_AUTO_TEST_CASE(response_v2_throttled)
{
    auto const frame = bytes({
        0x00, 0x00, 0x00, 0x08, // correlation_id: 8
        0x00, 0x00,             // error_code: 0
        0x00, 0x00, 0x00, 0x01, // api_keys: 1 entry
        0x00, 0x03,             //   api_key: 3 (Metadata)
        0x00, 0x00,             //   min_version: 0
        0x00, 0x0D,             //   max_version: 13
        0x00, 0x01, 0x02, 0x03, // throttle_time_ms: 66051
    });
    kc::api_versions_response out;
    BOOST_TEST_REQUIRE(detail::decode_response(frame, 8, out).value() == 0);
    BOOST_TEST(show(out.error) == "none");
    BOOST_TEST(out.throttle_time_ms == 0x00010203);
    BOOST_TEST_REQUIRE(out.api_keys.size() == 1U);
    check_range(out.api_keys.at(0), 3, 0, 13);
}

// The broker does not support v2 (KIP-511). From the guide: "the broker will
// respond with a version 0 ApiVersionsResponse with the error code set to
// UNSUPPORTED_VERSION and the api_versions field populated with the supported
// version of the ApiVersionsRequest."
// ApiVersions Response (Version: 0) => { error_code [api_keys] }
//   error_code => INT16
//   api_keys => { api_key min_version max_version }
//     api_key => INT16
//     min_version => INT16
//     max_version => INT16
// Error table: "UNSUPPORTED_VERSION 35 False The version of API is not supported."
// The v0 body has no throttle_time_ms.
BOOST_AUTO_TEST_CASE(response_v0_unsupported_version)
{
    // clang-format off: short lists lose the one-field-per-line layout.
    auto const frame = bytes({
        0x00, 0x00, 0x00, 0x07, // correlation_id: 7
        0x00, 0x23,             // error_code: 35 (UNSUPPORTED_VERSION)
        0x00, 0x00, 0x00, 0x01, // api_keys: 1 entry
        0x00, 0x12,             //   api_key: 18 (ApiVersions)
        0x00, 0x00,             //   min_version: 0
        0x00, 0x01,             //   max_version: 1
    });
    // clang-format on
    kc::api_versions_response out;
    // A broker error does not make decode_response() fail.
    BOOST_TEST_REQUIRE(detail::decode_response(frame, 7, out).value() == 0);
    BOOST_TEST(
        show(out.error) == show(code(kc::broker_error::unsupported_version)));
    BOOST_TEST(out.throttle_time_ms == 0);
    BOOST_TEST_REQUIRE(out.api_keys.size() == 1U);
    check_range(out.api_keys.at(0), 18, 0, 1);
}

BOOST_AUTO_TEST_CASE(response_wrong_correlation_id)
{
    kc::api_versions_response out;
    BOOST_TEST(
        detail::decode_response(api_versions_v2_frame(), 8, out) ==
        code(kc::error::correlation_mismatch));
}

BOOST_AUTO_TEST_CASE(response_byte_left_over)
{
    auto frame = api_versions_v2_frame();
    frame.push_back(std::byte{0});
    kc::api_versions_response out;
    BOOST_TEST(
        detail::decode_response(frame, 7, out) ==
        code(kc::error::malformed_response));
}

BOOST_AUTO_TEST_CASE(response_every_prefix_is_malformed)
{
    auto const accepted = accepted_prefixes<kc::api_versions_response>(
        api_versions_v2_frame(), 7);
    BOOST_TEST(
        accepted.empty(),
        "prefix lengths that were not rejected: " << accepted);
}

BOOST_AUTO_TEST_SUITE_END()

// ---- Metadata -------------------------------------------------------------------

// Metadata Request (Version: 8) => { ?[topics] allow_auto_topic_creation
//                                    include_cluster_authorized_operations
//                                    include_topic_authorized_operations }
//   topics => { name }
//     name => STRING
//   allow_auto_topic_creation => BOOLEAN
//   include_cluster_authorized_operations => BOOLEAN
//   include_topic_authorized_operations => BOOLEAN
// Request header version: 1
BOOST_AUTO_TEST_SUITE(golden_metadata)

BOOST_AUTO_TEST_CASE(request_v8_all_topics)
{
    auto const expected = bytes({
        0x00, 0x00, 0x00, 0x13, // Size: 19 (header 12 + body 7)
        0x00, 0x03,             // request_api_key: 3
        0x00, 0x08,             // request_api_version: 8
        0x01, 0x02, 0x03, 0x04, // correlation_id: 0x01020304
        0x00, 0x02, 'k',  'c',  // client_id: "kc"
        0xFF, 0xFF, 0xFF, 0xFF, // topics: null array (length -1), all topics
        0x00,                   // allow_auto_topic_creation: false
        0x00,                   // include_cluster_authorized_operations: false
        0x00,                   // include_topic_authorized_operations: false
    });
    kc::metadata_request const req{
        .topics = std::nullopt, .allow_auto_topic_creation = false};
    BOOST_TEST(
        to_hex(detail::encode_metadata_request(0x01020304, "kc", req)) ==
        to_hex(expected));
}

BOOST_AUTO_TEST_CASE(request_v8_two_topics)
{
    auto const expected = bytes({
        0x00, 0x00, 0x00, 0x25, // Size: 37 (header 23 + body 14)
        0x00, 0x03,             // request_api_key: 3
        0x00, 0x08,             // request_api_version: 8
        0x00, 0x00, 0x01, 0x2C, // correlation_id: 300
        0x00, 0x0D, 'k',  'a',
        'f',  'k', // client_id: "kafka-corosio" (13 bytes)
        'a',  '-',  'c',  'o',
        'r',  'o',              //
        's',  'i',  'o',        //
        0x00, 0x00, 0x00, 0x02, // topics: 2 entries
        0x00, 0x01, 'a',        //   name: "a"
        0x00, 0x02, 'b',  'c',  //   name: "bc"
        0x01,                   // allow_auto_topic_creation: true
        0x00,                   // include_cluster_authorized_operations: false
        0x00,                   // include_topic_authorized_operations: false
    });
    kc::metadata_request const req{
        .topics                    = std::vector<std::string>{"a", "bc"},
        .allow_auto_topic_creation = true};
    BOOST_TEST(
        to_hex(detail::encode_metadata_request(300, "kafka-corosio", req)) ==
        to_hex(expected));
}

// An empty array is not a null array: it asks for no topic at all.
BOOST_AUTO_TEST_CASE(request_v8_empty_topic_list)
{
    auto const expected = bytes({
        0x00, 0x00, 0x00, 0x13, // Size: 19 (header 12 + body 7)
        0x00, 0x03,             // request_api_key: 3
        0x00, 0x08,             // request_api_version: 8
        0x00, 0x00, 0x00, 0x00, // correlation_id: 0
        0x00, 0x02, 'k',  'c',  // client_id: "kc"
        0x00, 0x00, 0x00, 0x00, // topics: 0 entries
        0x00,                   // allow_auto_topic_creation: false
        0x00,                   // include_cluster_authorized_operations: false
        0x00,                   // include_topic_authorized_operations: false
    });
    kc::metadata_request const req{
        .topics                    = std::vector<std::string>{},
        .allow_auto_topic_creation = false};
    BOOST_TEST(
        to_hex(detail::encode_metadata_request(0, "kc", req)) ==
        to_hex(expected));
}

BOOST_AUTO_TEST_CASE(response_v8)
{
    kc::metadata_response const expected{
        .throttle_time_ms = 250,
        .brokers =
            {
                {.node_id = 1, .host = "b1", .port = 9092, .rack = "r1"},
                {.node_id = 2,
                 .host    = "b2",
                 .port    = 9093,
                 .rack    = std::nullopt},
            },
        .cluster_id    = "abc",
        .controller_id = 2,
        .topics =
            {
                {.error = code(kc::broker_error::unknown_topic_or_partition),
                 .name  = "missing",
                 .is_internal = false,
                 .partitions  = {}},
                {.error       = {},
                 .name        = "t1",
                 .is_internal = true,
                 .partitions =
                     {
                         {.error            = {},
                          .partition        = 0,
                          .leader           = 1,
                          .leader_epoch     = 7,
                          .replicas         = {1, 2},
                          .isr              = {1},
                          .offline_replicas = {}},
                         {.error = code(kc::broker_error::leader_not_available),
                          .partition        = 1,
                          .leader           = -1,
                          .leader_epoch     = -1,
                          .replicas         = {2, 1, 3},
                          .isr              = {},
                          .offline_replicas = {3}},
                     }},
            },
    };
    kc::metadata_response out;
    BOOST_TEST_REQUIRE(
        detail::decode_response(metadata_v8_frame(), 1234, out).value() == 0);
    check_metadata(out, expected);
}

// No brokers, no topics, a null cluster_id and no controller.
BOOST_AUTO_TEST_CASE(response_v8_null_cluster_id)
{
    auto const frame = bytes({
        0x00, 0x00, 0x00, 0x05, // correlation_id: 5
        0x00, 0x00, 0x00, 0x00, // throttle_time_ms: 0
        0x00, 0x00, 0x00, 0x00, // brokers: 0 entries
        0xFF, 0xFF,             // cluster_id: null (length -1)
        0xFF, 0xFF, 0xFF, 0xFF, // controller_id: -1
        0x00, 0x00, 0x00, 0x00, // topics: 0 entries
        0x80, 0x00, 0x00, 0x00, // cluster_authorized_operations: -2147483648
    });
    kc::metadata_response const expected{
        .throttle_time_ms = 0,
        .brokers          = {},
        .cluster_id       = std::nullopt,
        .controller_id    = -1,
        .topics           = {}};
    kc::metadata_response out;
    BOOST_TEST_REQUIRE(detail::decode_response(frame, 5, out).value() == 0);
    check_metadata(out, expected);
}

BOOST_AUTO_TEST_CASE(response_wrong_correlation_id)
{
    kc::metadata_response out;
    BOOST_TEST(
        detail::decode_response(metadata_v8_frame(), 1235, out) ==
        code(kc::error::correlation_mismatch));
}

BOOST_AUTO_TEST_CASE(response_byte_left_over)
{
    auto frame = metadata_v8_frame();
    frame.push_back(std::byte{0});
    kc::metadata_response out;
    BOOST_TEST(
        detail::decode_response(frame, 1234, out) ==
        code(kc::error::malformed_response));
}

BOOST_AUTO_TEST_CASE(response_every_prefix_is_malformed)
{
    auto const accepted =
        accepted_prefixes<kc::metadata_response>(metadata_v8_frame(), 1234);
    BOOST_TEST(
        accepted.empty(),
        "prefix lengths that were not rejected: " << accepted);
}

BOOST_AUTO_TEST_SUITE_END()
