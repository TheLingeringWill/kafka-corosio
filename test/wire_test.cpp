// Unit tests for the Kafka codec in detail/wire/: byte_writer, byte_reader, and
// the ApiVersions v2 and Metadata v8 encoders and decoders.
//
// No network. The responses are built with byte_writer or written as hex bytes.
// The hex bytes pin the byte order, so a bug shared by the writer and the reader
// cannot hide.

#include <kafka_corosio/detail/wire/api_versions.hpp>
#include <kafka_corosio/detail/wire/buffer.hpp>
#include <kafka_corosio/detail/wire/header.hpp>
#include <kafka_corosio/detail/wire/metadata.hpp>
#include <kafka_corosio/detail/wire/protocol.hpp>
#include <kafka_corosio/error.hpp>
#include <kafka_corosio/messages.hpp>

#include <boost/test/unit_test.hpp>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

namespace kc = kafka_corosio;
namespace kd = kafka_corosio::detail;

using bytes = std::vector<std::byte>;
using ints  = std::vector<std::int32_t>;

namespace {

constexpr std::string_view hex_digits = "0123456789abcdef";

/// Formats bytes as lowercase hex pairs separated by spaces: "00 12 ff".
std::string
hex(std::span<std::byte const> data)
{
    std::string s;
    for (std::byte const b : data)
    {
        if (!s.empty())
        {
            s += ' ';
        }
        auto const v = std::to_integer<std::size_t>(b);
        s += hex_digits.at(v / 16);
        s += hex_digits.at(v % 16);
    }
    return s;
}

/// Parses the format of hex(): "00 12 ff".
bytes
from_hex(std::string_view text)
{
    bytes out;
    for (std::size_t i = 0; i + 1 < text.size(); i += 3)
    {
        std::size_t const high = hex_digits.find(text.at(i));
        std::size_t const low  = hex_digits.find(text.at(i + 1));
        out.push_back(static_cast<std::byte>((high * 16) + low));
    }
    return out;
}

/// The size prefix of an encoded frame.
std::int32_t
size_prefix(bytes const& frame)
{
    return kd::load_i32(std::span<std::byte const>(frame).first<4>());
}

std::error_code
malformed()
{
    return make_error_code(kc::error::malformed_response);
}

std::error_code
mismatch()
{
    return make_error_code(kc::error::correlation_mismatch);
}

std::error_code
broker(kc::broker_error e)
{
    return make_error_code(e);
}

/// Appends `n` zero bytes, so that a hostile count has some bytes to look at.
void
pad(kd::byte_writer& w, std::size_t n)
{
    for (std::size_t i = 0; i < n; ++i)
    {
        w.i8(0);
    }
}

// ---- ApiVersions responses ----------------------------------------------------------

constexpr std::int32_t api_versions_id = 42;

/// An ApiVersions v2 response frame (no size prefix) with two api_keys entries.
bytes
api_versions_frame(std::int16_t error_code, bool with_throttle)
{
    kd::byte_writer w;
    w.i32(api_versions_id); // correlation_id
    w.i16(error_code);      // error_code
    w.array_length(2);      // api_keys
    w.i16(18);              //   api_key
    w.i16(0);               //   min_version
    w.i16(4);               //   max_version
    w.i16(3);
    w.i16(1);
    w.i16(13);
    if (with_throttle)
    {
        w.i32(100); // throttle_time_ms
    }
    return w.release();
}

// ---- Metadata responses -------------------------------------------------------------

constexpr std::int32_t metadata_id = 77;

void
write_sample_brokers(kd::byte_writer& w)
{
    w.array_length(2);
    w.i32(1); // node_id
    w.string("h1");
    w.i32(9092);
    w.nullable_string("r1");
    w.i32(2);
    w.string("host2");
    w.i32(9093);
    w.nullable_string(std::nullopt);
}

void
write_sample_topics(kd::byte_writer& w)
{
    w.array_length(2);
    // Topic "orders": two partitions.
    w.i16(0);
    w.string("orders");
    w.boolean(false);
    w.array_length(2);
    w.i16(0);          // error_code
    w.i32(0);          // partition_index
    w.i32(1);          // leader_id
    w.i32(5);          // leader_epoch
    w.array_length(2); // replica_nodes
    w.i32(1);
    w.i32(2);
    w.array_length(1); // isr_nodes
    w.i32(1);
    w.array_length(0); // offline_replicas
    w.i16(5);          // error_code: LEADER_NOT_AVAILABLE
    w.i32(1);
    w.i32(-1);
    w.i32(6);
    w.array_length(2);
    w.i32(2);
    w.i32(1);
    w.array_length(0);
    w.array_length(1);
    w.i32(2);
    w.i32(123); // topic_authorized_operations
    // Topic "missing": UNKNOWN_TOPIC_OR_PARTITION, internal, no partitions.
    w.i16(3);
    w.string("missing");
    w.boolean(true);
    w.array_length(0);
    w.i32(456);
}

/// A Metadata v8 response frame (no size prefix) with distinct values in every field.
bytes
metadata_frame(std::optional<std::string_view> cluster_id)
{
    kd::byte_writer w;
    w.i32(metadata_id); // correlation_id
    w.i32(11);          // throttle_time_ms
    write_sample_brokers(w);
    w.nullable_string(cluster_id);
    w.i32(2); // controller_id
    write_sample_topics(w);
    w.i32(789); // cluster_authorized_operations
    return w.release();
}

/// Writes a Metadata v8 response up to the replica_nodes count of its only partition.
void
write_metadata_until_replicas(kd::byte_writer& w)
{
    w.i32(metadata_id);
    w.i32(0);          // throttle_time_ms
    w.array_length(0); // brokers
    w.nullable_string(std::nullopt);
    w.i32(1);          // controller_id
    w.array_length(1); // topics
    w.i16(0);
    w.string("t");
    w.boolean(false);
    w.array_length(1); // partitions
    w.i16(0);
    w.i32(0);
    w.i32(1);
    w.i32(0);
}

std::error_code
decode_metadata(std::span<std::byte const> frame)
{
    kc::metadata_response resp;
    return kd::decode_response(frame, metadata_id, resp);
}

std::error_code
decode_api_versions(std::span<std::byte const> frame)
{
    kc::api_versions_response resp;
    return kd::decode_response(frame, api_versions_id, resp);
}

} // namespace

// =====================================================================================
BOOST_AUTO_TEST_SUITE(buffer)

BOOST_AUTO_TEST_CASE(writer_integers_are_big_endian)
{
    kd::byte_writer w;
    w.i8(-2);
    w.i16(0x0102);
    w.i16(-2);
    w.i32(0x01020304);
    w.i32(-2);
    w.i64(0x0102030405060708);
    w.boolean(true);
    w.boolean(false);
    BOOST_TEST(
        hex(w.bytes()) ==
        "fe 01 02 ff fe 01 02 03 04 ff ff ff fe "
        "01 02 03 04 05 06 07 08 01 00");
}

BOOST_AUTO_TEST_CASE(reader_integers_are_big_endian)
{
    bytes const data = from_hex(
        "fe 01 02 ff fe 01 02 03 04 ff ff ff fe 01 02 03 04 05 06 07 08 "
        "80 00 00 00 00 00 00 00");
    kd::byte_reader r(data);
    BOOST_TEST(r.i8() == -2);
    BOOST_TEST(r.i16() == 0x0102);
    BOOST_TEST(r.i16() == -2);
    BOOST_TEST(r.i32() == 0x01020304);
    BOOST_TEST(r.i32() == -2);
    BOOST_TEST(r.i64() == 0x0102030405060708);
    BOOST_TEST(r.i64() == INT64_MIN);
    BOOST_TEST(r.done());
}

BOOST_AUTO_TEST_CASE(reader_boolean_takes_any_non_zero_byte_as_true)
{
    bytes const data = from_hex("00 01 02 ff");
    kd::byte_reader r(data);
    BOOST_TEST(!r.boolean());
    BOOST_TEST(r.boolean());
    BOOST_TEST(r.boolean());
    BOOST_TEST(r.boolean());
    BOOST_TEST(r.done());
}

BOOST_AUTO_TEST_CASE(writer_strings_and_arrays)
{
    kd::byte_writer w;
    w.string("ab");
    w.string("");
    w.nullable_string(std::nullopt);
    w.nullable_string("c");
    w.array_length(3);
    w.null_array();
    BOOST_TEST(
        hex(w.bytes()) ==
        "00 02 61 62 00 00 ff ff 00 01 63 00 00 00 03 ff ff ff ff");
}

BOOST_AUTO_TEST_CASE(writer_rejects_a_string_longer_than_int16)
{
    kd::byte_writer w;
    std::string const longest(32767, 'x');
    w.string(longest);
    BOOST_TEST(w.bytes().size() == 2U + 32767U);
    BOOST_TEST(hex(w.bytes().first(3)) == "7f ff 78");

    std::string const too_long(32768, 'x');
    BOOST_CHECK_THROW(w.string(too_long), std::length_error);
    BOOST_CHECK_THROW(w.nullable_string(too_long), std::length_error);
    BOOST_TEST(w.bytes().size() == 2U + 32767U); // nothing written
}

BOOST_AUTO_TEST_CASE(writer_frame_backpatches_the_size)
{
    kd::byte_writer w;
    w.i8(0x55); // bytes before the frame are not counted
    std::size_t const at = w.begin_frame();
    w.i16(0x0102);
    w.string("a");
    w.end_frame(at);
    BOOST_TEST(hex(w.bytes()) == "55 00 00 00 05 01 02 00 01 61");

    kd::byte_writer empty;
    std::size_t const at2 = empty.begin_frame();
    empty.end_frame(at2);
    BOOST_TEST(hex(empty.bytes()) == "00 00 00 00");
    BOOST_CHECK_THROW(empty.end_frame(1), std::out_of_range);
}

BOOST_AUTO_TEST_CASE(writer_release_empties_the_writer)
{
    kd::byte_writer w;
    w.i16(1);
    bytes const out = w.release();
    BOOST_TEST(out.size() == 2U);
    BOOST_TEST(w.bytes().empty());
}

BOOST_AUTO_TEST_CASE(reader_strings)
{
    bytes const data = from_hex("00 02 61 62 00 00 ff ff 00 01 63");
    kd::byte_reader r(data);
    BOOST_TEST(r.string() == "ab");
    BOOST_TEST(r.string().empty());
    BOOST_TEST(!r.nullable_string().has_value());
    BOOST_TEST(r.nullable_string().value_or("<null>") == "c");
    BOOST_TEST(r.done());
}

BOOST_AUTO_TEST_CASE(reader_rejects_a_negative_string_length)
{
    for (std::string_view const text : {"ff ff", "ff fe", "80 00"})
    {
        bytes const data = from_hex(text);
        kd::byte_reader r(data);
        BOOST_TEST(r.string().empty());
        BOOST_TEST(!r.ok());
    }
    // NULLABLE_STRING: -1 is null, below -1 is malformed.
    for (std::string_view const text : {"ff fe", "80 00"})
    {
        bytes const data = from_hex(text);
        kd::byte_reader r(data);
        BOOST_TEST(!r.nullable_string().has_value());
        BOOST_TEST(!r.ok());
    }
}

BOOST_AUTO_TEST_CASE(reader_rejects_a_string_longer_than_the_bytes_left)
{
    bytes const data = from_hex("7f ff 61 62 63");
    kd::byte_reader r(data);
    BOOST_TEST(r.string().empty());
    BOOST_TEST(!r.ok());

    bytes const data2 = from_hex("00 04 61 62 63");
    kd::byte_reader r2(data2);
    BOOST_TEST(!r2.nullable_string().has_value());
    BOOST_TEST(!r2.ok());
}

BOOST_AUTO_TEST_CASE(reader_failure_sticks)
{
    bytes const data = from_hex("01 02 03");
    kd::byte_reader r(data);
    BOOST_TEST(r.i32() == 0); // 3 bytes left: fails
    BOOST_TEST(!r.ok());
    BOOST_TEST(r.i8() == 0); // bytes are left, but the reader stays failed
    BOOST_TEST(!r.boolean());
    BOOST_TEST(r.string().empty());
    BOOST_TEST(!r.nullable_string().has_value());
    BOOST_TEST(r.array_length(1) == 0U);
    BOOST_TEST(r.remaining() == 0U);
    BOOST_TEST(!r.ok());
    BOOST_TEST(!r.done());
}

BOOST_AUTO_TEST_CASE(reader_done_needs_every_byte)
{
    bytes const data = from_hex("00 01 02");
    kd::byte_reader r(data);
    BOOST_TEST(r.i16() == 1);
    BOOST_TEST(r.ok());
    BOOST_TEST(!r.done());
    BOOST_TEST(r.remaining() == 1U);
}

BOOST_AUTO_TEST_CASE(reader_array_length_checks_the_bytes_left)
{
    // 2 items of 4 bytes fit in 8 bytes.
    bytes const ok_data = from_hex("00 00 00 02 00 00 00 00 00 00 00 00");
    kd::byte_reader ok_reader(ok_data);
    BOOST_TEST(ok_reader.array_length(4) == 2U);
    BOOST_TEST(ok_reader.ok());

    // 3 items of 4 bytes do not.
    bytes const short_data = from_hex("00 00 00 03 00 00 00 00 00 00 00 00");
    kd::byte_reader short_reader(short_data);
    BOOST_TEST(short_reader.array_length(4) == 0U);
    BOOST_TEST(!short_reader.ok());

    // A minimum size of 0 is taken as 1.
    bytes const zero_data = from_hex("00 00 00 02 00");
    kd::byte_reader zero_reader(zero_data);
    BOOST_TEST(zero_reader.array_length(0) == 0U);
    BOOST_TEST(!zero_reader.ok());
}

BOOST_AUTO_TEST_CASE(reader_array_length_rejects_hostile_counts)
{
    // -1 (an ARRAY is not nullable), other negative counts, and the largest count.
    for (std::string_view const count :
         {"ff ff ff ff", "ff ff ff fe", "80 00 00 00", "7f ff ff ff"})
    {
        kd::byte_writer w;
        w.raw(from_hex(count));
        pad(w, 64);
        kd::byte_reader r(w.bytes());
        BOOST_TEST(r.array_length(1) == 0U);
        BOOST_TEST(!r.ok());
    }
}

BOOST_AUTO_TEST_CASE(reader_array_reads_items_and_stops_on_failure)
{
    bytes const data = from_hex("00 00 00 02 00 00 00 07 ff ff ff f9");
    kd::byte_reader r(data);
    auto const items = r.array(4, [](kd::byte_reader& in) { return in.i32(); });
    BOOST_TEST(items == (ints{7, -7}), boost::test_tools::per_element());
    BOOST_TEST(r.done());

    // A hostile count fails before the vector is allocated: the result is empty.
    bytes const hostile = from_hex("7f ff ff ff 00 00 00 07");
    kd::byte_reader r2(hostile);
    std::size_t calls = 0;
    auto const none   = r2.array(4, [&calls](kd::byte_reader& in) {
        ++calls;
        return in.i32();
    });
    BOOST_TEST(none.empty());
    BOOST_TEST(none.capacity() == 0U);
    BOOST_TEST(calls == 0U);
    BOOST_TEST(!r2.ok());
}

BOOST_AUTO_TEST_SUITE_END()

// =====================================================================================
BOOST_AUTO_TEST_SUITE(api_versions)

BOOST_AUTO_TEST_CASE(encode_request)
{
    bytes const frame = kd::encode_api_versions_request(7, "c");
    // size, api_key 18, api_version 2, correlation_id 7, client_id "c", empty body
    BOOST_TEST(hex(frame) == "00 00 00 0b 00 12 00 02 00 00 00 07 00 01 63");
    BOOST_TEST(
        size_prefix(frame) == static_cast<std::int32_t>(frame.size() - 4));
}

BOOST_AUTO_TEST_CASE(encode_request_with_empty_client_id)
{
    bytes const frame = kd::encode_api_versions_request(-1, "");
    // An empty client_id is a string of length 0, not null.
    BOOST_TEST(hex(frame) == "00 00 00 0a 00 12 00 02 ff ff ff ff 00 00");
}

BOOST_AUTO_TEST_CASE(decode_from_hex)
{
    // correlation_id 42, error_code 0, one api_keys entry (18, 0..3), throttle_time_ms 100
    bytes const frame =
        from_hex("00 00 00 2a 00 00 00 00 00 01 00 12 00 00 00 03 00 00 00 64");
    kc::api_versions_response resp;
    BOOST_TEST(kd::decode_response(frame, 42, resp) == std::error_code{});
    BOOST_TEST(resp.error == std::error_code{});
    BOOST_TEST_REQUIRE(resp.api_keys.size() == 1U);
    BOOST_TEST(resp.api_keys.at(0).api_key == 18);
    BOOST_TEST(resp.api_keys.at(0).min_version == 0);
    BOOST_TEST(resp.api_keys.at(0).max_version == 3);
    BOOST_TEST(resp.throttle_time_ms == 100);
}

BOOST_AUTO_TEST_CASE(decode_v2_response)
{
    bytes const frame = api_versions_frame(0, true);
    kc::api_versions_response resp;
    BOOST_TEST(
        kd::decode_response(frame, api_versions_id, resp) == std::error_code{});
    BOOST_TEST(resp.error == std::error_code{}); // code 0: a default error_code
    BOOST_TEST(resp.throttle_time_ms == 100);
    BOOST_TEST_REQUIRE(resp.api_keys.size() == 2U);
    BOOST_TEST(resp.api_keys.at(0).api_key == 18);
    BOOST_TEST(resp.api_keys.at(0).min_version == 0);
    BOOST_TEST(resp.api_keys.at(0).max_version == 4);
    BOOST_TEST(resp.api_keys.at(1).api_key == 3);
    BOOST_TEST(resp.api_keys.at(1).min_version == 1);
    BOOST_TEST(resp.api_keys.at(1).max_version == 13);
}

BOOST_AUTO_TEST_CASE(decode_broker_error)
{
    // A broker error is not a decode error: it goes into resp.error.
    bytes const frame = api_versions_frame(7, true);
    kc::api_versions_response resp;
    BOOST_TEST(
        kd::decode_response(frame, api_versions_id, resp) == std::error_code{});
    BOOST_TEST(resp.error == broker(kc::broker_error::request_timed_out));
    BOOST_TEST(resp.api_keys.size() == 2U);

    // A code that broker_error does not list still works.
    bytes const other = api_versions_frame(87, true);
    BOOST_TEST(
        kd::decode_response(other, api_versions_id, resp) == std::error_code{});
    BOOST_TEST(resp.error.value() == 87);
    BOOST_TEST(
        (&resp.error.category() ==
         &broker(kc::broker_error::request_timed_out).category()));
}

BOOST_AUTO_TEST_CASE(broker_code_zero_is_a_default_error_code)
{
    BOOST_TEST(kd::make_broker_error_code(0) == std::error_code{});
    BOOST_TEST(
        kd::make_broker_error_code(3) ==
        broker(kc::broker_error::unknown_topic_or_partition));
    BOOST_TEST(
        kd::make_broker_error_code(-1) ==
        broker(kc::broker_error::unknown_server_error));
}

BOOST_AUTO_TEST_CASE(decode_v0_body_with_unsupported_version)
{
    // The broker does not support v2: error code 35 and the v0 body (no throttle_time_ms).
    bytes const frame = api_versions_frame(35, false);
    kc::api_versions_response resp;
    BOOST_TEST(
        kd::decode_response(frame, api_versions_id, resp) == std::error_code{});
    BOOST_TEST(resp.error == broker(kc::broker_error::unsupported_version));
    BOOST_TEST(resp.api_keys.size() == 2U);
    BOOST_TEST(resp.throttle_time_ms == 0);
}

BOOST_AUTO_TEST_CASE(decode_v2_body_with_unsupported_version)
{
    // Error code 35 with the full v2 body (with throttle_time_ms) is accepted too.
    bytes const frame = api_versions_frame(35, true);
    kc::api_versions_response resp;
    BOOST_TEST(
        kd::decode_response(frame, api_versions_id, resp) == std::error_code{});
    BOOST_TEST(resp.error == broker(kc::broker_error::unsupported_version));
    BOOST_TEST(resp.api_keys.size() == 2U);
    BOOST_TEST(resp.throttle_time_ms == 100);
}

BOOST_AUTO_TEST_CASE(v0_body_needs_unsupported_version)
{
    BOOST_TEST(
        decode_api_versions(api_versions_frame(0, false)) == malformed());
    BOOST_TEST(
        decode_api_versions(api_versions_frame(7, false)) == malformed());
}

BOOST_AUTO_TEST_CASE(every_prefix_is_malformed)
{
    bytes const frame = api_versions_frame(0, true);
    std::span<std::byte const> const all(frame);
    for (std::size_t n = 0; n < frame.size(); ++n)
    {
        BOOST_TEST_CONTEXT("prefix of " << n << " bytes")
        {
            BOOST_TEST(decode_api_versions(all.first(n)) == malformed());
        }
    }
}

BOOST_AUTO_TEST_CASE(every_prefix_with_unsupported_version)
{
    // With error code 35, the frame without throttle_time_ms is a valid v0
    // body. Every other strict prefix is malformed.
    bytes const frame = api_versions_frame(35, true);
    std::span<std::byte const> const all(frame);
    for (std::size_t n = 0; n < frame.size(); ++n)
    {
        BOOST_TEST_CONTEXT("prefix of " << n << " bytes")
        {
            auto const expected =
                n == frame.size() - 4 ? std::error_code{} : malformed();
            BOOST_TEST(decode_api_versions(all.first(n)) == expected);
        }
    }
}

BOOST_AUTO_TEST_CASE(trailing_byte_is_malformed)
{
    bytes frame = api_versions_frame(0, true);
    frame.push_back(std::byte{0});
    BOOST_TEST(decode_api_versions(frame) == malformed());

    bytes v0 = api_versions_frame(35, false);
    v0.push_back(std::byte{0});
    BOOST_TEST(decode_api_versions(v0) == malformed());
}

BOOST_AUTO_TEST_CASE(wrong_correlation_id)
{
    bytes const frame = api_versions_frame(0, true);
    kc::api_versions_response resp;
    BOOST_TEST(
        kd::decode_response(frame, api_versions_id + 1, resp) == mismatch());

    // The id is checked before the body.
    bytes const garbage = from_hex("00 00 00 01 ff");
    BOOST_TEST(kd::decode_response(garbage, 2, resp) == mismatch());
}

BOOST_AUTO_TEST_CASE(failure_leaves_out_unchanged)
{
    kc::api_versions_response resp;
    resp.throttle_time_ms = 99;
    resp.api_keys.push_back({});
    bytes const frame = api_versions_frame(0, false);
    BOOST_TEST(
        kd::decode_response(frame, api_versions_id, resp) == malformed());
    BOOST_TEST(resp.throttle_time_ms == 99);
    BOOST_TEST(resp.api_keys.size() == 1U);
}

BOOST_AUTO_TEST_CASE(hostile_api_keys_count)
{
    for (std::int32_t const count : {INT32_MAX, 12, -1, -2, INT32_MIN})
    {
        BOOST_TEST_CONTEXT("count " << count)
        {
            kd::byte_writer w;
            w.i32(api_versions_id);
            w.i16(0);
            w.i32(count);
            pad(w, 64); // 64 bytes hold at most 10 items of 6 bytes
            BOOST_TEST(decode_api_versions(w.bytes()) == malformed());
        }
    }
}

BOOST_AUTO_TEST_CASE(supports_checks_key_and_range)
{
    kc::api_versions_response versions;
    versions.api_keys = {
        {.api_key = 18, .min_version = 0, .max_version = 4},
        {.api_key = 3, .min_version = 1, .max_version = 13}};
    BOOST_TEST(kd::supports(versions, kd::api_key::api_versions, 2));
    BOOST_TEST(
        kd::supports(
            versions, kd::api_key::api_versions, 0)); // min is inclusive
    BOOST_TEST(
        kd::supports(
            versions, kd::api_key::api_versions, 4)); // max is inclusive
    BOOST_TEST(!kd::supports(versions, kd::api_key::api_versions, 5));
    BOOST_TEST(kd::supports(versions, kd::api_key::metadata, 8));
    BOOST_TEST(!kd::supports(versions, kd::api_key::metadata, 0));
    BOOST_TEST(!kd::supports(versions, kd::api_key::metadata, 14));
    BOOST_TEST(!kd::supports(versions, kd::api_key::produce, 0)); // not listed
    BOOST_TEST(
        !kd::supports(kc::api_versions_response{}, kd::api_key::metadata, 8));
}

BOOST_AUTO_TEST_SUITE_END()

// =====================================================================================
BOOST_AUTO_TEST_SUITE(metadata)

BOOST_AUTO_TEST_CASE(encode_request_all_topics)
{
    bytes const frame =
        kd::encode_metadata_request(7, "c", kc::metadata_request{});
    // size, api_key 3, api_version 8, correlation_id 7, client_id "c",
    // topics null, allow_auto_topic_creation false, the two include_* flags false
    BOOST_TEST(
        hex(frame) ==
        "00 00 00 12 00 03 00 08 00 00 00 07 00 01 63 "
        "ff ff ff ff 00 00 00");
    BOOST_TEST(
        size_prefix(frame) == static_cast<std::int32_t>(frame.size() - 4));
}

BOOST_AUTO_TEST_CASE(encode_request_empty_topic_list)
{
    kc::metadata_request req;
    req.topics.emplace();
    bytes const frame = kd::encode_metadata_request(7, "c", req);
    BOOST_TEST(
        hex(frame) ==
        "00 00 00 12 00 03 00 08 00 00 00 07 00 01 63 "
        "00 00 00 00 00 00 00");
    BOOST_TEST(
        size_prefix(frame) == static_cast<std::int32_t>(frame.size() - 4));
}

BOOST_AUTO_TEST_CASE(encode_request_two_topics)
{
    kc::metadata_request req;
    req.topics                    = std::vector<std::string>{"a", "bc"};
    req.allow_auto_topic_creation = true;
    bytes const frame = kd::encode_metadata_request(0x01020304, "id", req);
    BOOST_TEST(
        hex(frame) ==
        "00 00 00 1a 00 03 00 08 01 02 03 04 00 02 69 64 "
        "00 00 00 02 00 01 61 00 02 62 63 01 00 00");
    BOOST_TEST(
        size_prefix(frame) == static_cast<std::int32_t>(frame.size() - 4));
}

BOOST_AUTO_TEST_CASE(encode_request_rejects_a_long_topic_name)
{
    kc::metadata_request req;
    req.topics = std::vector<std::string>{std::string(32768, 't')};
    BOOST_CHECK_THROW(
        static_cast<void>(kd::encode_metadata_request(1, "c", req)),
        std::length_error);
}

BOOST_AUTO_TEST_CASE(decode_brokers_and_cluster)
{
    bytes const frame = metadata_frame("cluster-x");
    kc::metadata_response resp;
    BOOST_TEST_REQUIRE(
        kd::decode_response(frame, metadata_id, resp) == std::error_code{});
    BOOST_TEST(resp.throttle_time_ms == 11);
    BOOST_TEST(resp.cluster_id.value_or("<null>") == "cluster-x");
    BOOST_TEST(resp.controller_id == 2);
    BOOST_TEST_REQUIRE(resp.brokers.size() == 2U);
    BOOST_TEST(resp.brokers.at(0).node_id == 1);
    BOOST_TEST(resp.brokers.at(0).host == "h1");
    BOOST_TEST(resp.brokers.at(0).port == 9092);
    BOOST_TEST(resp.brokers.at(0).rack.value_or("<null>") == "r1");
    BOOST_TEST(resp.brokers.at(1).node_id == 2);
    BOOST_TEST(resp.brokers.at(1).host == "host2");
    BOOST_TEST(resp.brokers.at(1).port == 9093);
    BOOST_TEST(!resp.brokers.at(1).rack.has_value());
}

BOOST_AUTO_TEST_CASE(decode_topics)
{
    bytes const frame = metadata_frame("cluster-x");
    kc::metadata_response resp;
    BOOST_TEST_REQUIRE(
        kd::decode_response(frame, metadata_id, resp) == std::error_code{});
    BOOST_TEST_REQUIRE(resp.topics.size() == 2U);
    kc::topic_info const& orders = resp.topics.at(0);
    BOOST_TEST(orders.error == std::error_code{});
    BOOST_TEST(orders.name == "orders");
    BOOST_TEST(!orders.is_internal);
    BOOST_TEST(orders.partitions.size() == 2U);
    kc::topic_info const& missing = resp.topics.at(1);
    BOOST_TEST(
        missing.error == broker(kc::broker_error::unknown_topic_or_partition));
    BOOST_TEST(missing.name == "missing");
    BOOST_TEST(missing.is_internal);
    BOOST_TEST(missing.partitions.empty());
}

BOOST_AUTO_TEST_CASE(decode_partitions)
{
    bytes const frame = metadata_frame("cluster-x");
    kc::metadata_response resp;
    BOOST_TEST_REQUIRE(
        kd::decode_response(frame, metadata_id, resp) == std::error_code{});
    BOOST_TEST_REQUIRE(resp.topics.size() == 2U);
    BOOST_TEST_REQUIRE(resp.topics.at(0).partitions.size() == 2U);
    kc::partition_info const& p0 = resp.topics.at(0).partitions.at(0);
    BOOST_TEST(p0.error == std::error_code{});
    BOOST_TEST(p0.partition == 0);
    BOOST_TEST(p0.leader == 1);
    BOOST_TEST(p0.leader_epoch == 5);
    BOOST_TEST(p0.replicas == (ints{1, 2}), boost::test_tools::per_element());
    BOOST_TEST(p0.isr == (ints{1}), boost::test_tools::per_element());
    BOOST_TEST(p0.offline_replicas.empty());
    kc::partition_info const& p1 = resp.topics.at(0).partitions.at(1);
    BOOST_TEST(p1.error == broker(kc::broker_error::leader_not_available));
    BOOST_TEST(p1.partition == 1);
    BOOST_TEST(p1.leader == -1);
    BOOST_TEST(p1.leader_epoch == 6);
    BOOST_TEST(p1.replicas == (ints{2, 1}), boost::test_tools::per_element());
    BOOST_TEST(p1.isr.empty());
    BOOST_TEST(
        p1.offline_replicas == (ints{2}), boost::test_tools::per_element());
}

BOOST_AUTO_TEST_CASE(decode_null_cluster_id)
{
    bytes const frame = metadata_frame(std::nullopt);
    kc::metadata_response resp;
    BOOST_TEST_REQUIRE(
        kd::decode_response(frame, metadata_id, resp) == std::error_code{});
    BOOST_TEST(!resp.cluster_id.has_value());
    BOOST_TEST(resp.controller_id == 2);
    BOOST_TEST(resp.topics.size() == 2U);
}

BOOST_AUTO_TEST_CASE(every_prefix_is_malformed)
{
    bytes const frame = metadata_frame("cluster-x");
    std::span<std::byte const> const all(frame);
    for (std::size_t n = 0; n < frame.size(); ++n)
    {
        BOOST_TEST_CONTEXT("prefix of " << n << " bytes")
        {
            BOOST_TEST(decode_metadata(all.first(n)) == malformed());
        }
    }
}

BOOST_AUTO_TEST_CASE(trailing_byte_is_malformed)
{
    bytes frame = metadata_frame("cluster-x");
    frame.push_back(std::byte{0});
    BOOST_TEST(decode_metadata(frame) == malformed());
}

BOOST_AUTO_TEST_CASE(wrong_correlation_id)
{
    bytes const frame = metadata_frame("cluster-x");
    kc::metadata_response resp;
    BOOST_TEST(kd::decode_response(frame, metadata_id - 1, resp) == mismatch());
    BOOST_TEST(resp.topics.empty()); // out is unchanged
}

BOOST_AUTO_TEST_CASE(hostile_brokers)
{
    auto const brokers = [](std::int32_t count) {
        kd::byte_writer w;
        w.i32(metadata_id);
        w.i32(0); // throttle_time_ms
        w.i32(count);
        pad(w, 64);
        return w.release();
    };
    for (std::int32_t const count : {INT32_MAX, 8, -1, INT32_MIN})
    {
        BOOST_TEST_CONTEXT("brokers count " << count)
        {
            BOOST_TEST(decode_metadata(brokers(count)) == malformed());
        }
    }
}

BOOST_AUTO_TEST_CASE(hostile_strings)
{
    // host: length 32767 with 64 bytes left, and -1 (STRING is not nullable).
    // rack and cluster_id: -2.
    auto const broker_with = [](std::int16_t host_length,
                                std::int16_t rack_length) {
        kd::byte_writer w;
        w.i32(metadata_id);
        w.i32(0);
        w.array_length(1);
        w.i32(1); // node_id
        w.i16(host_length);
        if (host_length >= 0)
        {
            w.raw(bytes(static_cast<std::size_t>(host_length)));
        }
        w.i32(9092);
        w.i16(rack_length);
        pad(w, 64);
        return w.release();
    };
    BOOST_TEST(decode_metadata(broker_with(INT16_MAX, -1)) == malformed());
    BOOST_TEST(decode_metadata(broker_with(-1, -1)) == malformed());
    BOOST_TEST(decode_metadata(broker_with(0, -2)) == malformed());

    kd::byte_writer w;
    w.i32(metadata_id);
    w.i32(0);
    w.array_length(0);
    w.i16(-2); // cluster_id
    pad(w, 64);
    BOOST_TEST(decode_metadata(w.bytes()) == malformed());
}

BOOST_AUTO_TEST_CASE(hostile_topic_name_and_partitions)
{
    auto const topic_with = [](std::int16_t name_length,
                               std::int32_t partitions) {
        kd::byte_writer w;
        w.i32(metadata_id);
        w.i32(0);
        w.array_length(0);
        w.nullable_string(std::nullopt);
        w.i32(1);
        w.array_length(1);
        w.i16(0);
        w.i16(name_length);
        w.boolean(false);
        w.i32(partitions);
        pad(w, 64);
        return w.release();
    };
    BOOST_TEST(
        decode_metadata(topic_with(-1, 0)) == malformed()); // name is a STRING
    BOOST_TEST(decode_metadata(topic_with(INT16_MAX, 0)) == malformed());
    BOOST_TEST(decode_metadata(topic_with(0, INT32_MAX)) == malformed());
    BOOST_TEST(decode_metadata(topic_with(0, -1)) == malformed());
    BOOST_TEST(decode_metadata(topic_with(0, 3)) == malformed()); // 3 x 26 > 64
}

BOOST_AUTO_TEST_CASE(hostile_replica_counts)
{
    for (std::int32_t const count : {INT32_MAX, 17, -1, INT32_MIN})
    {
        BOOST_TEST_CONTEXT("replica_nodes count " << count)
        {
            kd::byte_writer w;
            write_metadata_until_replicas(w);
            w.i32(count);
            pad(w, 64); // 64 bytes hold at most 16 INT32 values
            BOOST_TEST(decode_metadata(w.bytes()) == malformed());
        }
    }
}

BOOST_AUTO_TEST_CASE(minimal_valid_partition)
{
    // The same prefix as hostile_replica_counts, finished correctly.
    kd::byte_writer w;
    write_metadata_until_replicas(w);
    w.array_length(0); // replica_nodes
    w.array_length(0); // isr_nodes
    w.array_length(0); // offline_replicas
    w.i32(0);          // topic_authorized_operations
    w.i32(0);          // cluster_authorized_operations
    kc::metadata_response resp;
    BOOST_TEST_REQUIRE(
        kd::decode_response(w.bytes(), metadata_id, resp) == std::error_code{});
    BOOST_TEST_REQUIRE(resp.topics.size() == 1U);
    BOOST_TEST(resp.topics.at(0).name == "t");
    BOOST_TEST(resp.topics.at(0).partitions.size() == 1U);
}

BOOST_AUTO_TEST_SUITE_END()
