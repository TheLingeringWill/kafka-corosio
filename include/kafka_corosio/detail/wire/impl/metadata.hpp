// Bodies for detail/wire/metadata.hpp. Do not include this file directly:
// it is included at the end of <kafka_corosio/detail/wire/metadata.hpp>.
//
// Source: the Kafka protocol guide, https://kafka.apache.org/44/design/protocol/
// Header schemas: see detail/wire/header.hpp. Primitive types: see detail/wire/buffer.hpp.

#ifndef KAFKA_COROSIO_DETAIL_WIRE_IMPL_METADATA_HPP
#define KAFKA_COROSIO_DETAIL_WIRE_IMPL_METADATA_HPP

// For clangd, when this file is opened on its own. In a build it is only ever
// reached through <kafka_corosio/detail/wire/metadata.hpp>, which has defined
// KAFKA_COROSIO_DETAIL_WIRE_METADATA_HPP by then, so the include never runs
// (an unguarded one would trip clang-tidy misc-header-include-cycle).
#ifndef KAFKA_COROSIO_DETAIL_WIRE_METADATA_HPP
#include <kafka_corosio/detail/wire/metadata.hpp>
#endif

#include <kafka_corosio/detail/wire/buffer.hpp>
#include <kafka_corosio/detail/wire/header.hpp>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace kafka_corosio::detail {

// The smallest wire size of each array item. A count from the wire must fit
// in the bytes left at this size, or the decoder fails before it allocates.

/// node_id INT32, host STRING (empty), port INT32, rack NULLABLE_STRING (null).
inline constexpr std::size_t metadata_broker_min_size = 4 + 2 + 4 + 2;
/// error_code INT16, name STRING (empty), is_internal BOOLEAN, [partitions] (empty),
/// topic_authorized_operations INT32.
inline constexpr std::size_t metadata_topic_min_size = 2 + 2 + 1 + 4 + 4;
/// error_code INT16, partition_index, leader_id, leader_epoch (3 x INT32), and
/// three empty INT32 arrays.
inline constexpr std::size_t metadata_partition_min_size =
    2 + (3 * 4) + (3 * 4);
/// One INT32.
inline constexpr std::size_t metadata_int32_size = 4;

// Metadata Request (Version: 8) => { ?[topics] allow_auto_topic_creation
//     include_cluster_authorized_operations include_topic_authorized_operations }
//   topics => { name }
//     name => STRING
//   allow_auto_topic_creation => BOOLEAN
//   include_cluster_authorized_operations => BOOLEAN
//   include_topic_authorized_operations => BOOLEAN
// Request header version: 1
inline std::vector<std::byte>
encode_metadata_request(
    std::int32_t correlation_id,
    std::string_view client_id,
    metadata_request const& req)
{
    byte_writer w;
    std::size_t const frame = w.begin_frame();
    write_request_header(
        w, api_key::metadata, metadata_version, correlation_id, client_id);
    if (req.topics)
    {
        w.array_length(req.topics->size());
        for (std::string const& name : *req.topics)
        {
            w.string(name);
        }
    }
    else
    {
        w.null_array(); // null means "all topics"
    }
    w.boolean(req.allow_auto_topic_creation);
    w.boolean(false); // include_cluster_authorized_operations
    w.boolean(false); // include_topic_authorized_operations
    w.end_frame(frame);
    return w.release();
}

// Metadata Response (Version: 8) => { throttle_time_ms [brokers] cluster_id controller_id
//     [topics] cluster_authorized_operations }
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
//         [isr_nodes] [offline_replicas] }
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
//
// The two *_authorized_operations fields are read and dropped.
// A braced initializer runs its parts in order, so the helpers below read the
// fields in wire order.

/// Reads one [INT32] array.
[[nodiscard]] inline std::vector<std::int32_t>
decode_metadata_int32_array(byte_reader& r)
{
    return r.array(
        metadata_int32_size, [](byte_reader& in) { return in.i32(); });
}

/// Reads one item of `brokers`.
[[nodiscard]] inline broker_info
decode_metadata_broker(byte_reader& r)
{
    return broker_info{
        .node_id = r.i32(),
        .host    = r.string(),
        .port    = r.i32(),
        .rack    = r.nullable_string()};
}

/// Reads one item of `partitions`.
[[nodiscard]] inline partition_info
decode_metadata_partition(byte_reader& r)
{
    return partition_info{
        .error            = make_broker_error_code(r.i16()),
        .partition        = r.i32(),                        // partition_index
        .leader           = r.i32(),                        // leader_id
        .leader_epoch     = r.i32(),                        // leader_epoch
        .replicas         = decode_metadata_int32_array(r), // replica_nodes
        .isr              = decode_metadata_int32_array(r), // isr_nodes
        .offline_replicas = decode_metadata_int32_array(r), // offline_replicas
    };
}

/// Reads one item of `topics`.
[[nodiscard]] inline topic_info
decode_metadata_topic(byte_reader& r)
{
    topic_info topic{
        .error       = make_broker_error_code(r.i16()),
        .name        = r.string(),
        .is_internal = r.boolean(),
        .partitions =
            r.array(metadata_partition_min_size, decode_metadata_partition),
    };
    static_cast<void>(r.i32()); // topic_authorized_operations
    return topic;
}

inline std::error_code
decode_response(
    std::span<std::byte const> frame,
    std::int32_t correlation_id,
    metadata_response& out)
{
    byte_reader r(frame);
    if (auto const ec = read_response_header(r, correlation_id))
    {
        return ec;
    }

    metadata_response resp{
        .throttle_time_ms = r.i32(),
        .brokers    = r.array(metadata_broker_min_size, decode_metadata_broker),
        .cluster_id = r.nullable_string(),
        .controller_id = r.i32(),
        .topics = r.array(metadata_topic_min_size, decode_metadata_topic),
    };
    static_cast<void>(r.i32()); // cluster_authorized_operations

    if (!r.done())
    {
        return make_error_code(error::malformed_response);
    }
    out = std::move(resp);
    return {};
}

} // namespace kafka_corosio::detail

#endif // KAFKA_COROSIO_DETAIL_WIRE_IMPL_METADATA_HPP
