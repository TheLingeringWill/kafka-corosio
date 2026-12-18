// The requests and responses that users see. Standard library only.
//
// Rules for these structs:
// - They own their data. They hold no views into a read buffer.
// - They are default-constructible, because capy::results and
//   corosio::timeout need that.
// - They keep only the useful fields. The codec still reads and skips every
//   field of the wire schema.

#ifndef KAFKA_COROSIO_MESSAGES_HPP
#define KAFKA_COROSIO_MESSAGES_HPP

#include <kafka_corosio/detail/config.hpp>

#include <cstdint>
#include <optional>
#include <string>
#include <system_error>
#include <vector>

namespace kafka_corosio {

// ---- ApiVersions (api key 18) ---------------------------------------------------

/// The versions of one API that the broker supports.
struct api_version_range
{
    std::int16_t api_key     = 0;
    std::int16_t min_version = 0;
    std::int16_t max_version = 0;
};

struct api_versions_response
{
    /// The top-level broker error code. A value of 0 means success.
    std::error_code error;
    std::vector<api_version_range> api_keys;
    std::int32_t throttle_time_ms = 0;
};

// ---- Metadata (api key 3) -------------------------------------------------------

struct metadata_request
{
    /// The topics to describe. std::nullopt means all topics.
    std::optional<std::vector<std::string>> topics;
    /// If true, the broker may create a topic that does not exist.
    bool allow_auto_topic_creation = false;
};

struct broker_info
{
    std::int32_t node_id = 0;
    std::string host;
    std::int32_t port = 0;
    std::optional<std::string> rack;
};

struct partition_info
{
    /// The broker error code for this partition. A value of 0 means success.
    std::error_code error;
    std::int32_t partition    = 0;
    std::int32_t leader       = -1;
    std::int32_t leader_epoch = -1;
    std::vector<std::int32_t> replicas;
    std::vector<std::int32_t> isr;
    std::vector<std::int32_t> offline_replicas;
};

struct topic_info
{
    /// The broker error code for this topic. A value of 0 means success.
    std::error_code error;
    std::string name;
    bool is_internal = false;
    std::vector<partition_info> partitions;
};

struct metadata_response
{
    std::int32_t throttle_time_ms = 0;
    std::vector<broker_info> brokers;
    std::optional<std::string> cluster_id;
    std::int32_t controller_id = -1;
    std::vector<topic_info> topics;
};

} // namespace kafka_corosio

#endif // KAFKA_COROSIO_MESSAGES_HPP
