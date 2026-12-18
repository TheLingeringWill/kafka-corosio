// Error codes: the errors this library detects, and the error codes a broker sends.
//
// Standard library only: the codec in detail/wire/ uses this header.

#ifndef KAFKA_COROSIO_ERROR_HPP
#define KAFKA_COROSIO_ERROR_HPP

#include <kafka_corosio/detail/config.hpp>

#include <cstdint>
#include <system_error>
#include <type_traits>

namespace kafka_corosio {

/// Errors that kafka_corosio detects. Category name: "kafka_corosio".
enum class error : std::uint8_t
{
    /// The bytes do not match the schema of the response.
    malformed_response = 1,
    /// The size prefix of a frame is larger than connection_options::max_frame_size.
    frame_too_large,
    /// The correlation id of the response is not the id of the request.
    correlation_mismatch,
    /// The broker does not support the API version this library sends.
    unsupported_version,
    /// An earlier request failed in the middle of a frame. Open a new connection.
    connection_broken,
};

/// Error codes that a broker sends, with their wire values.
/// Category name: "kafka_corosio.broker". 0 means "no error", so it is not listed.
/// Codes that are not listed here still work: cast the wire value to broker_error.
enum class broker_error : std::int16_t
{
    unknown_server_error         = -1,
    offset_out_of_range          = 1,
    corrupt_message              = 2,
    unknown_topic_or_partition   = 3,
    leader_not_available         = 5,
    not_leader_or_follower       = 6,
    request_timed_out            = 7,
    topic_authorization_failed   = 29,
    cluster_authorization_failed = 31,
    unsupported_version          = 35,
};

[[nodiscard]] inline std::error_code
make_error_code(error e) noexcept;
[[nodiscard]] inline std::error_code
make_error_code(broker_error e) noexcept;

} // namespace kafka_corosio

namespace std {

template<>
struct is_error_code_enum<kafka_corosio::error> : true_type
{};

template<>
struct is_error_code_enum<kafka_corosio::broker_error> : true_type
{};

} // namespace std

#include <kafka_corosio/impl/error.hpp>

#endif // KAFKA_COROSIO_ERROR_HPP
