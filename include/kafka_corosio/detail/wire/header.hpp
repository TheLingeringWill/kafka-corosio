// Request header v1 and response header v0, shared by the ApiVersions and Metadata codecs.
//
// Standard library only: never include capy or corosio from detail/wire/.
// This file holds declarations. The bodies are in impl/header.hpp.
//
// Source: the Kafka protocol guide, https://kafka.apache.org/44/design/protocol/
//
//   RequestOrResponse => Size (RequestMessage | ResponseMessage)
//     Size => int32
//
//   Request Header v1 => request_api_key request_api_version correlation_id client_id
//     request_api_key => INT16
//     request_api_version => INT16
//     correlation_id => INT32
//     client_id => NULLABLE_STRING
//
//   Response Header v0 => correlation_id
//     correlation_id => INT32

#ifndef KAFKA_COROSIO_DETAIL_WIRE_HEADER_HPP
#define KAFKA_COROSIO_DETAIL_WIRE_HEADER_HPP

#include <kafka_corosio/detail/config.hpp>
#include <kafka_corosio/detail/wire/buffer.hpp>
#include <kafka_corosio/detail/wire/protocol.hpp>
#include <kafka_corosio/error.hpp>

#include <cstdint>
#include <string_view>
#include <system_error>

namespace kafka_corosio::detail {

/** Writes request header v1.

    `client_id` is always sent as a non-null string. An empty `client_id` is
    sent as a string of length 0, not as null.
*/
inline void
write_request_header(
    byte_writer& w,
    api_key key,
    std::int16_t api_version,
    std::int32_t correlation_id,
    std::string_view client_id);

/** Reads response header v0 and checks its correlation id.

    @return
    - error::malformed_response if fewer than 4 bytes are left.
    - error::correlation_mismatch if the id is not `correlation_id`.
    - Success otherwise.
*/
[[nodiscard]] inline std::error_code
read_response_header(byte_reader& r, std::int32_t correlation_id);

/** Converts a broker error code from the wire.

    The code 0 (no error) gives std::error_code{}, so it compares equal to a
    default error_code. Any other code gives make_error_code(broker_error(code)),
    also for codes that broker_error does not list.
*/
[[nodiscard]] inline std::error_code
make_broker_error_code(std::int16_t code) noexcept;

} // namespace kafka_corosio::detail

#include <kafka_corosio/detail/wire/impl/header.hpp>

#endif // KAFKA_COROSIO_DETAIL_WIRE_HEADER_HPP
