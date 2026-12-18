// Metadata (api key 3), version 8: encode the request, decode the response.
//
// Standard library only: never include capy or corosio from detail/wire/.
// This file holds declarations. The bodies are in impl/metadata.hpp.

#ifndef KAFKA_COROSIO_DETAIL_WIRE_METADATA_HPP
#define KAFKA_COROSIO_DETAIL_WIRE_METADATA_HPP

#include <kafka_corosio/detail/config.hpp>
#include <kafka_corosio/detail/wire/protocol.hpp>
#include <kafka_corosio/error.hpp>
#include <kafka_corosio/messages.hpp>

#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <system_error>
#include <vector>

namespace kafka_corosio::detail {

/** Encodes one Metadata v8 request as a complete frame.

    The result is: the int32 size prefix, then request header v1
    (api_key = 3, api_version = 8, correlation_id, client_id as a nullable
    string), then the v8 request body, as the Kafka protocol guide defines it.
    `req.topics == std::nullopt` is encoded as a null array, which means
    "all topics". The authorized-operations flags are sent as false.
*/
[[nodiscard]] inline std::vector<std::byte>
encode_metadata_request(
    std::int32_t correlation_id,
    std::string_view client_id,
    metadata_request const& req);

/** Decodes one Metadata v8 response.

    @param frame The bytes after the int32 size prefix: response header v0
        (correlation_id), then the body.
    @param correlation_id The id of the request.
    @param out Receives the response. Every field of the v8 schema is read.
        Fields that metadata_response does not keep are skipped. Per-topic
        and per-partition broker error codes go into the `error` members.

    @return
    - error::correlation_mismatch if the id in the frame is not `correlation_id`.
    - error::malformed_response if the bytes do not match the schema, or if
      bytes are left over.
    - Success otherwise.
*/
[[nodiscard]] inline std::error_code
decode_response(
    std::span<std::byte const> frame,
    std::int32_t correlation_id,
    metadata_response& out);

} // namespace kafka_corosio::detail

#include <kafka_corosio/detail/wire/impl/metadata.hpp>

#endif // KAFKA_COROSIO_DETAIL_WIRE_METADATA_HPP
