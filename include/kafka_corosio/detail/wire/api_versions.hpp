// ApiVersions (api key 18), version 2: encode the request, decode the response.
//
// Standard library only: never include capy or corosio from detail/wire/.
// This file holds declarations. The bodies are in impl/api_versions.hpp.

#ifndef KAFKA_COROSIO_DETAIL_WIRE_API_VERSIONS_HPP
#define KAFKA_COROSIO_DETAIL_WIRE_API_VERSIONS_HPP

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

/** Encodes one ApiVersions v2 request as a complete frame.

    The result is: the int32 size prefix, then request header v1
    (api_key = 18, api_version = 2, correlation_id, client_id as a
    nullable string), then the request body. The v2 body has no fields.
*/
[[nodiscard]] inline std::vector<std::byte>
encode_api_versions_request(
    std::int32_t correlation_id, std::string_view client_id);

/** Decodes one ApiVersions v2 response.

    @param frame The bytes after the int32 size prefix: response header v0
        (correlation_id), then the body.
    @param correlation_id The id of the request.
    @param out Receives the response. The broker error code goes into
        `out.error`. A broker error does not make this function fail.

    @return
    - error::correlation_mismatch if the id in the frame is not `correlation_id`.
    - error::malformed_response if the bytes do not match the schema, or if
      bytes are left over.
    - Success otherwise.

    If the broker does not support v2, it answers with error code 35
    (UNSUPPORTED_VERSION) and may use the v0 body, which has no
    throttle_time_ms. The decoder accepts that body.
*/
[[nodiscard]] inline std::error_code
decode_response(
    std::span<std::byte const> frame,
    std::int32_t correlation_id,
    api_versions_response& out);

/// True if `versions` lists `key`, and the range of `key` contains `version`.
[[nodiscard]] inline bool
supports(
    api_versions_response const& versions,
    api_key key,
    std::int16_t version) noexcept;

} // namespace kafka_corosio::detail

#include <kafka_corosio/detail/wire/impl/api_versions.hpp>

#endif // KAFKA_COROSIO_DETAIL_WIRE_API_VERSIONS_HPP
