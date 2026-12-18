// Bodies for detail/wire/api_versions.hpp. Do not include this file directly:
// it is included at the end of <kafka_corosio/detail/wire/api_versions.hpp>.
//
// Source: the Kafka protocol guide, https://kafka.apache.org/44/design/protocol/
// Header schemas: see detail/wire/header.hpp. Primitive types: see detail/wire/buffer.hpp.

#ifndef KAFKA_COROSIO_DETAIL_WIRE_IMPL_API_VERSIONS_HPP
#define KAFKA_COROSIO_DETAIL_WIRE_IMPL_API_VERSIONS_HPP

// For clangd, when this file is opened on its own. In a build it is only ever
// reached through <kafka_corosio/detail/wire/api_versions.hpp>, which has defined
// KAFKA_COROSIO_DETAIL_WIRE_API_VERSIONS_HPP by then, so the include never runs
// (an unguarded one would trip clang-tidy misc-header-include-cycle).
#ifndef KAFKA_COROSIO_DETAIL_WIRE_API_VERSIONS_HPP
#include <kafka_corosio/detail/wire/api_versions.hpp>
#endif

#include <kafka_corosio/detail/wire/buffer.hpp>
#include <kafka_corosio/detail/wire/header.hpp>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <span>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace kafka_corosio::detail {

/// The wire size of one api_keys item: api_key, min_version, max_version (3 x INT16).
inline constexpr std::size_t api_version_range_wire_size = 6;

// ApiVersions Request (Version: 2) => { }
// Request header version: 1
inline std::vector<std::byte>
encode_api_versions_request(
    std::int32_t correlation_id, std::string_view client_id)
{
    byte_writer w;
    std::size_t const frame = w.begin_frame();
    write_request_header(
        w, api_key::api_versions, api_versions_version, correlation_id,
        client_id);
    // The v2 body has no fields.
    w.end_frame(frame);
    return w.release();
}

// ApiVersions Response (Version: 2) => { error_code [api_keys] throttle_time_ms }
//   error_code => INT16
//   api_keys => { api_key min_version max_version }
//     api_key => INT16
//     min_version => INT16
//     max_version => INT16
//   throttle_time_ms => INT32
// Response header version: 0
//
// The fallback, when the broker does not support v2 (error_code 35, UNSUPPORTED_VERSION):
// ApiVersions Response (Version: 0) => { error_code [api_keys] }
//   error_code => INT16
//   api_keys => { api_key min_version max_version }
//     api_key => INT16
//     min_version => INT16
//     max_version => INT16
// Response header version: 0
inline std::error_code
decode_response(
    std::span<std::byte const> frame,
    std::int32_t correlation_id,
    api_versions_response& out)
{
    byte_reader r(frame);
    if (auto const ec = read_response_header(r, correlation_id))
    {
        return ec;
    }

    std::int16_t const error_code = r.i16();
    api_versions_response resp;
    resp.error = make_broker_error_code(error_code);
    // A braced initializer runs its parts in order, so the fields are read in wire order.
    resp.api_keys = r.array(api_version_range_wire_size, [](byte_reader& in) {
        return api_version_range{
            .api_key     = in.i16(),
            .min_version = in.i16(),
            .max_version = in.i16()};
    });

    // Accept the v0 body only with UNSUPPORTED_VERSION. Every other body
    // must have throttle_time_ms.
    bool const v0_body = error_code ==
            static_cast<std::int16_t>(broker_error::unsupported_version) &&
        r.ok() && r.remaining() == 0;
    if (!v0_body)
    {
        resp.throttle_time_ms = r.i32();
    }

    if (!r.done())
    {
        return make_error_code(error::malformed_response);
    }
    out = std::move(resp);
    return {};
}

inline bool
supports(
    api_versions_response const& versions,
    api_key key,
    std::int16_t version) noexcept
{
    auto const wire_key = static_cast<std::int16_t>(key);
    return std::ranges::any_of(
        versions.api_keys, [&](api_version_range const& range) {
            return range.api_key == wire_key && range.min_version <= version &&
                version <= range.max_version;
        });
}

} // namespace kafka_corosio::detail

#endif // KAFKA_COROSIO_DETAIL_WIRE_IMPL_API_VERSIONS_HPP
