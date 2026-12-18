// Bodies for detail/wire/header.hpp. Do not include this file directly:
// it is included at the end of <kafka_corosio/detail/wire/header.hpp>.

#ifndef KAFKA_COROSIO_DETAIL_WIRE_IMPL_HEADER_HPP
#define KAFKA_COROSIO_DETAIL_WIRE_IMPL_HEADER_HPP

// For clangd, when this file is opened on its own. In a build it is only ever
// reached through <kafka_corosio/detail/wire/header.hpp>, which has defined
// KAFKA_COROSIO_DETAIL_WIRE_HEADER_HPP by then, so the include never runs
// (an unguarded one would trip clang-tidy misc-header-include-cycle).
#ifndef KAFKA_COROSIO_DETAIL_WIRE_HEADER_HPP
#include <kafka_corosio/detail/wire/header.hpp>
#endif

#include <cstdint>
#include <string_view>
#include <system_error>

namespace kafka_corosio::detail {

inline void
write_request_header(
    byte_writer& w,
    api_key key,
    std::int16_t api_version,
    std::int32_t correlation_id,
    std::string_view client_id)
{
    w.i16(static_cast<std::int16_t>(key)); // request_api_key
    w.i16(api_version);                    // request_api_version
    w.i32(correlation_id);                 // correlation_id
    w.nullable_string(client_id);          // client_id
}

inline std::error_code
read_response_header(byte_reader& r, std::int32_t correlation_id)
{
    std::int32_t const id = r.i32();
    if (!r.ok())
    {
        return make_error_code(error::malformed_response);
    }
    if (id != correlation_id)
    {
        return make_error_code(error::correlation_mismatch);
    }
    return {};
}

inline std::error_code
make_broker_error_code(std::int16_t code) noexcept
{
    if (code == 0)
    {
        return {};
    }
    return make_error_code(static_cast<broker_error>(code));
}

} // namespace kafka_corosio::detail

#endif // KAFKA_COROSIO_DETAIL_WIRE_IMPL_HEADER_HPP
