// Kafka protocol constants shared by the codec and the connection.
//
// Standard library only: never include capy or corosio from detail/wire/.
// Source: the Kafka protocol guide, https://kafka.apache.org/44/design/protocol/

#ifndef KAFKA_COROSIO_DETAIL_WIRE_PROTOCOL_HPP
#define KAFKA_COROSIO_DETAIL_WIRE_PROTOCOL_HPP

#include <kafka_corosio/detail/config.hpp>

#include <cstddef>
#include <cstdint>
#include <span>

namespace kafka_corosio::detail {

/// The api_key field of a request header.
enum class api_key : std::int16_t
{
    produce      = 0,
    fetch        = 1,
    metadata     = 3,
    api_versions = 18,
};

/// The versions this library sends: the highest version of each API that is
/// not "flexible" (no compact encodings, no tagged fields).
/// Both use request header v1 and response header v0.
inline constexpr std::int16_t api_versions_version = 2;
inline constexpr std::int16_t metadata_version     = 8;

/// Every frame starts with an int32 big-endian size. The size does not count itself.
inline constexpr std::size_t frame_prefix_size = 4;

/// Reads a big-endian int32, such as the size prefix of a frame.
[[nodiscard]] constexpr std::int32_t
load_i32(std::span<std::byte const, 4> p) noexcept
{
    std::uint32_t v = 0;
    for (std::byte const b : p)
    {
        v = (v << 8U) | std::to_integer<std::uint32_t>(b);
    }
    return static_cast<std::int32_t>(v);
}

} // namespace kafka_corosio::detail

#endif // KAFKA_COROSIO_DETAIL_WIRE_PROTOCOL_HPP
