// Bodies for detail/wire/buffer.hpp. Do not include this file directly:
// it is included at the end of <kafka_corosio/detail/wire/buffer.hpp>.

#ifndef KAFKA_COROSIO_DETAIL_WIRE_IMPL_BUFFER_HPP
#define KAFKA_COROSIO_DETAIL_WIRE_IMPL_BUFFER_HPP

// For clangd, when this file is opened on its own. In a build it is only ever
// reached through <kafka_corosio/detail/wire/buffer.hpp>, which has defined
// KAFKA_COROSIO_DETAIL_WIRE_BUFFER_HPP by then, so the include never runs
// (an unguarded one would trip clang-tidy misc-header-include-cycle).
#ifndef KAFKA_COROSIO_DETAIL_WIRE_BUFFER_HPP
#include <kafka_corosio/detail/wire/buffer.hpp>
#endif

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace kafka_corosio::detail {

// ---- byte_writer ------------------------------------------------------------------

inline void
byte_writer::put_big_endian(std::uint64_t v, std::size_t size)
{
    for (std::size_t i = size; i > 0; --i)
    {
        auto const shift = (i - 1) * 8U;
        buf_.push_back(
            static_cast<std::byte>(
                static_cast<unsigned char>((v >> shift) & 0xFFU)));
    }
}

inline void
byte_writer::i8(std::int8_t v)
{
    put_big_endian(static_cast<std::uint8_t>(v), 1);
}

inline void
byte_writer::i16(std::int16_t v)
{
    put_big_endian(static_cast<std::uint16_t>(v), 2);
}

inline void
byte_writer::i32(std::int32_t v)
{
    put_big_endian(static_cast<std::uint32_t>(v), 4);
}

inline void
byte_writer::i64(std::int64_t v)
{
    put_big_endian(static_cast<std::uint64_t>(v), 8);
}

inline void
byte_writer::boolean(bool v)
{
    i8(v ? std::int8_t{1} : std::int8_t{0});
}

inline void
byte_writer::string(std::string_view s)
{
    if (s.size() >
        static_cast<std::size_t>(std::numeric_limits<std::int16_t>::max()))
    {
        throw std::length_error(
            "kafka_corosio: a Kafka string is at most 32767 bytes");
    }
    i16(static_cast<std::int16_t>(s.size()));
    std::ranges::transform(s, std::back_inserter(buf_), [](char c) {
        return static_cast<std::byte>(static_cast<unsigned char>(c));
    });
}

inline void
byte_writer::nullable_string(std::optional<std::string_view> s)
{
    if (!s)
    {
        i16(-1);
        return;
    }
    string(*s);
}

inline void
byte_writer::array_length(std::size_t n)
{
    if (n > static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()))
    {
        throw std::length_error(
            "kafka_corosio: a Kafka array has at most 2^31 - 1 items");
    }
    i32(static_cast<std::int32_t>(n));
}

inline void
byte_writer::null_array()
{
    i32(-1);
}

inline void
byte_writer::raw(std::span<std::byte const> bytes)
{
    buf_.insert(buf_.end(), bytes.begin(), bytes.end());
}

inline std::size_t
byte_writer::begin_frame()
{
    std::size_t const at = buf_.size();
    i32(0);
    return at;
}

inline void
byte_writer::end_frame(std::size_t at)
{
    if (at > buf_.size() || buf_.size() - at < 4)
    {
        throw std::out_of_range(
            "kafka_corosio: end_frame() without begin_frame()");
    }
    std::size_t const size = buf_.size() - at - 4;
    if (size >
        static_cast<std::size_t>(std::numeric_limits<std::int32_t>::max()))
    {
        throw std::length_error(
            "kafka_corosio: a Kafka frame is at most 2^31 - 1 bytes");
    }
    // Overwrite the 4 bytes that begin_frame() reserved, most significant byte first.
    auto out = buf_.begin() + static_cast<std::ptrdiff_t>(at);
    for (unsigned const shift : {24U, 16U, 8U, 0U})
    {
        *out++ = static_cast<std::byte>(
            static_cast<unsigned char>((size >> shift) & 0xFFU));
    }
}

inline std::span<std::byte const>
byte_writer::bytes() const noexcept
{
    return buf_;
}

inline std::vector<std::byte>
byte_writer::release() noexcept
{
    return std::exchange(buf_, {});
}

// ---- byte_reader ------------------------------------------------------------------

inline byte_reader::byte_reader(std::span<std::byte const> data) noexcept
    : data_(data)
{
}

inline std::span<std::byte const>
byte_reader::take(std::size_t size) noexcept
{
    if (failed_ || size > data_.size() - pos_)
    {
        failed_ = true;
        return {};
    }
    auto const out = data_.subspan(pos_, size);
    pos_ += size;
    return out;
}

inline std::uint64_t
byte_reader::get_big_endian(std::size_t size) noexcept
{
    std::uint64_t v = 0;
    for (std::byte const b : take(size))
    {
        v = (v << 8U) | std::to_integer<std::uint64_t>(b);
    }
    return v;
}

inline std::int8_t
byte_reader::i8() noexcept
{
    return static_cast<std::int8_t>(
        static_cast<std::uint8_t>(get_big_endian(1)));
}

inline std::int16_t
byte_reader::i16() noexcept
{
    return static_cast<std::int16_t>(
        static_cast<std::uint16_t>(get_big_endian(2)));
}

inline std::int32_t
byte_reader::i32() noexcept
{
    return static_cast<std::int32_t>(
        static_cast<std::uint32_t>(get_big_endian(4)));
}

inline std::int64_t
byte_reader::i64() noexcept
{
    return static_cast<std::int64_t>(get_big_endian(8));
}

inline bool
byte_reader::boolean() noexcept
{
    return i8() != 0;
}

inline std::string
byte_reader::string_bytes(std::int16_t length)
{
    // take() checks the length against the bytes left, so a hostile length
    // fails here, before the string allocates.
    auto const bytes = take(static_cast<std::size_t>(length));
    std::string s(bytes.size(), '\0');
    std::ranges::transform(bytes, s.begin(), [](std::byte b) {
        return static_cast<char>(std::to_integer<unsigned char>(b));
    });
    return s;
}

inline std::string
byte_reader::string()
{
    std::int16_t const length = i16();
    if (length < 0)
    {
        fail();
        return {};
    }
    return string_bytes(length);
}

inline std::optional<std::string>
byte_reader::nullable_string()
{
    std::int16_t const length = i16();
    if (!ok() || length == -1)
    {
        return std::nullopt;
    }
    if (length < 0)
    {
        fail();
        return std::nullopt;
    }
    std::string s = string_bytes(length);
    if (!ok())
    {
        return std::nullopt;
    }
    return s;
}

inline std::size_t
byte_reader::array_length(std::size_t min_item_size) noexcept
{
    std::int32_t const count = i32();
    if (count < 0)
    {
        fail();
        return 0;
    }
    // Divide instead of multiply, so the check cannot overflow.
    auto const n = static_cast<std::size_t>(count);
    if (n > remaining() / std::max<std::size_t>(min_item_size, 1))
    {
        fail();
        return 0;
    }
    return n;
}

template<class ReadItem>
std::vector<std::invoke_result_t<ReadItem&, byte_reader&>>
byte_reader::array(std::size_t min_item_size, ReadItem read_item)
{
    std::size_t const n = array_length(min_item_size);
    std::vector<std::invoke_result_t<ReadItem&, byte_reader&>> items;
    items.reserve(n);
    for (std::size_t i = 0; i < n && ok(); ++i)
    {
        items.push_back(read_item(*this));
    }
    return items;
}

inline void
byte_reader::fail() noexcept
{
    failed_ = true;
}

inline bool
byte_reader::ok() const noexcept
{
    return !failed_;
}

inline bool
byte_reader::done() const noexcept
{
    return !failed_ && pos_ == data_.size();
}

inline std::size_t
byte_reader::remaining() const noexcept
{
    return failed_ ? 0 : data_.size() - pos_;
}

} // namespace kafka_corosio::detail

#endif // KAFKA_COROSIO_DETAIL_WIRE_IMPL_BUFFER_HPP
