// Big-endian Kafka primitives: byte_writer appends them, byte_reader reads them.
//
// Standard library only: never include capy or corosio from detail/wire/.
// This file holds declarations. The bodies are in impl/buffer.hpp.
//
// Source: the Kafka protocol guide, https://kafka.apache.org/44/design/protocol/
// The primitive types that this codec uses ("network byte order" is big-endian):
//
//   BOOLEAN          One byte. 0 is false, 1 is true. A reader takes any
//                    non-zero value as true.
//   INT8             One byte.
//   INT16            Two bytes, big-endian.
//   INT32            Four bytes, big-endian.
//   INT64            Eight bytes, big-endian.
//   STRING           Length N as an INT16, then N bytes of UTF-8.
//                    The length must not be negative.
//   NULLABLE_STRING  Length N as an INT16, then N bytes of UTF-8.
//                    Null is the length -1 with no bytes after it.
//   ARRAY            Count N as an INT32, then N items. In the BNF: [T].
//   NULLABLE_ARRAY   Count N as an INT32, then N items. Null is the count -1.
//                    In the BNF: ?[T].

#ifndef KAFKA_COROSIO_DETAIL_WIRE_BUFFER_HPP
#define KAFKA_COROSIO_DETAIL_WIRE_BUFFER_HPP

#include <kafka_corosio/detail/config.hpp>

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <type_traits>
#include <vector>

namespace kafka_corosio::detail {

/** Appends big-endian Kafka primitives to a byte vector.

    Precondition: every value fits its wire type. These cases throw
    std::length_error:
    - a string longer than 32767 bytes (INT16 length),
    - an array with more than 2^31 - 1 items (INT32 count),
    - a frame larger than 2^31 - 1 bytes (INT32 size prefix).
    Nothing is truncated, and a throw writes no byte of the bad value.

    The throw is an internal safety net, not an error path. The encoders
    (encode_api_versions_request, encode_metadata_request) let it pass through.
    The connection checks the lengths of client_id and the topic names before it
    encodes, and returns std::errc::invalid_argument instead.
*/
class byte_writer
{
public:
    inline void i8(std::int8_t v);
    inline void i16(std::int16_t v);
    inline void i32(std::int32_t v);
    inline void i64(std::int64_t v);

    /// Writes 1 for true, 0 for false.
    inline void boolean(bool v);

    /// Writes a STRING: the INT16 length, then the bytes.
    inline void string(std::string_view s);

    /// Writes a NULLABLE_STRING. std::nullopt is written as the length -1.
    inline void nullable_string(std::optional<std::string_view> s);

    /// Writes the INT32 count of an ARRAY. The caller then writes the items.
    inline void array_length(std::size_t n);

    /// Writes the count -1 of a null NULLABLE_ARRAY.
    inline void null_array();

    /// Appends bytes as they are.
    inline void raw(std::span<std::byte const> bytes);

    /** Reserves the INT32 size prefix of a frame.

        @return The offset of the prefix. Pass it to end_frame().
    */
    [[nodiscard]] inline std::size_t begin_frame();

    /// Writes the size prefix at `at`: the number of bytes after the prefix.
    inline void end_frame(std::size_t at);

    /// The bytes written so far.
    [[nodiscard]] inline std::span<std::byte const> bytes() const noexcept;

    /// Moves the bytes out. The writer is empty after this call.
    [[nodiscard]] inline std::vector<std::byte> release() noexcept;

private:
    /// Appends the low `size` bytes of `v`, most significant byte first.
    inline void put_big_endian(std::uint64_t v, std::size_t size);

    std::vector<std::byte> buf_;
};

/** Reads big-endian Kafka primitives from one frame.

    Every read checks the bounds. The first failure sticks: from then on, every
    read returns a zero value (0, false, an empty string, std::nullopt, an empty
    array) and ok() is false. So a decoder can read a whole schema and check
    ok() or done() once at the end.

    Lengths and counts come from the wire, so they are not trusted. Each one is
    checked against the bytes left before any memory is allocated for it.
*/
class byte_reader
{
public:
    inline explicit byte_reader(std::span<std::byte const> data) noexcept;

    [[nodiscard]] inline std::int8_t i8() noexcept;
    [[nodiscard]] inline std::int16_t i16() noexcept;
    [[nodiscard]] inline std::int32_t i32() noexcept;
    [[nodiscard]] inline std::int64_t i64() noexcept;

    /// Reads a BOOLEAN. Any non-zero byte is true.
    [[nodiscard]] inline bool boolean() noexcept;

    /// Reads a STRING. A negative length fails.
    [[nodiscard]] inline std::string string();

    /// Reads a NULLABLE_STRING. The length -1 gives std::nullopt. A length below -1 fails.
    [[nodiscard]] inline std::optional<std::string> nullable_string();

    /** Reads the INT32 count of an ARRAY (not nullable).

        @param min_item_size The smallest wire size of one item. A value of 0 is
            taken as 1.
        @return The count. It fails, and returns 0, if the count is negative or if
            `count * min_item_size` is larger than the bytes left.
    */
    [[nodiscard]] inline std::size_t
    array_length(std::size_t min_item_size) noexcept;

    /** Reads an ARRAY (not nullable). `read_item(*this)` reads one item.

        The count is checked as in array_length() before the vector is allocated.
        The loop stops at the first failure.
    */
    template<class ReadItem>
    [[nodiscard]] std::vector<std::invoke_result_t<ReadItem&, byte_reader&>>
    array(std::size_t min_item_size, ReadItem read_item);

    /// Marks the reader as failed.
    inline void fail() noexcept;

    /// True if no read has failed.
    [[nodiscard]] inline bool ok() const noexcept;

    /// True if no read has failed and every byte was read.
    [[nodiscard]] inline bool done() const noexcept;

    /// The number of bytes not read yet. 0 after a failure.
    [[nodiscard]] inline std::size_t remaining() const noexcept;

private:
    /// Takes the next `size` bytes, or fails and returns an empty span.
    [[nodiscard]] inline std::span<std::byte const>
    take(std::size_t size) noexcept;

    /// Reads `size` bytes as a big-endian unsigned value.
    [[nodiscard]] inline std::uint64_t
    get_big_endian(std::size_t size) noexcept;

    /// Reads `length` bytes into a string. `length` must not be negative.
    [[nodiscard]] inline std::string string_bytes(std::int16_t length);

    std::span<std::byte const> data_;
    std::size_t pos_ = 0;
    bool failed_     = false;
};

} // namespace kafka_corosio::detail

#include <kafka_corosio/detail/wire/impl/buffer.hpp>

#endif // KAFKA_COROSIO_DETAIL_WIRE_BUFFER_HPP
