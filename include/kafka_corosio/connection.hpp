// One connection to one Kafka broker.
//
// This file holds declarations. The bodies are in impl/connection.hpp.

#ifndef KAFKA_COROSIO_CONNECTION_HPP
#define KAFKA_COROSIO_CONNECTION_HPP

#include <kafka_corosio/detail/config.hpp>
#include <kafka_corosio/error.hpp>
#include <kafka_corosio/messages.hpp>
#include <kafka_corosio/options.hpp>

#include <boost/capy/ex/execution_context.hpp>
#include <boost/capy/io/any_stream.hpp>
#include <boost/capy/results.hpp>
#include <boost/capy/task.hpp>

#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

namespace kafka_corosio {

/** One connection to one Kafka broker.

    Rules:
    - Run one request at a time. Do not start a request before the
      previous one has finished.
    - The connection must outlive every task it returns.
    - Do not move the connection while a request is pending.
    - Destroy the connection before its io_context.
    - A request can fail in the middle of a frame: an I/O error, a cancel,
      a timeout, or bytes that do not decode. Then the connection is
      broken: is_open() returns false, and every later request fails with
      error::connection_broken. (An argument error is checked first: a
      too-long string still fails with std::errc::invalid_argument.)
      A broker error code does not break the connection, because the
      broker sent a complete frame.

    Errors are returned, not thrown. The exceptions are std::bad_alloc, and
    std::length_error for a request larger than 2 GiB (more than 2^31 - 1
    topics, or a frame larger than 2^31 - 1 bytes).
*/
class connection
{
public:
    /// A closed connection: is_open() returns false.
    connection() = default;

    /// Takes ownership of a connected stream: a corosio::tcp_socket, a TLS
    /// stream, or a capy test stream.
    inline explicit connection(
        capy::any_stream stream, connection_options opts = {});

    connection(connection const&)            = delete;
    connection& operator=(connection const&) = delete;

    /// After the move, `other` is closed: other.is_open() returns false.
    inline connection(connection&& other) noexcept;

    /// After the move, `other` is closed: other.is_open() returns false.
    inline connection& operator=(connection&& other) noexcept;

    ~connection() = default;

    /// False for a default-constructed or moved-from connection, and after a
    /// request failed in the middle of a frame.
    [[nodiscard]] inline bool is_open() const noexcept;

    /// Sends ApiVersions v2 and returns the version ranges of the broker.
    /// A top-level broker error code becomes the returned error code.
    /// Fails with std::errc::invalid_argument, before any I/O and without
    /// breaking the connection, if connection_options::client_id is longer
    /// than 32767 bytes (the limit of a Kafka string).
    inline capy::task<capy::results<api_versions_response>> api_versions();

    /// Sends Metadata v8. Per-topic and per-partition broker error codes stay
    /// in the response; they do not become the returned error code.
    /// Fails with std::errc::invalid_argument, before any I/O and without
    /// breaking the connection, if client_id or a topic name is longer than
    /// 32767 bytes (the limit of a Kafka string).
    inline capy::task<capy::results<metadata_response>>
    metadata(metadata_request req = {});

private:
    // The private part may change. The public part above is the contract.

    // Returns the next correlation id. Wraps to 0 after the int32 maximum.
    inline std::int32_t take_correlation_id() noexcept;

    // Writes one request frame and reads one response frame. The connection
    // is broken from the first byte written until the response is decoded.
    template<class Response>
    capy::task<capy::results<Response>>
    roundtrip(std::int32_t correlation_id, std::vector<std::byte> request);

    // Reads one frame and returns the bytes after the size prefix. Checks the
    // size against opts_.max_frame_size before it allocates.
    inline capy::task<capy::results<std::vector<std::byte>>> read_frame();

    capy::any_stream stream_;
    connection_options opts_;
    std::int32_t next_correlation_id_ = 0;
    // True for a default-constructed or moved-from connection, and after a
    // request failed in the middle of a frame.
    bool broken_ = true;
};

/** Opens a connection to one broker.

    The returned task:
    1. resolves `host`,
    2. opens a TCP connection to `port`,
    3. sends ApiVersions v2,
    4. checks that the broker supports Metadata v8.

    It fails with error::unsupported_version if the broker does not support
    Metadata v8.

    This function is not a coroutine. It takes `ctx` by reference, builds
    the resolver and the socket, and moves them into the coroutine that it
    returns. `ctx` must outlive that task.
*/
[[nodiscard]] inline capy::task<capy::results<connection>>
connect(
    capy::execution_context& ctx,
    std::string host,
    std::uint16_t port,
    connection_options opts = {});

} // namespace kafka_corosio

#include <kafka_corosio/impl/connection.hpp>

#endif // KAFKA_COROSIO_CONNECTION_HPP
