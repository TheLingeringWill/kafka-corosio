// Bodies for connection.hpp. Do not include this file directly:
// it is included at the end of <kafka_corosio/connection.hpp>.

#ifndef KAFKA_COROSIO_IMPL_CONNECTION_HPP
#define KAFKA_COROSIO_IMPL_CONNECTION_HPP

// For clangd, when this file is opened on its own. In a build it is only ever
// reached through <kafka_corosio/connection.hpp>, which has defined
// KAFKA_COROSIO_CONNECTION_HPP by then, so the include never runs
// (an unguarded one would trip clang-tidy misc-header-include-cycle).
#ifndef KAFKA_COROSIO_CONNECTION_HPP
#include <kafka_corosio/connection.hpp>
#endif

#include <kafka_corosio/detail/wire/api_versions.hpp>
#include <kafka_corosio/detail/wire/metadata.hpp>
#include <kafka_corosio/detail/wire/protocol.hpp>

#include <boost/capy/buffers.hpp>
#include <boost/capy/io/read.hpp>
#include <boost/capy/io/write.hpp>
#include <boost/corosio/connect.hpp>
#include <boost/corosio/resolver.hpp>
#include <boost/corosio/tcp_socket.hpp>

#include <array>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

namespace kafka_corosio {

inline connection::connection(capy::any_stream stream, connection_options opts)
    : stream_(std::move(stream))
    , opts_(std::move(opts))
    , broken_(false)
{
}

inline connection::connection(connection&& other) noexcept
    : stream_(std::move(other.stream_))
    , opts_(std::move(other.opts_))
    , next_correlation_id_(other.next_correlation_id_)
    , broken_(std::exchange(other.broken_, true))
{
}

inline connection&
connection::operator=(connection&& other) noexcept
{
    stream_              = std::move(other.stream_);
    opts_                = std::move(other.opts_);
    next_correlation_id_ = other.next_correlation_id_;
    broken_              = std::exchange(other.broken_, true);
    return *this;
}

inline bool
connection::is_open() const noexcept
{
    return !broken_;
}

inline std::int32_t
connection::take_correlation_id() noexcept
{
    // Kafka correlation ids are int32. Wrap to 0 instead of overflowing.
    std::int32_t const id = next_correlation_id_;
    next_correlation_id_ =
        id == std::numeric_limits<std::int32_t>::max() ? 0 : id + 1;
    return id;
}

namespace detail {

// True if `s` fits in a Kafka STRING, whose length is an INT16. The encoders
// throw std::length_error for a longer string, so the connection checks first.
[[nodiscard]] inline bool
fits_kafka_string(std::string_view s) noexcept
{
    return s.size() <=
        static_cast<std::size_t>(std::numeric_limits<std::int16_t>::max());
}

// True if every string of a Metadata request fits in a Kafka STRING.
[[nodiscard]] inline bool
fits_kafka_strings(
    std::string_view client_id, metadata_request const& req) noexcept
{
    if (!fits_kafka_string(client_id))
    {
        return false;
    }
    if (req.topics)
    {
        for (auto const& name : *req.topics)
        {
            if (!fits_kafka_string(name))
            {
                return false;
            }
        }
    }
    return true;
}

} // namespace detail

// Each request checks its strings before it takes a correlation id: an
// invalid argument changes nothing, and the connection stays open.

inline capy::task<capy::results<api_versions_response>>
connection::api_versions()
{
    if (!detail::fits_kafka_string(opts_.client_id))
    {
        co_return {
            std::make_error_code(std::errc::invalid_argument),
            api_versions_response{}};
    }
    std::int32_t const id = take_correlation_id();
    auto request = detail::encode_api_versions_request(id, opts_.client_id);
    auto [ec, resp] =
        co_await roundtrip<api_versions_response>(id, std::move(request));
    // The frame was complete, so a broker error does not break the connection.
    if (!ec && resp.error)
    {
        ec = resp.error;
    }
    co_return {ec, std::move(resp)};
}

inline capy::task<capy::results<metadata_response>>
connection::metadata(metadata_request req)
{
    if (!detail::fits_kafka_strings(opts_.client_id, req))
    {
        co_return {
            std::make_error_code(std::errc::invalid_argument),
            metadata_response{}};
    }
    std::int32_t const id = take_correlation_id();
    auto request = detail::encode_metadata_request(id, opts_.client_id, req);
    co_return co_await roundtrip<metadata_response>(id, std::move(request));
}

template<class Response>
capy::task<capy::results<Response>>
connection::roundtrip(
    std::int32_t correlation_id, std::vector<std::byte> request)
{
    // Checked first: a default-constructed connection has no stream.
    if (broken_)
    {
        co_return {make_error_code(error::connection_broken), Response{}};
    }

    // Broken until a complete frame is read and decoded. If this coroutine
    // fails, is canceled, or is destroyed before that, the connection stays
    // broken, because the stream may hold part of a frame.
    broken_ = true;

    auto [write_ec, written] = co_await capy::write(
        stream_, capy::const_buffer(request.data(), request.size()));
    if (write_ec)
    {
        co_return {write_ec, Response{}};
    }

    auto [read_ec, frame] = co_await read_frame();
    if (read_ec)
    {
        co_return {read_ec, Response{}};
    }

    Response resp;
    if (std::error_code const ec =
            detail::decode_response(frame, correlation_id, resp))
    {
        co_return {ec, Response{}};
    }

    broken_ = false;
    co_return {std::error_code{}, std::move(resp)};
}

inline capy::task<capy::results<std::vector<std::byte>>>
connection::read_frame()
{
    std::array<std::byte, detail::frame_prefix_size> prefix{};
    auto [prefix_ec, prefix_read] = co_await capy::read(
        stream_, capy::mutable_buffer(prefix.data(), prefix.size()));
    if (prefix_ec)
    {
        co_return {prefix_ec, std::vector<std::byte>{}};
    }

    // Check the size before any allocation. The signed check comes first,
    // so a negative size is malformed, not too large.
    std::int32_t const size = detail::load_i32(prefix);
    if (size < 4)
    {
        co_return {
            make_error_code(error::malformed_response),
            std::vector<std::byte>{}};
    }
    auto const body_size = static_cast<std::size_t>(size);
    if (body_size > opts_.max_frame_size)
    {
        co_return {
            make_error_code(error::frame_too_large), std::vector<std::byte>{}};
    }

    std::vector<std::byte> body(body_size);
    auto [body_ec, body_read] = co_await capy::read(
        stream_, capy::mutable_buffer(body.data(), body.size()));
    if (body_ec)
    {
        co_return {body_ec, std::vector<std::byte>{}};
    }

    co_return {std::error_code{}, std::move(body)};
}

namespace detail {

// The coroutine behind connect(). It owns the resolver and the socket, so it
// takes no reference to the execution context.
inline capy::task<capy::results<connection>>
connect_with(
    corosio::resolver resolver,
    corosio::tcp_socket socket,
    std::string host,
    std::uint16_t port,
    connection_options opts)
{
    // resolve() keeps string_views: the service string must outlive the await.
    std::string const service    = std::to_string(port);
    auto [resolve_ec, endpoints] = co_await resolver.resolve(host, service);
    if (resolve_ec)
    {
        co_return {resolve_ec, connection{}};
    }

    auto [connect_ec, endpoint] =
        co_await corosio::connect(socket, std::move(endpoints));
    if (connect_ec)
    {
        co_return {connect_ec, connection{}};
    }

    connection conn(capy::any_stream(std::move(socket)), std::move(opts));
    auto [versions_ec, versions] = co_await conn.api_versions();
    if (versions_ec)
    {
        co_return {versions_ec, connection{}};
    }
    if (!supports(versions, api_key::metadata, metadata_version))
    {
        co_return {make_error_code(error::unsupported_version), connection{}};
    }

    co_return {std::error_code{}, std::move(conn)};
}

} // namespace detail

inline capy::task<capy::results<connection>>
connect(
    capy::execution_context& ctx,
    std::string host,
    std::uint16_t port,
    connection_options opts)
{
    return detail::connect_with(
        corosio::resolver(ctx), corosio::tcp_socket(ctx), std::move(host), port,
        std::move(opts));
}

} // namespace kafka_corosio

#endif // KAFKA_COROSIO_IMPL_CONNECTION_HPP
