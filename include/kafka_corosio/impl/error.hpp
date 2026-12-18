// Bodies for error.hpp. Do not include this file directly:
// it is included at the end of <kafka_corosio/error.hpp>.

#ifndef KAFKA_COROSIO_IMPL_ERROR_HPP
#define KAFKA_COROSIO_IMPL_ERROR_HPP

// For clangd, when this file is opened on its own. In a build it is only ever
// reached through <kafka_corosio/error.hpp>, which has defined
// KAFKA_COROSIO_ERROR_HPP by then, so the include never runs
// (an unguarded one would trip clang-tidy misc-header-include-cycle).
#ifndef KAFKA_COROSIO_ERROR_HPP
#include <kafka_corosio/error.hpp>
#endif

#include <string>

namespace kafka_corosio {
namespace detail {

class error_category final : public std::error_category
{
public:
    [[nodiscard]] char const* name() const noexcept override
    {
        return "kafka_corosio";
    }

    [[nodiscard]] std::string message(int ev) const override
    {
        switch (static_cast<error>(ev))
        {
        case error::malformed_response:
            return "malformed response";
        case error::frame_too_large:
            return "frame too large";
        case error::correlation_mismatch:
            return "correlation id mismatch";
        case error::unsupported_version:
            return "unsupported API version";
        case error::connection_broken:
            return "connection broken";
        }
        return "unknown kafka_corosio error";
    }
};

class broker_error_category final : public std::error_category
{
public:
    [[nodiscard]] char const* name() const noexcept override
    {
        return "kafka_corosio.broker";
    }

    [[nodiscard]] std::string message(int ev) const override
    {
        switch (static_cast<broker_error>(ev))
        {
        case broker_error::unknown_server_error:
            return "unknown server error";
        case broker_error::offset_out_of_range:
            return "offset out of range";
        case broker_error::corrupt_message:
            return "corrupt message";
        case broker_error::unknown_topic_or_partition:
            return "unknown topic or partition";
        case broker_error::leader_not_available:
            return "leader not available";
        case broker_error::not_leader_or_follower:
            return "not leader or follower";
        case broker_error::request_timed_out:
            return "request timed out";
        case broker_error::topic_authorization_failed:
            return "topic authorization failed";
        case broker_error::cluster_authorization_failed:
            return "cluster authorization failed";
        case broker_error::unsupported_version:
            return "unsupported version";
        }
        return "broker error " + std::to_string(ev);
    }
};

// An inline function has one definition in the whole program, so each
// category has one address, and error codes compare equal across files.
[[nodiscard]] inline std::error_category const&
error_cat() noexcept
{
    static error_category const cat;
    return cat;
}

[[nodiscard]] inline std::error_category const&
broker_error_cat() noexcept
{
    static broker_error_category const cat;
    return cat;
}

} // namespace detail

inline std::error_code
make_error_code(error e) noexcept
{
    return {static_cast<int>(e), detail::error_cat()};
}

inline std::error_code
make_error_code(broker_error e) noexcept
{
    return {static_cast<int>(e), detail::broker_error_cat()};
}

} // namespace kafka_corosio

#endif // KAFKA_COROSIO_IMPL_ERROR_HPP
