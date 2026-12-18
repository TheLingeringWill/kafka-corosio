// Settings for one connection. Standard library only.

#ifndef KAFKA_COROSIO_OPTIONS_HPP
#define KAFKA_COROSIO_OPTIONS_HPP

#include <kafka_corosio/detail/config.hpp>

#include <cstddef>
#include <string>

namespace kafka_corosio {

struct connection_options
{
    /// Sent in every request header. The broker uses it in logs and quotas.
    std::string client_id = "kafka-corosio";

    /// A response frame larger than this fails with error::frame_too_large.
    /// The check runs before any memory is allocated for the frame.
    std::size_t max_frame_size = std::size_t{64} * 1024 * 1024;
};

} // namespace kafka_corosio

#endif // KAFKA_COROSIO_OPTIONS_HPP
