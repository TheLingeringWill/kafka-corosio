// Every kafka_corosio header includes this file first.
//
// It must not include any capy or corosio header, because the Kafka codec in
// detail/wire/ includes it, and the codec builds without capy and corosio.

#ifndef KAFKA_COROSIO_DETAIL_CONFIG_HPP
#define KAFKA_COROSIO_DETAIL_CONFIG_HPP

// Declare the namespaces so that the aliases below compile without the
// capy and corosio headers.
namespace boost::capy {
}
namespace boost::corosio {
}

namespace kafka_corosio {

namespace capy    = boost::capy;
namespace corosio = boost::corosio;

} // namespace kafka_corosio

#endif // KAFKA_COROSIO_DETAIL_CONFIG_HPP
