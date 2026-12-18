// Lists the brokers and the topics of a Kafka cluster.
//
//   kafka_corosio_list_topics <host> <port>
//
// It connects to one broker, asks for the metadata of all topics, and prints it.

#include <kafka_corosio/kafka_corosio.hpp>

#include <boost/capy/ex/run_async.hpp>
#include <boost/capy/task.hpp>
#include <boost/corosio/io_context.hpp>
#include <boost/corosio/timeout.hpp>

#include <algorithm>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <exception>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace {

namespace kc      = kafka_corosio;
namespace capy    = kc::capy;
namespace corosio = kc::corosio;

constexpr auto time_limit = std::chrono::seconds{10};

// A coroutine must not take reference parameters: the referenced objects can
// be gone when it resumes. So `ioc` and `exit_code` are pointers.
capy::task<>
list_topics(
    corosio::io_context* ioc,
    std::string host,
    std::uint16_t port,
    int* exit_code)
{
    auto [ec, conn] = co_await corosio::timeout(
        kc::connect(*ioc, std::move(host), port), time_limit);
    if (ec)
    {
        std::cerr << "connect: " << ec.message() << '\n';
        co_return;
    }

    // An empty request asks for all topics.
    auto [mec, md] = co_await corosio::timeout(conn.metadata(), time_limit);
    if (mec)
    {
        std::cerr << "metadata: " << mec.message() << '\n';
        co_return;
    }

    std::cout << "brokers:\n";
    for (auto const& b : md.brokers)
    {
        std::cout << "  " << b.node_id << "  " << b.host << ':' << b.port
                  << '\n';
    }

    std::ranges::sort(md.topics, {}, &kc::topic_info::name);
    std::cout << "topics:\n";
    for (auto const& t : md.topics)
    {
        std::cout << "  " << t.name << ": ";
        if (t.error)
        {
            std::cout << t.error.message() << '\n';
        }
        else
        {
            std::cout << t.partitions.size() << " partitions\n";
        }
    }
    *exit_code = EXIT_SUCCESS;
}

// Returns the port, or std::nullopt if `text` is not a number from 1 to 65535.
std::optional<std::uint16_t>
parse_port(std::string_view text)
{
    auto const* const first = text.data();
    auto const* const last  = first + text.size();
    std::uint16_t port      = 0;
    auto const [ptr, ec]    = std::from_chars(first, last, port);
    if (ec != std::errc{} || ptr != last || port == 0)
    {
        return std::nullopt;
    }
    return port;
}

} // namespace

int
main(int argc, char** argv)
{
    if (argc != 3)
    {
        std::cerr << "usage: kafka_corosio_list_topics <host> <port>\n";
        return EXIT_FAILURE;
    }
    auto const port = parse_port(argv[2]);
    if (!port)
    {
        std::cerr << "invalid port: " << argv[2] << '\n';
        return EXIT_FAILURE;
    }

    // Kafka and network errors come back as error codes. Exceptions mean that
    // memory ran out or that the io_context could not start.
    try
    {
        int exit_code = EXIT_FAILURE;
        corosio::io_context ioc;
        capy::run_async(ioc.get_executor())(
            list_topics(&ioc, argv[1], *port, &exit_code));
        ioc.run();
        return exit_code;
    }
    catch (std::exception const& e)
    {
        std::cerr << "error: " << e.what() << '\n';
        return EXIT_FAILURE;
    }
}
