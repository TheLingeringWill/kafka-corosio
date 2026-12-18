// Proves the stack links and runs: our header, capy, corosio and Boost.Test.
// Not a Kafka test; replace it once real code lands.
#include <kafka_corosio/kafka_corosio.hpp>

#include <boost/capy/ex/run_async.hpp>
#include <boost/capy/task.hpp>
#include <boost/corosio/io_context.hpp>
#include <boost/test/unit_test.hpp>

namespace {

namespace capy    = kafka_corosio::capy;
namespace corosio = kafka_corosio::corosio;

capy::task<>
set_flag(bool* flag)
{
    *flag = true;
    co_return;
}

} // namespace

BOOST_AUTO_TEST_SUITE(smoke)

BOOST_AUTO_TEST_CASE(task_runs_on_io_context)
{
    corosio::io_context ioc;
    bool ran = false;
    capy::run_async(ioc.get_executor())(set_flag(&ran));
    ioc.run();
    BOOST_TEST(ran);
}

BOOST_AUTO_TEST_SUITE_END()
