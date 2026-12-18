# capy and corosio, fetched from source.
#
# Both are compiled libraries, not header-only. They have no release tags yet,
# so both are pinned to a develop commit: bump the two together.
# To build against a local checkout instead, configure with
#   -DFETCHCONTENT_SOURCE_DIR_CAPY=/path/to/capy
#   -DFETCHCONTENT_SOURCE_DIR_COROSIO=/path/to/corosio

include(FetchContent)

set(KAFKA_COROSIO_CAPY_COMMIT 093f058f61087e3814f3d408adb3e95565a7d258)
set(KAFKA_COROSIO_COROSIO_COMMIT 835606d8e41809b3f5797d41b92eb5beb9e6ea3c)

# Their tests, examples and benchmarks are not ours to build.
set(BOOST_CAPY_BUILD_TESTS OFF)
set(BOOST_CAPY_BUILD_EXAMPLES OFF)
set(BOOST_CAPY_BUILD_BENCH OFF)
set(BOOST_COROSIO_BUILD_TESTS OFF)
set(BOOST_COROSIO_BUILD_EXAMPLES OFF)
set(BOOST_COROSIO_BUILD_BENCH OFF)

# SYSTEM: their headers don't trip our warnings or clang-tidy.
# EXCLUDE_FROM_ALL: only what our targets link gets built, and their install
# rules stay out of ours.
FetchContent_Declare(
    capy
    GIT_REPOSITORY https://github.com/cppalliance/capy.git
    GIT_TAG ${KAFKA_COROSIO_CAPY_COMMIT}
    SYSTEM EXCLUDE_FROM_ALL)

FetchContent_Declare(
    corosio
    GIT_REPOSITORY https://github.com/cppalliance/corosio.git
    GIT_TAG ${KAFKA_COROSIO_COROSIO_COMMIT}
    SYSTEM EXCLUDE_FROM_ALL)

# Keep their sources out of our compile_commands.json. clangd gives a header the
# command of the source whose path looks most like it, and capy's src/buffers.cpp
# looks more like detail/wire/buffer.hpp than any of our tests do, but has none
# of our include paths. A project that uses ours keeps its own setting.
if(PROJECT_IS_TOP_LEVEL)
    set(CMAKE_EXPORT_COMPILE_COMMANDS OFF)
endif()

# corosio does not fetch capy itself: it expects Boost::capy to exist.
FetchContent_MakeAvailable(capy corosio)

if(PROJECT_IS_TOP_LEVEL)
    set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
endif()
