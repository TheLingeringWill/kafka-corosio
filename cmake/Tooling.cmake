# Compiler warnings and clang-tidy for our own targets; format and lint targets.

# --- Warnings -----------------------------------------------------------------
# Applied through kafka_corosio_target_defaults() rather than to the INTERFACE
# library, so they never leak into projects that consume the library.
if(MSVC)
    set(KAFKA_COROSIO_WARNING_FLAGS /W4 /permissive-)
    set(_kc_werror /WX)
else()
    set(KAFKA_COROSIO_WARNING_FLAGS
        -Wall
        -Wextra
        -Wpedantic
        -Wshadow
        -Wconversion
        -Wsign-conversion
        -Wold-style-cast
        -Wnon-virtual-dtor
        -Woverloaded-virtual
        -Wnull-dereference
        -Wimplicit-fallthrough)
    set(_kc_werror -Werror)
endif()
if(KAFKA_COROSIO_WARNINGS_AS_ERRORS)
    list(APPEND KAFKA_COROSIO_WARNING_FLAGS ${_kc_werror})
endif()

# --- clang-tidy -----------------------------------------------------------------
# Homebrew's LLVM is keg-only, so it is not on PATH: look there as well.
set(_kc_llvm_hints
    /opt/homebrew/opt/llvm/bin
    /opt/homebrew/opt/llvm@22/bin
    /opt/homebrew/opt/llvm@21/bin
    /usr/local/opt/llvm/bin)

if(KAFKA_COROSIO_CLANG_TIDY)
    find_program(
        KAFKA_COROSIO_CLANG_TIDY_EXE
        NAMES clang-tidy
        HINTS ${_kc_llvm_hints})
    if(NOT KAFKA_COROSIO_CLANG_TIDY_EXE)
        message(FATAL_ERROR "KAFKA_COROSIO_CLANG_TIDY is ON but clang-tidy was not found")
    endif()
    message(STATUS "kafka_corosio: clang-tidy: ${KAFKA_COROSIO_CLANG_TIDY_EXE}")
endif()

# Warnings and (optionally) clang-tidy for one of our own targets. The library
# is header-only, so clang-tidy sees its headers through the targets that
# include them (the tests); .clang-tidy's HeaderFilterRegex keeps it to ours.
function(kafka_corosio_target_defaults target)
    target_compile_options(${target} PRIVATE ${KAFKA_COROSIO_WARNING_FLAGS})
    if(KAFKA_COROSIO_CLANG_TIDY)
        set_target_properties(${target} PROPERTIES CXX_CLANG_TIDY "${KAFKA_COROSIO_CLANG_TIDY_EXE}")
    endif()
endfunction()

# --- Formatting and linting -------------------------------------------------------
# `cmake --build <dir> --target format` rewrites, `format-check` only checks. They
# run clang-format on the C++ sources (format-cxx, format-cxx-check) and
# cmake-format on the CMake files (format-cmake, format-cmake-check), each one
# only if it was found. `lint-cmake` runs cmake-lint. cmake-format and cmake-lint
# find .cmake-format.yaml by looking up from each file.
if(PROJECT_IS_TOP_LEVEL)
    find_program(
        KAFKA_COROSIO_CLANG_FORMAT_EXE
        NAMES clang-format
        HINTS ${_kc_llvm_hints})
    find_program(KAFKA_COROSIO_CMAKE_FORMAT_EXE NAMES cmake-format)
    find_program(KAFKA_COROSIO_CMAKE_LINT_EXE NAMES cmake-lint)

    set(_kc_format_targets "")
    set(_kc_format_check_targets "")

    if(KAFKA_COROSIO_CLANG_FORMAT_EXE)
        file(
            GLOB_RECURSE
            _kc_cxx_sources
            CONFIGURE_DEPENDS
            "${PROJECT_SOURCE_DIR}/include/*.hpp"
            "${PROJECT_SOURCE_DIR}/test/*.hpp"
            "${PROJECT_SOURCE_DIR}/test/*.cpp"
            "${PROJECT_SOURCE_DIR}/example/*.cpp")
        add_custom_target(
            format-cxx
            COMMAND "${KAFKA_COROSIO_CLANG_FORMAT_EXE}" -i ${_kc_cxx_sources}
            COMMENT "clang-format: rewriting C++ sources"
            VERBATIM)
        add_custom_target(
            format-cxx-check
            COMMAND "${KAFKA_COROSIO_CLANG_FORMAT_EXE}" --dry-run --Werror ${_kc_cxx_sources}
            COMMENT "clang-format: checking C++ sources"
            VERBATIM)
        list(APPEND _kc_format_targets format-cxx)
        list(APPEND _kc_format_check_targets format-cxx-check)
    else()
        message(STATUS "kafka_corosio: clang-format not found, C++ sources are not formatted")
    endif()

    # Never a recursive glob from the top: build/ holds the fetched dependencies.
    file(
        GLOB_RECURSE
        _kc_cmake_sources
        CONFIGURE_DEPENDS
        "${PROJECT_SOURCE_DIR}/cmake/*.cmake"
        "${PROJECT_SOURCE_DIR}/test/CMakeLists.txt"
        "${PROJECT_SOURCE_DIR}/example/CMakeLists.txt")
    list(PREPEND _kc_cmake_sources "${PROJECT_SOURCE_DIR}/CMakeLists.txt")

    if(KAFKA_COROSIO_CMAKE_FORMAT_EXE)
        add_custom_target(
            format-cmake
            COMMAND "${KAFKA_COROSIO_CMAKE_FORMAT_EXE}" -i ${_kc_cmake_sources}
            COMMENT "cmake-format: rewriting CMake files"
            VERBATIM)
        add_custom_target(
            format-cmake-check
            COMMAND "${KAFKA_COROSIO_CMAKE_FORMAT_EXE}" --check ${_kc_cmake_sources}
            COMMENT "cmake-format: checking CMake files"
            VERBATIM)
        list(APPEND _kc_format_targets format-cmake)
        list(APPEND _kc_format_check_targets format-cmake-check)
    else()
        message(STATUS "kafka_corosio: cmake-format not found, CMake files are not formatted")
    endif()

    if(KAFKA_COROSIO_CMAKE_LINT_EXE)
        add_custom_target(
            lint-cmake
            COMMAND "${KAFKA_COROSIO_CMAKE_LINT_EXE}" ${_kc_cmake_sources}
            COMMENT "cmake-lint: checking CMake files"
            VERBATIM)
    else()
        message(STATUS "kafka_corosio: cmake-lint not found, no lint-cmake target")
    endif()

    if(_kc_format_targets)
        # Aggregates that run no command of their own, so a COMMENT would never be
        # printed. The suppression ends with this if() block.
        # cmake-lint: disable=C0113
        add_custom_target(format)
        add_custom_target(format-check)
        add_dependencies(format ${_kc_format_targets})
        add_dependencies(format-check ${_kc_format_check_targets})
    endif()
endif()
