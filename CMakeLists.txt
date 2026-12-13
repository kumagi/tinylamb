cmake_minimum_required(VERSION 3.21)
project(tinylamb LANGUAGES C CXX)

if(POLICY CMP0135)
    cmake_policy(SET CMP0135 NEW)
endif()

include(CTest)

option(TINYLAMB_ENABLE_WARNINGS "Enable compiler warnings" ON)
option(TINYLAMB_ENABLE_PEDANTIC_WARNINGS
       "Enable additional strict compiler warnings" ON)
option(TINYLAMB_ENABLE_CONVERSION_WARNINGS
       "Enable noisy implicit numeric conversion warnings (requires TINYLAMB_ENABLE_WARNINGS=ON, TINYLAMB_ENABLE_PEDANTIC_WARNINGS=ON, GCC/Clang)"
       OFF)
option(TINYLAMB_ENABLE_SANITIZERS "Build with AddressSanitizer and UBSan" OFF)
option(TINYLAMB_ENABLE_COVERAGE "Build with coverage instrumentation" OFF)
option(TINYLAMB_ENABLE_GOOGLESQL
       "Download/bundle the GoogleSQL execute_query parser binary (tinylamb_sql always compiles; runtime gated by GoogleSqlFrontend::Available())"
       ON)
option(TINYLAMB_ENABLE_LLVM_JIT "Build LLVM ORC expression kernels" ON)
option(TINYLAMB_ENABLE_FUZZ "Build libFuzzer targets" OFF)
option(TINYLAMB_ENABLE_TSAN "Build with ThreadSanitizer" OFF)
option(TINYLAMB_TSAN_DETECT_DEADLOCKS
       "Run TSan tests with detect_deadlocks=1 (lock-order inversion detection; requires TINYLAMB_ENABLE_TSAN=ON)"
       OFF)
option(TINYLAMB_ENABLE_LTO "Enable IPO/LTO for Release builds" OFF)
option(TINYLAMB_ENABLE_ADBC "Build the embedded ADBC driver" OFF)

if(TINYLAMB_TSAN_DETECT_DEADLOCKS AND NOT TINYLAMB_ENABLE_TSAN)
    message(FATAL_ERROR
            "TINYLAMB_TSAN_DETECT_DEADLOCKS=ON requires TINYLAMB_ENABLE_TSAN=ON")
endif()
if(TINYLAMB_ENABLE_CONVERSION_WARNINGS)
    if(NOT TINYLAMB_ENABLE_WARNINGS OR NOT TINYLAMB_ENABLE_PEDANTIC_WARNINGS)
        message(FATAL_ERROR
                "TINYLAMB_ENABLE_CONVERSION_WARNINGS=ON requires "
                "TINYLAMB_ENABLE_WARNINGS=ON and TINYLAMB_ENABLE_PEDANTIC_WARNINGS=ON")
    endif()
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        message(FATAL_ERROR
                "TINYLAMB_ENABLE_CONVERSION_WARNINGS=ON requires GCC or Clang")
    endif()
endif()

# Centralized third-party versions (M6.6).
# 1.17.0: the 1.14 gtest-printers.h `(CharType)*` template argument does not
# parse under clang 21, which broke clang-tidy runs over every test TU (broken
# AST -> spurious cppcoreguidelines-init-variables fixits).
set(TINYLAMB_GOOGLETEST_VERSION "1.17.0" CACHE STRING "GoogleTest version")
set(TINYLAMB_GOOGLETEST_SHA256
    "40d4ec942217dcc84a9ebe2a68584ada7d4a33a8ee958755763278ea1c5e18ff"
    CACHE STRING "GoogleTest archive SHA-256")
if(NOT TINYLAMB_GOOGLETEST_VERSION STREQUAL "1.17.0" AND
   TINYLAMB_GOOGLETEST_SHA256 STREQUAL
       "40d4ec942217dcc84a9ebe2a68584ada7d4a33a8ee958755763278ea1c5e18ff")
    message(FATAL_ERROR
        "TINYLAMB_GOOGLETEST_VERSION=${TINYLAMB_GOOGLETEST_VERSION} does not "
        "match the pinned 1.17.0 SHA256. Update TINYLAMB_GOOGLETEST_SHA256 "
        "together with TINYLAMB_GOOGLETEST_VERSION.")
endif()

if(NOT DEFINED CMAKE_CXX_COMPILER_LAUNCHER AND NOT DEFINED CMAKE_C_COMPILER_LAUNCHER)
    find_program(CCACHE_PROGRAM ccache)
    if(CCACHE_PROGRAM)
        set(CMAKE_CXX_COMPILER_LAUNCHER "${CCACHE_PROGRAM}")
        set(CMAKE_C_COMPILER_LAUNCHER "${CCACHE_PROGRAM}")
    endif()
endif()

find_program(MOLD_PROGRAM mold)
if(MOLD_PROGRAM AND NOT APPLE)
    if(NOT CMAKE_CROSSCOMPILING AND
       NOT CMAKE_SYSROOT AND
       CMAKE_HOST_SYSTEM_NAME STREQUAL CMAKE_SYSTEM_NAME AND
       CMAKE_HOST_SYSTEM_PROCESSOR STREQUAL CMAKE_SYSTEM_PROCESSOR AND
       (CMAKE_CXX_COMPILER_ID MATCHES "Clang" OR
        (CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND
         CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL "12.1")))
        add_link_options(-fuse-ld=mold)
        # Links always run on the submit host. A distributed Ninja build can
        # otherwise start dozens of multithreaded test links alongside Clang.
        if(BUILD_TESTING AND CMAKE_GENERATOR MATCHES "^Ninja" AND
           NOT DEFINED CMAKE_JOB_POOL_LINK)
            set_property(GLOBAL APPEND PROPERTY JOB_POOLS tinylamb_link=4)
            set(CMAKE_JOB_POOL_LINK tinylamb_link)
            add_link_options("LINKER:--threads=4")
        endif()
        message(STATUS "Linker: mold (${MOLD_PROGRAM})")
    endif()
endif()

if(TINYLAMB_ENABLE_LTO)
    if(CMAKE_CONFIGURATION_TYPES)
        set(CMAKE_INTERPROCEDURAL_OPTIMIZATION_RELEASE TRUE)
    elseif(CMAKE_BUILD_TYPE STREQUAL "Release")
        set(CMAKE_INTERPROCEDURAL_OPTIMIZATION TRUE)
    else()
        message(WARNING "TINYLAMB_ENABLE_LTO=ON only takes effect in Release builds")
    endif()
endif()

# Architecture tuning: "native" compiles for the building machine (AVX-512
# etc.); any other non-empty value is passed through as the -march argument
# (e.g. x86-64-v3). Empty keeps the portable baseline default for the general
# build; set TINYLAMB_ENABLE_PAX_AVX2=OFF as well when building portable
# binaries targeting pre-Haswell x86_64 CPUs without AVX2/BMI2.
set(TINYLAMB_ARCH "" CACHE STRING
    "Architecture flag: empty (portable baseline) | native | <raw -march value>")
if(NOT TINYLAMB_ARCH STREQUAL "")
    if(TINYLAMB_ARCH STREQUAL "native")
        if(CMAKE_CROSSCOMPILING)
            message(FATAL_ERROR
                "TINYLAMB_ARCH=native cannot be used when cross-compiling "
                "(target=${CMAKE_SYSTEM_PROCESSOR}, "
                "host=${CMAKE_HOST_SYSTEM_PROCESSOR}); leave TINYLAMB_ARCH "
                "empty to use the toolchain's target CPU flags or specify an "
                "explicit target architecture")
        elseif(CMAKE_SYSTEM_PROCESSOR MATCHES "^(aarch64|arm64|ARM64|arm.*|ARM.*)$")
            add_compile_options(-mcpu=native)
        else()
            add_compile_options(-march=native)
        endif()
    else()
        add_compile_options(-march=${TINYLAMB_ARCH})
    endif()
endif()

if(TINYLAMB_ENABLE_TSAN)
    add_compile_options(-fsanitize=thread -fno-omit-frame-pointer)
    add_link_options(-fsanitize=thread)
endif()

# libFuzzer targets need MORE than their own TU instrumented: the SQL/plan/
# executor fuzzers call straight into tinylamb::sql, so without layer-wide
# coverage the whole engine is one black box (cov stays at 1, the corpus
# cannot guide mutations). fuzzer-no-link adds the PC table everywhere; the
# actual libFuzzer runtime is linked only by add_fuzzer_test.  GCC has no
# fuzzer-no-link, so this applies to clang fuzz builds only.
if(TINYLAMB_ENABLE_FUZZ AND CMAKE_CXX_COMPILER_ID MATCHES "Clang")
    add_compile_options(-fsanitize=fuzzer-no-link,undefined,bounds
                        -fno-sanitize-recover=undefined,bounds)
    add_link_options(-fsanitize=fuzzer-no-link,undefined,bounds)
endif()

# Global allocator swap. "system" keeps the libc allocator; "mimalloc"
# vendors the pinned upstream release (FetchContent, like dbgen below) and
# "jemalloc" links the system libjemalloc. Executor workloads allocate
# heavily per row (Row images, group tables, accumulator state), and the
# allocator's per-thread caches change TPC-H end-to-end time by double-digit
# percents, so the choice is a first-class build knob. Sanitizers must keep
# the system allocator: ASan / TSan intercept malloc themselves.
set(TINYLAMB_ALLOCATOR "system" CACHE STRING
    "Global allocator: system | mimalloc | jemalloc")
set_property(CACHE TINYLAMB_ALLOCATOR PROPERTY
    STRINGS system mimalloc jemalloc)
if(NOT TINYLAMB_ALLOCATOR STREQUAL "system")
    if(TINYLAMB_ENABLE_SANITIZERS OR TINYLAMB_ENABLE_TSAN
            OR TINYLAMB_ENABLE_FUZZ)
        message(WARNING "TINYLAMB_ALLOCATOR=${TINYLAMB_ALLOCATOR} ignored "
                "under sanitizers/fuzz; using the system allocator")
        set(TINYLAMB_ALLOCATOR "system")
    elseif(TINYLAMB_ALLOCATOR STREQUAL "mimalloc")
        include(FetchContent)
        FetchContent_Declare(mimalloc
            GIT_REPOSITORY https://github.com/microsoft/mimalloc.git
            GIT_TAG "v2.1.7"
            GIT_SHALLOW TRUE)
        FetchContent_MakeAvailable(mimalloc)
# The `mimalloc` target overrides malloc / free / operator new for every
# executable linked into this directory scope.
        link_libraries(mimalloc)
        message(STATUS "Allocator: mimalloc (vendored v2.1.7)")
    elseif(TINYLAMB_ALLOCATOR STREQUAL "jemalloc")
        find_library(TINYLAMB_JEMALLOC_LIBRARY
            NAMES jemalloc libjemalloc.so.2)
        if(NOT TINYLAMB_JEMALLOC_LIBRARY)
            message(FATAL_ERROR "TINYLAMB_ALLOCATOR=jemalloc but libjemalloc "
                    "was not found on this system")
        endif()
        link_libraries("${TINYLAMB_JEMALLOC_LIBRARY}")
        message(STATUS "Allocator: jemalloc (${TINYLAMB_JEMALLOC_LIBRARY})")
    else()
        message(FATAL_ERROR "TINYLAMB_ALLOCATOR must be system, mimalloc, "
                "or jemalloc (got '${TINYLAMB_ALLOCATOR}')")
    endif()
endif()

set(TINYLAMB_GOOGLESQL_VERSION "2026.7.2" CACHE STRING
    "Pinned GoogleSQL release used by the SQL frontend")

# The EXPECTED_HASH values below are pinned to 2026.7.2. Letting a caller
# override only the version produces a cryptic checksum mismatch at download
# time; fail early with an actionable message instead. When upgrading, bump
# both the version and the per-platform SHA256 values together.
if(TINYLAMB_ENABLE_GOOGLESQL AND
   NOT TINYLAMB_GOOGLESQL_VERSION STREQUAL "2026.7.2")
    message(FATAL_ERROR
        "TINYLAMB_GOOGLESQL_VERSION=${TINYLAMB_GOOGLESQL_VERSION} has no pinned "
        "SHA256 (the download hashes in this file are for 2026.7.2). Update "
        "the _googlesql_sha256 values together with the version.")
endif()

if(TINYLAMB_ENABLE_GOOGLESQL)
    set(_googlesql_download_dir "${CMAKE_BINARY_DIR}/_deps/googlesql")
    set(_googlesql_executable "${_googlesql_download_dir}/execute_query")
    if(DEFINED TINYLAMB_GOOGLESQL_EXECUTABLE_PATH AND
       NOT TINYLAMB_GOOGLESQL_EXECUTABLE_PATH STREQUAL "")
        set(_googlesql_executable "${TINYLAMB_GOOGLESQL_EXECUTABLE_PATH}")
    elseif(WIN32 OR CMAKE_CROSSCOMPILING)
        # Never pick a host-installed parser binary during cross-compilation or
        # Windows builds. Callers can still supply a target-native parser via
        # TINYLAMB_GOOGLESQL_EXECUTABLE_PATH (handled above).
        message(WARNING
                "No prebuilt GoogleSQL parser is available for Windows or "
                "cross builds; set TINYLAMB_GOOGLESQL_EXECUTABLE_PATH to a "
                "native parser or the SQL frontend will be unavailable")
        set(TINYLAMB_ENABLE_GOOGLESQL OFF)
    elseif(EXISTS "$ENV{HOME}/.local/share/googlesql-zygote/execute_query_parse")
        set(_googlesql_local_source
            "$ENV{HOME}/.local/share/googlesql-zygote/execute_query_parse")
    elseif(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND
       CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64|AMD64)$")
        set(_googlesql_asset "execute_query_linux")
        set(_googlesql_sha256
            "d362b2469f7077db5c8029f594dd4c435efb162fce0f50c51c9b85695fe98041")
    elseif(APPLE)
        set(_googlesql_asset "execute_query_macos")
        set(_googlesql_sha256
            "f0e9532a6a6285f97fc684461825fb481c07879f08dd28c25e2322d52f99ac29")
    elseif(EXISTS "$ENV{HOME}/.local/share/googlesql-zygote/execute_query.real")
        set(_googlesql_local_source
            "$ENV{HOME}/.local/share/googlesql-zygote/execute_query.real")
    else()
        message(WARNING
                "No prebuilt GoogleSQL parser is available for this platform; "
                "the SQL frontend will be unavailable")
        set(TINYLAMB_ENABLE_GOOGLESQL OFF)
    endif()

    set(_googlesql_stamp_file "${_googlesql_download_dir}/.pin_stamp")
    set(_googlesql_need_fetch FALSE)
    if(TINYLAMB_ENABLE_GOOGLESQL AND DEFINED _googlesql_local_source)
        file(SHA256 "${_googlesql_local_source}" _googlesql_local_sha256)
        set(_googlesql_expected_stamp "local:${_googlesql_local_sha256}")
        set(_googlesql_need_local_copy FALSE)
        if(NOT EXISTS "${_googlesql_executable}" OR
           NOT EXISTS "${_googlesql_stamp_file}")
            set(_googlesql_need_local_copy TRUE)
        else()
            file(READ "${_googlesql_stamp_file}" _googlesql_saved_stamp)
            string(STRIP "${_googlesql_saved_stamp}" _googlesql_saved_stamp)
            if(NOT _googlesql_saved_stamp STREQUAL "${_googlesql_expected_stamp}")
                set(_googlesql_need_local_copy TRUE)
            endif()
        endif()
        if(_googlesql_need_local_copy)
            file(MAKE_DIRECTORY "${_googlesql_download_dir}")
            file(COPY_FILE "${_googlesql_local_source}" "${_googlesql_executable}")
            file(CHMOD "${_googlesql_executable}"
                 PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE
                             GROUP_READ GROUP_EXECUTE WORLD_READ WORLD_EXECUTE)
            file(WRITE "${_googlesql_stamp_file}" "${_googlesql_expected_stamp}\n")
        endif()
    elseif(TINYLAMB_ENABLE_GOOGLESQL AND DEFINED _googlesql_asset)
        set(_googlesql_expected_stamp "${TINYLAMB_GOOGLESQL_VERSION}:${_googlesql_sha256}")
        if(NOT EXISTS "${_googlesql_executable}")
            set(_googlesql_need_fetch TRUE)
        elseif(NOT EXISTS "${_googlesql_stamp_file}")
            file(SHA256 "${_googlesql_executable}" _googlesql_actual_sha256)
            if(NOT _googlesql_actual_sha256 STREQUAL "${_googlesql_sha256}" AND
               NOT EXISTS "/google/bin/releases/googlesql-devtools/execute_query/execute_query")
                set(_googlesql_need_fetch TRUE)
            else()
                file(WRITE "${_googlesql_stamp_file}" "${_googlesql_expected_stamp}\n")
            endif()
        else()
            file(READ "${_googlesql_stamp_file}" _googlesql_saved_stamp)
            string(STRIP "${_googlesql_saved_stamp}" _googlesql_saved_stamp)
            if(NOT _googlesql_saved_stamp STREQUAL "${_googlesql_expected_stamp}")
                set(_googlesql_need_fetch TRUE)
            endif()
        endif()
    endif()
    if(_googlesql_need_fetch)
        if(EXISTS "/google/bin/releases/googlesql-devtools/execute_query/execute_query")
            file(MAKE_DIRECTORY "${_googlesql_download_dir}")
            file(COPY "/google/bin/releases/googlesql-devtools/execute_query/execute_query"
                 DESTINATION "${_googlesql_download_dir}"
                 FILE_PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE
                                  GROUP_READ GROUP_EXECUTE WORLD_READ WORLD_EXECUTE)
            file(WRITE "${_googlesql_stamp_file}" "${_googlesql_expected_stamp}\n")
        else()
            file(MAKE_DIRECTORY "${_googlesql_download_dir}")
            file(DOWNLOAD
                 "https://github.com/google/googlesql/releases/download/${TINYLAMB_GOOGLESQL_VERSION}/${_googlesql_asset}"
                 "${_googlesql_executable}"
                 EXPECTED_HASH "SHA256=${_googlesql_sha256}"
                 SHOW_PROGRESS
                 STATUS _googlesql_download_status)
            list(GET _googlesql_download_status 0 _googlesql_download_code)
            if(NOT _googlesql_download_code EQUAL 0)
                list(GET _googlesql_download_status 1 _googlesql_download_error)
                message(FATAL_ERROR
                        "Failed to download GoogleSQL ${TINYLAMB_GOOGLESQL_VERSION}: "
                        "${_googlesql_download_error}")
            endif()
            file(CHMOD "${_googlesql_executable}"
                 PERMISSIONS OWNER_READ OWNER_WRITE OWNER_EXECUTE
                             GROUP_READ GROUP_EXECUTE WORLD_READ WORLD_EXECUTE)
            file(WRITE "${_googlesql_stamp_file}" "${_googlesql_expected_stamp}\n")
        endif()
    endif()
endif()

find_package(Threads REQUIRED)
if(TINYLAMB_ENABLE_LLVM_JIT)
    find_package(LLVM CONFIG QUIET
                 HINTS /opt/homebrew/opt/llvm/lib/cmake/llvm
                       /usr/local/opt/llvm/lib/cmake/llvm)
endif()

if(TINYLAMB_ENABLE_SANITIZERS)
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        message(FATAL_ERROR
                "TINYLAMB_ENABLE_SANITIZERS requires GCC or Clang")
    endif()

    add_library(tinylamb_sanitizers INTERFACE)
    target_compile_options(tinylamb_sanitizers INTERFACE
            -fsanitize=address,undefined,bounds
            -fno-sanitize-recover=undefined,bounds
            -fsanitize-address-use-after-scope
            -fno-omit-frame-pointer)
    target_link_options(tinylamb_sanitizers INTERFACE
            -fsanitize=address,undefined,bounds)
endif()

if(TINYLAMB_ENABLE_COVERAGE)
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
        message(FATAL_ERROR
                "TINYLAMB_ENABLE_COVERAGE requires GCC or Clang")
    endif()

    add_library(tinylamb_coverage INTERFACE)
    target_compile_options(tinylamb_coverage INTERFACE --coverage)
    target_link_options(tinylamb_coverage INTERFACE --coverage)
endif()

function(tinylamb_apply_options target)
    target_compile_features(${target} PRIVATE cxx_std_20)

    if(TINYLAMB_ENABLE_WARNINGS)
        if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
            target_compile_options(${target} PRIVATE -Wall -Wextra)
            if(TINYLAMB_ENABLE_PEDANTIC_WARNINGS)
                target_compile_options(${target} PRIVATE
                        -Wpedantic
                        -Wshadow
                        -Wformat=2
                        -Wundef
                        -Wextra-semi
                        -Wimplicit-fallthrough)
                # icecc compiles preprocessed files whose GNU line markers are
                # generated by the compiler, not present in project sources.
                if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
                    target_compile_options(${target} PRIVATE -Wno-gnu-line-marker)
                endif()
                if(TINYLAMB_ENABLE_CONVERSION_WARNINGS)
                    target_compile_options(${target} PRIVATE
                            -Wconversion
                            -Wsign-conversion)
                endif()
            endif()
        elseif(MSVC)
            target_compile_options(${target} PRIVATE /W4)
        endif()
    endif()

    if(TINYLAMB_ENABLE_SANITIZERS)
        target_link_libraries(${target} PRIVATE tinylamb_sanitizers)
    endif()

    if(TINYLAMB_ENABLE_COVERAGE)
        target_link_libraries(${target} PRIVATE tinylamb_coverage)
    endif()
endfunction()

function(tinylamb_add_layer target)
    set(options "")
    set(oneValueArgs ALIAS)
    set(multiValueArgs SOURCES DEPENDS)
    cmake_parse_arguments(TINYLAMB "${options}" "${oneValueArgs}"
                          "${multiValueArgs}" ${ARGN})

    add_library(${target} STATIC ${TINYLAMB_SOURCES})
    if(TINYLAMB_ALIAS)
        add_library(${TINYLAMB_ALIAS} ALIAS ${target})
    endif()
    target_compile_features(${target} PUBLIC cxx_std_20)
    tinylamb_apply_options(${target})
    target_include_directories(${target}
            PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
    if(TINYLAMB_DEPENDS)
        target_link_libraries(${target} PRIVATE ${TINYLAMB_DEPENDS})
    endif()
endfunction()

set(TINYLAMB_LAYER_LIBS
        tinylamb_common
        tinylamb_type
        tinylamb_page
        tinylamb_index
        tinylamb_table
        tinylamb_database
        tinylamb_expression
        tinylamb_executor)

# Layer 1: common utilities (no upstream tinylamb dependencies).
tinylamb_add_layer(tinylamb_common
        ALIAS tinylamb::common
        SOURCES
        common/serdes.cpp
        common/log_message.cpp
        common/memory_budget.cpp
        common/query_grant.cpp
        common/spill/spill_store.cpp
        common/encoder.cpp
        common/decoder.cpp
        common/runtime_filter.cpp
        common/decision_trace.cpp
        common/parallel_work.cpp
        common/diva_range_filter.cpp
        common/fused_csv_parser.cpp
        common/sorted_distinct_runs.cpp
        common/fulltext_analyzer.cpp
        common/regex_guard.cpp
        common/binary_fuse_filter.cpp
        common/grafite_filter.cpp
        common/dynamic_flat_filter.cpp
        common/memento_filter.cpp
        common/kll_sketch.cpp
        common/ultraloglog.cpp
        common/sublime_sketch.cpp
        common/platform/cpu_affinity.cpp
        common/platform/range_selection.cpp
        common/platform/event_poller.cpp
        common/platform/file_io.cpp
        common/platform/int128_rt.cpp
        common/platform/process.cpp
        common/platform/socket.cpp
        common/platform/time_format.cpp
        common/platform/time_zone.cpp)
# Optional linear-time regex replacement. Builds without RE2 retain the
# guarded standard-library evaluator and identical replacement syntax.
option(TINYLAMB_ENABLE_RE2 "Use installed RE2 for regular expression replacement" ON)
if(TINYLAMB_ENABLE_RE2)
    find_path(TINYLAMB_RE2_INCLUDE_DIR re2/re2.h)
    find_library(TINYLAMB_RE2_LIBRARY NAMES re2)
    if(TINYLAMB_RE2_INCLUDE_DIR AND TINYLAMB_RE2_LIBRARY)
        target_include_directories(tinylamb_common SYSTEM PRIVATE ${TINYLAMB_RE2_INCLUDE_DIR})
        target_link_libraries(tinylamb_common PRIVATE ${TINYLAMB_RE2_LIBRARY})
        target_compile_definitions(tinylamb_common PRIVATE TINYLAMB_HAVE_RE2=1)
        message(STATUS "Regex replacement: RE2 (${TINYLAMB_RE2_LIBRARY})")
    else()
        message(STATUS "Regex replacement: guarded std::regex (RE2 not installed)")
    endif()
endif()

if(APPLE)
# common/platform/time_zone.cpp: Apple's libc++ ships no C++20 tzdb, so
# zone lookups go through CFTimeZone.
    target_link_libraries(tinylamb_common PUBLIC "-framework CoreFoundation")
elseif(WIN32)
    target_link_libraries(tinylamb_common PUBLIC ws2_32)
endif()

# Layer 2: type system.
tinylamb_add_layer(tinylamb_type
        ALIAS tinylamb::type
        SOURCES
        type/row.cpp
        type/row_block_codec.cpp
        type/schema.cpp
        type/date.cpp
        type/interval.cpp
        type/numeric.cpp
        type/column.cpp
        type/value.cpp
        type/collation.cpp
        type/constraint.cpp
        type/column_name.cpp
        type/function.cpp
        type/type.cpp
        type/vector.cpp
        DEPENDS tinylamb::common)

# Layer 3: page + recovery + transaction (tightly coupled storage foundation).
tinylamb_add_layer(tinylamb_page
        ALIAS tinylamb::page
        SOURCES
        page/out_of_line_store.cpp
        page/page.cpp
        page/page_lsm_store.cpp
        page/row_page.cpp
        page/page_manager.cpp
        page/page_type.cpp
        page/page_ref.cpp
        recovery/logger.cpp
        recovery/log_record.cpp
        recovery/recovery_manager.cpp
        recovery/checkpoint_manager.cpp
        transaction/transaction.cpp
        transaction/transaction_manager.cpp
        DEPENDS tinylamb::type)

# Layer 4: index structures (LSM-Tree index).
tinylamb_add_layer(tinylamb_index
        ALIAS tinylamb::index
        SOURCES
        index/lsm_index.cpp
        index/index.cpp
        index/index_schema.cpp
        index/hnsw_index.cpp
        DEPENDS tinylamb::page)

# Layer 5: table access (includes index_scan_iterator to avoid table<->index cycle).
set(TINYLAMB_PAX_SOURCES
        table/memtable/memtable.cpp
        table/memtable/skiplist.cpp
        table/sorted_run/sorted_run.cpp
        table/pax_chunk/pax_chunk.cpp
        table/pax_chunk/pax_chunk_codecs.cpp
        table/pax_chunk/pax_chunk_access.cpp
        table/pax_chunk/pax_chunk_encode.cpp
        table/pax_chunk/pax_chunk_scan.cpp
        table/pax_chunk/pax_chunk_aggregate.cpp
        table/pax_chunk/fsst_like.cpp
        table/workload/workload.cpp
        table/fragment/fragment.cpp)
option(TINYLAMB_ENABLE_PAX_AVX2
       "Compile PAX chunk sources with -mavx2 -mbmi2 on x86_64 (set OFF for portable pre-Haswell x86_64)"
       ON)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
    set(_pax_compile_opts "-Wno-pedantic;-Wno-shadow;-Wno-undef")
    if(TINYLAMB_ENABLE_PAX_AVX2 AND
       CMAKE_SYSTEM_PROCESSOR MATCHES "^(x86_64|amd64|AMD64)$")
        include(CheckCXXCompilerFlag)
        check_cxx_compiler_flag("-mavx2" TINYLAMB_CXX_HAS_MAVX2)
        check_cxx_compiler_flag("-mbmi2" TINYLAMB_CXX_HAS_MBMI2)
        if(TINYLAMB_CXX_HAS_MAVX2 AND TINYLAMB_CXX_HAS_MBMI2)
            list(APPEND _pax_compile_opts "-mavx2" "-mbmi2")
        endif()
    endif()
    set_source_files_properties(${TINYLAMB_PAX_SOURCES}
            PROPERTIES COMPILE_OPTIONS "${_pax_compile_opts}")
endif()
tinylamb_add_layer(tinylamb_table
        ALIAS tinylamb::table
        SOURCES
        table/table.cpp
        table/search_index.cpp
        table/full_scan_iterator.cpp
        table/lstable_bridge.cpp
        table/fastlanes_bitpack.cpp
        table/alp_compression.cpp
        table/fastlanes_for.cpp
        table/fastlanes_delta.cpp
        table/fastlanes_rle.cpp
        table/onpair16_compression.cpp
        table/tlcs_compression.cpp
        table/tlcs_file.cpp
        table/table_statistics.cpp
        table/vector_statistics.cpp
        index/index_scan_iterator.cpp
        ${TINYLAMB_PAX_SOURCES}
        DEPENDS tinylamb::index)

find_library(TINYLAMB_ZSTD_LIBRARY NAMES zstd)
find_path(TINYLAMB_ZSTD_INCLUDE_DIR NAMES zstd.h)
if(TINYLAMB_ZSTD_LIBRARY AND TINYLAMB_ZSTD_INCLUDE_DIR)
  message(STATUS "TLCS compression: Zstandard enabled (${TINYLAMB_ZSTD_LIBRARY})")
  target_compile_definitions(tinylamb_table PRIVATE TINYLAMB_HAS_ZSTD=1)
  target_include_directories(tinylamb_table PRIVATE "${TINYLAMB_ZSTD_INCLUDE_DIR}")
  target_link_libraries(tinylamb_table PUBLIC "${TINYLAMB_ZSTD_LIBRARY}")
endif()

# Layer 6: catalog and database orchestration.
tinylamb_add_layer(tinylamb_database
        ALIAS tinylamb::database
        SOURCES
        database/database.cpp
        database/database_files.cpp
        database/page_storage.cpp
        database/transaction_context.cpp
        DEPENDS tinylamb::table)

# Layer 7: expression evaluation.
tinylamb_add_layer(tinylamb_expression
        ALIAS tinylamb::expression
        SOURCES
        expression/binary_expression.cpp
        expression/unary_expression.cpp
        expression/aggregate_expression.cpp
        expression/case_expression.cpp
        expression/in_expression.cpp
        expression/function_call_expression.cpp
        expression/query_expression.cpp
        expression/interval_expression.cpp
        expression/array_expression.cpp
        expression/cast_expression.cpp
        expression/lambda_expression.cpp
        expression/window_function_expression.cpp
        expression/proto_text.cpp
        expression/rewrite.cpp
        expression/expr_simplify_oracle.cpp
        expression/sql_udf.cpp
        expression/proto_schema.cpp
        expression/collation.cpp

        expression/bytecode.cpp
        expression/jit.cpp
        expression/pax_jit.cpp
        expression/column_value.cpp
        expression/expression.cpp
        expression/named_expression.cpp
        DEPENDS tinylamb::database)

find_package(ICU COMPONENTS uc i18n REQUIRED)
target_link_libraries(tinylamb_expression PUBLIC ICU::uc ICU::i18n)

if(LLVM_FOUND AND TINYLAMB_ENABLE_LLVM_JIT)
    target_compile_definitions(tinylamb_expression PRIVATE TINYLAMB_HAS_LLVM=1)
    # LLVM ORC JIT code pages do not carry Clang's -fsanitize=function type-hash
    # prefix at (fn - 8), so indirect calls into JIT kernels from pax_jit.cpp
    # SEGV on the unmapped guard page under UBSan unless function-pointer
    # sanitization is disabled for this TU (all other UBSan checks remain on).
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        set_source_files_properties(expression/pax_jit.cpp PROPERTIES
                COMPILE_OPTIONS "-fno-sanitize=function")
    endif()
    target_include_directories(tinylamb_expression SYSTEM PRIVATE
            ${LLVM_INCLUDE_DIRS})
    if(LLVM_LINK_LLVM_DYLIB AND TARGET LLVM)
        llvm_config(tinylamb_expression USE_SHARED
                Core OrcJIT ExecutionEngine RuntimeDyld Support Passes native)
    else()
        llvm_map_components_to_libnames(TINYLAMB_LLVM_LIBS
                Core OrcJIT ExecutionEngine RuntimeDyld Support Passes native)
        target_link_libraries(tinylamb_expression PUBLIC ${TINYLAMB_LLVM_LIBS})
    endif()
endif()

# Layer 8: plan + executor (+ query_data used by the optimizer).
tinylamb_add_layer(tinylamb_executor
        ALIAS tinylamb::executor
        SOURCES
        executor/full_scan.cpp
        executor/parallel_scan.cpp
        executor/projection.cpp
        executor/aggregation.cpp
        executor/grouped_aggregate.cpp
        executor/parallel_aggregation.cpp
        executor/zone_map.cpp
        executor/query_memory.cpp
        executor/spill_file.cpp
        executor/data_chunk.cpp
        executor/executor_base.cpp
        executor/selection.cpp
        executor/detail/polar_adaptive_router.cpp
        executor/hash_join.cpp
        executor/band_join.cpp
        executor/zigzag_join.cpp
        executor/merge_join.cpp
        executor/merge_append.cpp
        executor/cross_join.cpp
        executor/insert.cpp
        executor/update.cpp
        executor/delete.cpp
        executor/foreign_key.cpp
        executor/sort.cpp
        executor/topn.cpp
        executor/limit.cpp
        executor/table_sample.cpp
        executor/minmax_index.cpp
        executor/set_operation.cpp
        executor/distinct.cpp
        executor/values.cpp
        executor/unnest.cpp
        executor/apply.cpp
        executor/recursive_cte.cpp
        executor/window.cpp
        executor/relational.cpp
        executor/relational_derived.cpp
        executor/relational_grouped_cte_joins.cpp
        executor/relational_quotient_set_counts.cpp
        executor/relational_set_ops.cpp
        executor/relational_projection.cpp
        executor/relational_ordered_limits.cpp
        executor/relational_scalar_counts.cpp
        executor/relational_preaggregation.cpp
        executor/relational_return_counts.cpp
        executor/relational_market_share.cpp
        executor/relational_ordered_fetch.cpp
        executor/relational_intersect_counts.cpp
        executor/relational_group_thresholds.cpp
        executor/relational_witness_counts.cpp
        executor/relational_revenue_runs.cpp
        executor/relational_factory.cpp
        executor/pipeline_lowering.cpp
        executor/detail/columnar_table.cpp
        executor/detail/relation.cpp
        executor/detail/relational_sort_limit.cpp
        executor/detail/subquery_runtime.cpp
        executor/detail/window_eval.cpp
        executor/detail/window_eval_columnar.cpp
        executor/detail/expression_eval.cpp
        executor/detail/function_eval.cpp
        executor/detail/aggregate_accumulator.cpp
        executor/detail/scan_filter.cpp
        executor/detail/scan_source.cpp
        executor/detail/parallel_scan_filter.cpp
        executor/detail/parallel_table_scan.cpp
        executor/detail/planning_heuristics.cpp
        executor/detail/row_join.cpp
        executor/detail/inner_row_join.cpp
        executor/detail/columnar_join.cpp
        executor/detail/planning_columnar_keys.cpp
        executor/detail/build_input.cpp
        executor/detail/relational_rpt_transfer.cpp
        executor/detail/parachute_filter.cpp
        executor/detail/split_join.cpp
        executor/detail/ordered_join_input.cpp
        executor/detail/build_input_joins.cpp
        executor/detail/modular_agg_joins.cpp
        executor/detail/analytics_factorized_join.cpp
        executor/detail/linear_chained_hash_table.cpp
        executor/detail/execution_strategies.cpp
        executor/detail/fused_grouped_join_program.cpp
        executor/detail/fused_dense_split.cpp
        executor/detail/fused_group_emit.cpp
        executor/detail/fused_dense_aggregates.cpp
        executor/detail/fused_group_probe.cpp
        executor/detail/fused_raw_aggregates.cpp
        executor/detail/fused_compact_radix.cpp
        executor/detail/fused_group_key_layout.cpp
        executor/detail/fused_group_dictionary.cpp
        executor/detail/fused_varchar_groups.cpp
        executor/detail/fused_grouped_join.cpp
        executor/detail/fused_grouped_join_stream.cpp
        executor/detail/typed_column_eval.cpp
        executor/detail/typed_stream_aggregate.cpp
        executor/detail/typed_stream_aggregate_direct.cpp
        executor/detail/typed_stream_aggregate_compact.cpp
        executor/detail/typed_stream_aggregate_dict.cpp
        executor/detail/columnar_tlcs_fast_path.cpp
        executor/detail/columnar_tlcs_block.cpp
        executor/detail/columnar_tlcs_bindings.cpp
        executor/detail/columnar_tlcs_predicates.cpp
        executor/detail/columnar_tlcs_aggregate_state.cpp
        executor/detail/typed_stream_aggregate_partitioned.cpp
        executor/detail/partitioned_aggregate_topk.cpp
        executor/detail/zippy_topk_agg.cpp
        executor/columnar_tlcs_scan_executor.cpp
        executor/detail/explain_format.cpp
        executor/detail/work_table_index.cpp
        executor/detail/ooc/chunk_codec.cpp
        executor/detail/ooc/join_memory_planner.cpp
        executor/detail/ooc/spillable_store.cpp
        executor/detail/ooc/crocsort_merge.cpp
        executor/detail/ooc/external_sorter.cpp
        executor/detail/ooc/recursive_partitioner.cpp
        executor/detail/pipeline/pipeline_ir.cpp
        executor/detail/pipeline/pipeline_ops.cpp
        executor/detail/pipeline/ooc_sort_distinct_sink.cpp
        executor/detail/pipeline/ooc_group_agg_sink.cpp
        executor/detail/pipeline/ooc_hash_join_sink.cpp
        executor/detail/pipeline/ooc_window_sink.cpp
        executor/detail/pipeline/ooc_setop_incsort_sink.cpp
        executor/detail/pipeline/ooc_join_cte_sources.cpp
        executor/index_scan.cpp
        executor/index_only_scan.cpp
        executor/parallel_index_scan.cpp
        executor/lookup_join.cpp
        executor/late_materialization_join.cpp
        executor/bitmap_scan.cpp
        executor/multi_index_covering_scan.cpp
        executor/selection_vector.cpp
        executor/parallel_hash_join.cpp
        executor/parallel_merge_join.cpp
        executor/simd_comparison.cpp
        executor/batch_nested_loop_join.cpp
        executor/pdqsort.cpp
        executor/incremental_sort.cpp
        executor/skip_scan_distinct.cpp
        executor/constant_executor.cpp
        plan/full_scan_plan.cpp
        plan/projection_plan.cpp
        plan/selection_plan.cpp
        plan/product_plan.cpp
        plan/relational_plan.cpp
        plan/optimizer.cpp
        plan/cascades.cpp
        plan/cascades_predicate_rules.cpp
        plan/cascades_aggregate_rules.cpp
        plan/cascades_search.cpp
        executor/detail/rpt_transfer_graph.cpp
        executor/detail/runtime_filter_cost_model.cpp
        executor/detail/factorized_ftree.cpp
        executor/detail/vectorized_chunk_compactor.cpp
        plan/rpt_transfer_pass.cpp
        plan/limit_plan.cpp
        plan/sample_plan.cpp
        plan/group_by_plan.cpp
        plan/sort_plan.cpp
        plan/topn_plan.cpp
        plan/relation_rename_plan.cpp
        plan/implementation_rules.cpp
        plan/index_only_scan_plan.cpp
        plan/multi_index_covering_scan_plan.cpp
        plan/late_materialization_join_plan.cpp
        plan/aggregation_plan.cpp
        plan/empty_plan.cpp
        plan/distinct_plan.cpp
        plan/sort_distinct_plan.cpp
        plan/values_plan.cpp
        plan/minmax_index_plan.cpp
        plan/incremental_sort_plan.cpp
        plan/band_join_plan.cpp
        plan/zigzag_join_plan.cpp
        plan/merge_join_plan.cpp
        plan/set_operation_plan.cpp
        plan/unnest_plan.cpp
        plan/apply_plan.cpp
        plan/recursive_cte_plan.cpp
        plan/window_plan.cpp
        plan/plan_memo_oracle.cpp
        plan/plan.cpp
        plan/index_scan_plan.cpp
        plan/bitmap_scan_plan.cpp
        query/query_data.cpp
        DEPENDS tinylamb::expression)

# Aggregate target preserving tinylamb::core backward compatibility.
add_library(tinylamb_core INTERFACE)
add_library(tinylamb::core ALIAS tinylamb_core)
function(tinylamb_link_layer_group target visibility)
    if(CMAKE_VERSION VERSION_GREATER_EQUAL "3.24" AND
       (CMAKE_CXX_LINK_GROUP_USING_RESCAN_SUPPORTED OR
        CMAKE_LINK_GROUP_USING_RESCAN_SUPPORTED))
        target_link_libraries(${target} ${visibility}
                "$<LINK_GROUP:RESCAN,${ARGN}>"
                Threads::Threads)
        if(TINYLAMB_ZSTD_LIBRARY AND TINYLAMB_ZSTD_INCLUDE_DIR)
            target_link_libraries(${target} ${visibility} "${TINYLAMB_ZSTD_LIBRARY}")
        endif()
        if(TINYLAMB_ENABLE_RE2 AND TINYLAMB_RE2_INCLUDE_DIR AND TINYLAMB_RE2_LIBRARY)
            target_link_libraries(${target} ${visibility} "${TINYLAMB_RE2_LIBRARY}")
        endif()
    elseif(APPLE)
    # ld64 rescans static archives on its own and rejects --start-group.
        target_link_libraries(${target} ${visibility}
                ${ARGN}
                Threads::Threads)
    else()
        target_link_libraries(${target} ${visibility}
                "-Wl,--start-group"
                ${ARGN}
                "-Wl,--end-group"
                Threads::Threads)
    endif()
endfunction()
tinylamb_link_layer_group(tinylamb_core INTERFACE ${TINYLAMB_LAYER_LIBS})

add_library(tinylamb_sql
        STATIC
        query/googlesql_frontend.cpp
        query/googlesql_ast.cpp
        query/googlesql_ast_visitor.cpp
        query/googlesql_ast_visitor_dml.cpp
        query/googlesql_ast_visitor_expr.cpp
        query/sql_template.cpp
        query/sql_engine.cpp
        query/sql_engine_statements.cpp
        query/grouped_pipeline_lowering.cpp
        query/select_rewrites.cpp
        query/select_set_and_join_rewrites.cpp
        query/select_grouped_rewrites.cpp
        query/tpch_select_rewrites.cpp
        query/join_reduction.cpp
        query/sql_oracle_fuzzer.cpp
        query/sql_oracle_checks.cpp
        query/sql_join_fuzzer.cpp
        query/sql_aggregate_fuzzer.cpp
        query/sql_plan_cache_fuzzer.cpp
        query/sql_session_fuzzer.cpp
        query/sql_ooc_fuzzer.cpp
        query/sql_ooc_query_gen.cpp
        query/expr_oracle_fuzzer.cpp
        query/griffin_fuzzer.cpp
        query/sql_diff_oracle_fuzzer.cpp
)
add_library(tinylamb::sql ALIAS tinylamb_sql)
target_compile_features(tinylamb_sql PUBLIC cxx_std_20)
tinylamb_apply_options(tinylamb_sql)
target_link_libraries(tinylamb_sql PUBLIC tinylamb::core)
if(TINYLAMB_ENABLE_GOOGLESQL)
# Runtime path embedded into the frontend. Defaults to the build-tree
# copy; override it when cross-compiling and the target machine keeps the
# parser helper somewhere else.
    set(TINYLAMB_GOOGLESQL_EXECUTABLE_PATH "${_googlesql_executable}"
        CACHE STRING
        "Runtime path of the execute_query helper embedded into tinylamb_sql")
    target_compile_definitions(tinylamb_sql PRIVATE
            TINYLAMB_GOOGLESQL_EXECUTABLE="${TINYLAMB_GOOGLESQL_EXECUTABLE_PATH}")
endif()

add_library(tinylamb_postgres_server
        STATIC
        server/postgres_protocol.cpp
        server/postgres_server.cpp
)
add_library(tinylamb::postgres_server ALIAS tinylamb_postgres_server)
target_compile_features(tinylamb_postgres_server PUBLIC cxx_std_20)
tinylamb_apply_options(tinylamb_postgres_server)
target_include_directories(tinylamb_postgres_server
        PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(tinylamb_postgres_server PUBLIC tinylamb::sql)

if(TINYLAMB_ENABLE_ADBC)
    if(NOT TINYLAMB_ENABLE_GOOGLESQL)
        message(FATAL_ERROR "The embedded ADBC driver requires the GoogleSQL parser")
    endif()
    find_path(TINYLAMB_ADBC_INCLUDE_DIR NAMES arrow-adbc/adbc.h REQUIRED)
    include(FetchContent)
    FetchContent_Declare(nanoarrow
            URL https://codeload.github.com/apache/arrow-nanoarrow/tar.gz/refs/tags/apache-arrow-nanoarrow-0.7.0
            URL_HASH SHA256=bb422ce7ed486abd95eb027a1ac092bbc1b5ed44955e89c098f0a1cb75109d5c)
    FetchContent_MakeAvailable(nanoarrow)
    set_property(TARGET ${TINYLAMB_LAYER_LIBS} tinylamb_sql nanoarrow_static
                 PROPERTY POSITION_INDEPENDENT_CODE ON)
    add_library(adbc_driver_tinylamb SHARED server/adbc_driver.cpp)
    tinylamb_apply_options(adbc_driver_tinylamb)
    set_target_properties(adbc_driver_tinylamb PROPERTIES
            CXX_VISIBILITY_PRESET hidden
            VISIBILITY_INLINES_HIDDEN ON)
    target_include_directories(adbc_driver_tinylamb SYSTEM PRIVATE ${TINYLAMB_ADBC_INCLUDE_DIR})
    target_link_libraries(adbc_driver_tinylamb PRIVATE tinylamb::sql nanoarrow_static)
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
        target_link_options(adbc_driver_tinylamb PRIVATE "LINKER:--exclude-libs,ALL" "LINKER:-z,defs")
    elseif(APPLE)
        target_link_options(adbc_driver_tinylamb PRIVATE "LINKER:-exported_symbol,_AdbcDriverInit")
    endif()
endif()

add_library(tinylamb_tpcc STATIC benchmark/tpcc_workload.cpp)
add_library(tinylamb::tpcc ALIAS tinylamb_tpcc)
target_compile_features(tinylamb_tpcc PUBLIC cxx_std_20)
tinylamb_apply_options(tinylamb_tpcc)
target_include_directories(tinylamb_tpcc PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(tinylamb_tpcc PUBLIC tinylamb::sql)


add_library(tinylamb_test_util INTERFACE)
add_library(tinylamb::test_util ALIAS tinylamb_test_util)
target_compile_features(tinylamb_test_util INTERFACE cxx_std_20)
target_link_libraries(tinylamb_test_util INTERFACE tinylamb::type)

target_include_directories(
        tinylamb_core
        INTERFACE
        ${CMAKE_CURRENT_SOURCE_DIR}
)

target_include_directories(
        tinylamb_sql
        PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}
)

target_include_directories(
        tinylamb_test_util
        INTERFACE
        ${CMAKE_CURRENT_SOURCE_DIR}
)

add_executable(tinylamb
        main.cpp
)
tinylamb_apply_options(tinylamb)
target_link_libraries(
        tinylamb
        PRIVATE
# Shares pgwire::SplitSqlStatements with the server so the CLI does
# not keep a diverged (comment/backslash-unaware) copy of the
# statement splitter; tinylamb::postgres_server transitively links
# tinylamb::sql PUBLIC.
        tinylamb::postgres_server
)
target_include_directories(
        tinylamb
        PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR})

add_executable(tinylamb_import cloud/import.cpp)
tinylamb_apply_options(tinylamb_import)
set(_import_layers ${TINYLAMB_LAYER_LIBS})
list(REMOVE_ITEM _import_layers tinylamb_executor)
tinylamb_link_layer_group(tinylamb_import PRIVATE ${_import_layers})


option(TINYLAMB_ENABLE_FLOCK_GRPC
       "Build C++ Protobuf/gRPC distributed Flock runtime and planner" ON)
if(TINYLAMB_ENABLE_FLOCK_GRPC)
    find_package(Protobuf CONFIG QUIET
                 HINTS /opt/homebrew/lib/cmake/protobuf
                       /usr/local/lib/cmake/protobuf)
    find_package(gRPC CONFIG QUIET
                 HINTS /opt/homebrew/lib/cmake/grpc
                       /usr/local/lib/cmake/grpc)
    find_program(TINYLAMB_PROTOC_EXECUTABLE protoc
                 HINTS /opt/homebrew/bin /usr/local/bin)
    find_program(TINYLAMB_GRPC_CPP_PLUGIN grpc_cpp_plugin
                 HINTS /opt/homebrew/bin /usr/local/bin)
    if(Protobuf_FOUND AND gRPC_FOUND AND TINYLAMB_PROTOC_EXECUTABLE AND TINYLAMB_GRPC_CPP_PLUGIN)
        set(_flock_proto_src "${CMAKE_CURRENT_SOURCE_DIR}/cloud/flock/proto/flock.proto")
        set(_flock_proto_gen_dir "${CMAKE_CURRENT_BINARY_DIR}/generated")
        set(_flock_proto_out_dir "${_flock_proto_gen_dir}/cloud/flock/proto")
        file(MAKE_DIRECTORY "${_flock_proto_out_dir}")
        set(_flock_pb_cc "${_flock_proto_out_dir}/flock.pb.cc")
        set(_flock_pb_h "${_flock_proto_out_dir}/flock.pb.h")
        set(_flock_grpc_cc "${_flock_proto_out_dir}/flock.grpc.pb.cc")
        set(_flock_grpc_h "${_flock_proto_out_dir}/flock.grpc.pb.h")
        add_custom_command(
            OUTPUT "${_flock_pb_cc}" "${_flock_pb_h}" "${_flock_grpc_cc}" "${_flock_grpc_h}"
            COMMAND "${TINYLAMB_PROTOC_EXECUTABLE}"
                    "--proto_path=${CMAKE_CURRENT_SOURCE_DIR}"
                    "--cpp_out=${_flock_proto_gen_dir}"
                    "--grpc_out=${_flock_proto_gen_dir}"
                    "--plugin=protoc-gen-grpc=${TINYLAMB_GRPC_CPP_PLUGIN}"
                    "${_flock_proto_src}"
            DEPENDS "${_flock_proto_src}"
            COMMENT "Generating C++ Protobuf and gRPC sources for flock.proto"
            VERBATIM)
        add_library(tinylamb_flock_proto STATIC "${_flock_pb_cc}" "${_flock_grpc_cc}")
        target_compile_features(tinylamb_flock_proto PUBLIC cxx_std_20)
        target_include_directories(tinylamb_flock_proto PUBLIC "${_flock_proto_gen_dir}")
        target_link_libraries(tinylamb_flock_proto PUBLIC gRPC::grpc++ protobuf::libprotobuf)

        add_library(tinylamb_flock_lib STATIC
                    cloud/flock/flock_exchange.cpp
                    cloud/flock/flock_planner.cpp
                    cloud/flock/flock_node.cpp
                    cloud/flock/flock_coordinator.cpp)
        add_library(tinylamb::flock ALIAS tinylamb_flock_lib)
        target_compile_features(tinylamb_flock_lib PUBLIC cxx_std_20)
        tinylamb_apply_options(tinylamb_flock_lib)
        target_include_directories(tinylamb_flock_lib PUBLIC
                                   ${CMAKE_CURRENT_SOURCE_DIR}
                                   "${_flock_proto_gen_dir}")
        target_link_libraries(tinylamb_flock_lib PUBLIC
                              tinylamb_flock_proto
                              tinylamb::sql)

        add_executable(tinylamb_flock_node cloud/flock/flock_node_main.cpp)
        tinylamb_apply_options(tinylamb_flock_node)
        target_link_libraries(tinylamb_flock_node PRIVATE tinylamb::flock)

        add_executable(tinylamb_flock_coord cloud/flock/flock_coord_main.cpp)
        tinylamb_apply_options(tinylamb_flock_coord)
        target_link_libraries(tinylamb_flock_coord PRIVATE tinylamb::flock)

        message(STATUS "Flock C++ gRPC/Protobuf runtime enabled")
    else()
        message(STATUS "Flock C++ gRPC/Protobuf runtime skipped (Protobuf/gRPC not found)")
    endif()
endif()

add_executable(tinylamb_server server/postgres_server_main.cpp)
tinylamb_apply_options(tinylamb_server)
target_link_libraries(tinylamb_server PRIVATE tinylamb::postgres_server)


add_executable(tinylamb_tpcc_benchmark benchmark/tpcc_benchmark.cpp)
tinylamb_apply_options(tinylamb_tpcc_benchmark)
target_link_libraries(tinylamb_tpcc_benchmark PRIVATE tinylamb::tpcc)

add_executable(tinylamb_tpcc_tcp_benchmark EXCLUDE_FROM_ALL benchmark/tpcc_tcp_benchmark.cpp)
tinylamb_apply_options(tinylamb_tpcc_tcp_benchmark)
target_link_libraries(tinylamb_tpcc_tcp_benchmark PRIVATE tinylamb::tpcc)

add_executable(tinylamb_tpcc_three_benchmark EXCLUDE_FROM_ALL
        benchmark/tpcc_tcp_benchmark.cpp benchmark/tpcc_workload.cpp)
tinylamb_apply_options(tinylamb_tpcc_three_benchmark)
target_compile_definitions(tinylamb_tpcc_three_benchmark PRIVATE TINYLAMB_TPCC_EXTERNAL_ONLY=1)
target_link_libraries(tinylamb_tpcc_three_benchmark PRIVATE tinylamb_type tinylamb_common)
option(TINYLAMB_TPCC_MYSQL "Enable MySQL C client for the optional TPC-C TCP benchmark" OFF)
if(TINYLAMB_TPCC_MYSQL)
    find_path(TINYLAMB_MYSQL_INCLUDE_DIR mysql.h PATH_SUFFIXES mysql REQUIRED)
    find_library(TINYLAMB_MYSQL_LIBRARY NAMES mysqlclient libmysqlclient.so.24 REQUIRED)
    target_compile_definitions(tinylamb_tpcc_three_benchmark PRIVATE TINYLAMB_TPCC_MYSQL=1)
    target_include_directories(tinylamb_tpcc_three_benchmark PRIVATE
            ${TINYLAMB_MYSQL_INCLUDE_DIR} ${TINYLAMB_MYSQL_INCLUDE_DIR}/..)
    target_link_libraries(tinylamb_tpcc_three_benchmark PRIVATE ${TINYLAMB_MYSQL_LIBRARY})
endif()

# TPC-H DBGEN is an executable build dependency of the benchmark only.  It is
# deliberately not linked into tinylamb and is not downloaded when building
# the database, server, or unit-test targets.
include(ExternalProject)
set(TINYLAMB_TPCH_DBGEN_COMMIT
    "32f1c1b92d1664dba542e927d23d86ffa57aa253"
    CACHE STRING "Pinned TPC-H DBGEN commit")
option(TINYLAMB_TPCH_DBGEN_WARNINGS "Show warnings from the external TPC-H DBGEN build" OFF)
set(_tpch_dbgen_cc "cc -std=gnu17 -D_DEFAULT_SOURCE")
if(NOT TINYLAMB_TPCH_DBGEN_WARNINGS)
    string(APPEND _tpch_dbgen_cc " -w")
endif()
set(_tpch_dbgen_source_dir "${CMAKE_BINARY_DIR}/_deps/tpch-dbgen-src")
if(NOT WIN32)
    # On CMake < 3.27, UPDATE_DISCONNECTED TRUE skips GIT_TAG changes in
    # existing build trees; only enable UPDATE_DISCONNECTED on CMake >= 3.27.
    set(_tpch_dbgen_update_disconnected FALSE)
    if(CMAKE_VERSION VERSION_GREATER_EQUAL "3.27")
        set(_tpch_dbgen_update_disconnected TRUE)
    endif()
    ExternalProject_Add(tinylamb_tpch_dbgen
        PREFIX "${CMAKE_BINARY_DIR}/_deps/tpch-dbgen"
        GIT_REPOSITORY https://github.com/electrum/tpch-dbgen.git
        GIT_TAG "${TINYLAMB_TPCH_DBGEN_COMMIT}"
        GIT_SHALLOW FALSE
        UPDATE_DISCONNECTED ${_tpch_dbgen_update_disconnected}
        SOURCE_DIR "${_tpch_dbgen_source_dir}"
        CONFIGURE_COMMAND ""
        BUILD_IN_SOURCE TRUE
        BUILD_COMMAND make "CC=${_tpch_dbgen_cc}" dbgen
        INSTALL_COMMAND ""
        EXCLUDE_FROM_ALL TRUE)
endif()

add_executable(tinylamb_tpch_benchmark EXCLUDE_FROM_ALL
        benchmark/tpch_benchmark.cpp)
tinylamb_apply_options(tinylamb_tpch_benchmark)
target_link_libraries(tinylamb_tpch_benchmark PRIVATE tinylamb::sql)
target_compile_definitions(tinylamb_tpch_benchmark PRIVATE
    TINYLAMB_TPCH_DBGEN_EXECUTABLE="${_tpch_dbgen_source_dir}/dbgen"
    TINYLAMB_TPCH_DBGEN_CONFIG="${_tpch_dbgen_source_dir}"
    TINYLAMB_TPCH_DBGEN_COMMIT="${TINYLAMB_TPCH_DBGEN_COMMIT}")
if(NOT WIN32)
    add_dependencies(tinylamb_tpch_benchmark tinylamb_tpch_dbgen)
endif()

add_executable(tinylamb_tpcds_benchmark EXCLUDE_FROM_ALL
        benchmark/tpcds_benchmark.cpp)
tinylamb_apply_options(tinylamb_tpcds_benchmark)
target_link_libraries(tinylamb_tpcds_benchmark PRIVATE tinylamb::sql)

add_executable(tinylamb_tpcds_compare EXCLUDE_FROM_ALL
        benchmark/tpcds_compare.cpp)
tinylamb_apply_options(tinylamb_tpcds_compare)
target_link_libraries(tinylamb_tpcds_compare PRIVATE tinylamb::sql)

add_executable(tinylamb_lean_opt_benchmark EXCLUDE_FROM_ALL
        benchmark/lean_opt_benchmark.cpp)
tinylamb_apply_options(tinylamb_lean_opt_benchmark)
target_link_libraries(tinylamb_lean_opt_benchmark PRIVATE tinylamb::sql)

# Full-text search ingest/size/query experiment (docs/FulltextSearch.md).
add_executable(tinylamb_fts_benchmark EXCLUDE_FROM_ALL
        benchmark/fts_benchmark.cpp)
tinylamb_apply_options(tinylamb_fts_benchmark)
target_link_libraries(tinylamb_fts_benchmark PRIVATE tinylamb::sql)

# Isolated bounded-SPSC aggregate pipeline experiment; not an executor path.
add_executable(tinylamb_spsc_aggregation_benchmark EXCLUDE_FROM_ALL
        benchmark/spsc_aggregation_benchmark.cpp)
tinylamb_apply_options(tinylamb_spsc_aggregation_benchmark)
target_link_libraries(tinylamb_spsc_aggregation_benchmark PRIVATE
        tinylamb::common Threads::Threads)

add_executable(tinylamb_pg_read_benchmark
        benchmark/pg_read_benchmark.cpp)
tinylamb_apply_options(tinylamb_pg_read_benchmark)
target_link_libraries(tinylamb_pg_read_benchmark PRIVATE tinylamb::common
        Threads::Threads)

add_executable(tinylamb_expression_jit_benchmark EXCLUDE_FROM_ALL
        benchmark/expression_jit_benchmark.cpp)
tinylamb_apply_options(tinylamb_expression_jit_benchmark)
target_link_libraries(tinylamb_expression_jit_benchmark PRIVATE tinylamb::core)

add_executable(tinylamb_ooc_baseline_measure EXCLUDE_FROM_ALL
        benchmark/ooc_baseline_measure.cpp)
tinylamb_apply_options(tinylamb_ooc_baseline_measure)
target_link_libraries(tinylamb_ooc_baseline_measure PRIVATE tinylamb::sql)

add_executable(plan_quality_fuzz EXCLUDE_FROM_ALL
        plan/plan_quality_fuzz_main.cpp plan/plan_quality_fuzzer.cpp)
tinylamb_apply_options(plan_quality_fuzz)
target_link_libraries(plan_quality_fuzz PRIVATE tinylamb::core)

# One-session-per-process driver of the OOC session fuzzer (crash / hang
# capture, trace minimization); scripts/ooc_fuzz.py runs campaigns of it.
add_executable(sql_ooc_fuzz EXCLUDE_FROM_ALL query/sql_ooc_fuzz_main.cpp)
tinylamb_apply_options(sql_ooc_fuzz)
target_link_libraries(sql_ooc_fuzz PRIVATE tinylamb::sql)

# Maintenance tool for refreshing stale committed session-fuzzer traces after
# intentional MVCC semantic changes. Kept out of the default build.
add_executable(sql_session_regression_refresh EXCLUDE_FROM_ALL
        tools/sql_session_regression_refresh.cpp)
tinylamb_apply_options(sql_session_regression_refresh)
target_link_libraries(sql_session_regression_refresh PRIVATE tinylamb::sql)

########################################
## Bench
########################################


########################################
## Testing
########################################
include(CTest)
if(BUILD_TESTING)
    enable_testing()
    # Require an exact match to the pinned version so neither an older system
    # GTest (e.g. 1.14, whose gtest-printers.h breaks clang 21) nor an
    # unintended newer system version bypasses the SHA256-pinned FetchContent.
    find_package(GTest ${TINYLAMB_GOOGLETEST_VERSION} EXACT QUIET)
    if(NOT GTest_FOUND)
        include(FetchContent)
        FetchContent_Declare(
                googletest
                URL https://github.com/google/googletest/archive/refs/tags/v${TINYLAMB_GOOGLETEST_VERSION}.zip
                URL_HASH SHA256=${TINYLAMB_GOOGLETEST_SHA256}
        )

# Keep the dependency focused on the test library used here.
        set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
        set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
        set(INSTALL_GMOCK OFF CACHE BOOL "" FORCE)
        set(gtest_build_tests OFF CACHE BOOL "" FORCE)
        if(WIN32)
            set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
        endif()

        FetchContent_MakeAvailable(googletest)
    endif()
    include(GoogleTest)

    # An archive can satisfy an unresolved libstdc++ symbol such as
    # std::string::reserve by extracting an unrelated SQL fuzzer object. That
    # pulls the whole engine into even decoder_test. Let the runtime supplied
    # by this toolchain satisfy those references before the project archives.
    set(tinylamb_gtest_main GTest::gtest_main)
    string(TOUPPER "${CMAKE_BUILD_TYPE}" tinylamb_build_type_upper)
    set(tinylamb_test_link_flags
        "${CMAKE_CXX_FLAGS} ${CMAKE_CXX_FLAGS_${tinylamb_build_type_upper}} ${CMAKE_EXE_LINKER_FLAGS} ${CMAKE_EXE_LINKER_FLAGS_${tinylamb_build_type_upper}}")
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux" AND
       "stdc++" IN_LIST CMAKE_CXX_IMPLICIT_LINK_LIBRARIES AND
       NOT CMAKE_CONFIGURATION_TYPES AND NOT tinylamb_test_link_flags MATCHES "-static")
        list(APPEND tinylamb_gtest_main stdc++)
    endif()

    # Link the registration object into each test executable so its GTest
    # environment is installed even when no symbols in the TU are referenced.
    add_library(tinylamb_test_workspace OBJECT database/test_workspace_cleanup_env.cpp)
    tinylamb_apply_options(tinylamb_test_workspace)
    target_include_directories(tinylamb_test_workspace PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
    target_link_libraries(tinylamb_test_workspace PRIVATE GTest::gtest)

    set(TINYLAMB_GTEST_DISCOVERY_TIMEOUT 300 CACHE STRING
        "Timeout in seconds for gtest_discover_tests")

    function(add_simple_test file_path)
        # All unit tests must run within 60 seconds; reject longer waits via
        # CTest's per-test TIMEOUT property.
        cmake_parse_arguments(SIMPLE_TEST "" "TARGET" "LIBS;SOURCES" ${ARGN})
        if(SIMPLE_TEST_TARGET)
            set(target_name ${SIMPLE_TEST_TARGET})
        else()
            get_filename_component(filename ${file_path} NAME)
            get_filename_component(target_name ${filename} NAME_WE)
        endif()
        # Positional sources (without a SOURCES: keyword) land in
        # UNPARSED_ARGUMENTS; pass them through so a new test's source is
        # never silently dropped (which shows up only as a link error).
        add_executable(${target_name} ${file_path} ${SIMPLE_TEST_SOURCES}
                ${SIMPLE_TEST_UNPARSED_ARGUMENTS})
        tinylamb_apply_options(${target_name})
        if(SIMPLE_TEST_LIBS)
            set(_test_libs ${SIMPLE_TEST_LIBS})
        else()
            set(_test_libs tinylamb::sql)
        endif()
        target_link_libraries(${target_name}
                PRIVATE
                tinylamb_test_workspace
                ${tinylamb_gtest_main}
                ${_test_libs}
                tinylamb::test_util
        )
        if(TINYLAMB_ENABLE_TSAN)
# Preserve the existing race-only TSan configuration. The original
# exemption referred to the retired PagePool; it is not evidence
# that current lock-order reports are false positives. A separate
# detector-enabled audit is required before claiming lock-order
# die_after_fork=0 permits gtest death-test children; detect_deadlocks is
# toggled independently below based on TINYLAMB_TSAN_DETECT_DEADLOCKS.
            if(TINYLAMB_TSAN_DETECT_DEADLOCKS)
                # Lock-order (ABBA) inversions are only visible to TSan's
                # deadlock detector; see docs/lock_order.md.
                set(_test_env "TSAN_OPTIONS=detect_deadlocks=1 die_after_fork=0")
            else()
                set(_test_env "TSAN_OPTIONS=detect_deadlocks=0 die_after_fork=0")
            endif()
        else()
            set(_test_env "")
        endif()
# Always replay the committed oracle regression files; without the
# directory the guard test silently skips (see AGENTS.md fuzzing workflow).
        list(APPEND _test_env
             "TINYLAMB_ORACLE_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/oracle_regressions")
        list(APPEND _test_env
             "TINYLAMB_SESSION_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/session_regressions")
        list(APPEND _test_env
             "TINYLAMB_AGGREGATE_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/aggregate_regressions")
        list(APPEND _test_env
             "TINYLAMB_JOIN_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/join_regressions")
        list(APPEND _test_env
             "TINYLAMB_GRIFFIN_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/griffin_regressions"
             "TINYLAMB_PLANCACHE_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/plancache_regressions")
        list(APPEND _test_env
             "TINYLAMB_OOC_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/ooc_regressions")
        list(APPEND _test_env
             "TINYLAMB_EXPR_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/expr_regressions")
        list(APPEND _test_env
             "TINYLAMB_EXPR_FUZZ_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/expression/testdata/expression_fuzzer_regressions")
# Test listing runs right after each link. The 5 s default is too
# tight under a fully parallel build, and on macOS the first launch of
# a freshly linked (LLVM-sized) binary also waits for the system's
# executable scan.
        set(_discovery_mode "")
        if(CMAKE_CROSSCOMPILING)
            set(_discovery_mode DISCOVERY_MODE PRE_TEST)
        endif()
        gtest_discover_tests(${target_name}
                             ${_discovery_mode}
                             DISCOVERY_TIMEOUT ${TINYLAMB_GTEST_DISCOVERY_TIMEOUT}
                             PROPERTIES
                             ENVIRONMENT "${_test_env}"
                             TIMEOUT 60)
    endfunction()

    function(add_scale_test file_path)
        cmake_parse_arguments(SCALE_TEST "" "TARGET;LIGHTWEIGHT_FILTER" "LIBS;SOURCES" ${ARGN})
        if(SCALE_TEST_TARGET)
            set(target_name ${SCALE_TEST_TARGET})
        else()
            get_filename_component(filename ${file_path} NAME)
            get_filename_component(target_name ${filename} NAME_WE)
        endif()
        add_executable(${target_name} ${file_path} ${SCALE_TEST_SOURCES}
                ${SCALE_TEST_UNPARSED_ARGUMENTS})
        tinylamb_apply_options(${target_name})
        if(SCALE_TEST_LIBS)
            set(_test_libs ${SCALE_TEST_LIBS})
        else()
            set(_test_libs tinylamb::sql)
        endif()
        target_link_libraries(${target_name}
                PRIVATE
                tinylamb_test_workspace
                ${tinylamb_gtest_main}
                ${_test_libs}
                tinylamb::test_util
        )
        # Same test environment as add_simple_test (race-only TSan config +
        # oracle regression dirs); only the timeout/label differ. Scale tests
        # run opt-in via `ctest -L scale` and are excluded from default runs.
        if(TINYLAMB_ENABLE_TSAN)
            if(TINYLAMB_TSAN_DETECT_DEADLOCKS)
                set(_scale_test_env "TSAN_OPTIONS=detect_deadlocks=1 die_after_fork=0")
            else()
                set(_scale_test_env "TSAN_OPTIONS=detect_deadlocks=0 die_after_fork=0")
            endif()
        else()
            set(_scale_test_env "")
        endif()
        list(APPEND _scale_test_env
             "TINYLAMB_ORACLE_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/oracle_regressions")
        list(APPEND _scale_test_env
             "TINYLAMB_SESSION_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/session_regressions")
        list(APPEND _scale_test_env
             "TINYLAMB_AGGREGATE_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/aggregate_regressions")
        list(APPEND _scale_test_env
             "TINYLAMB_JOIN_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/join_regressions")
        list(APPEND _scale_test_env
             "TINYLAMB_GRIFFIN_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/griffin_regressions"
             "TINYLAMB_PLANCACHE_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/plancache_regressions")
        list(APPEND _scale_test_env
             "TINYLAMB_OOC_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/ooc_regressions")
        list(APPEND _scale_test_env
             "TINYLAMB_EXPR_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/query/testdata/expr_regressions")
        list(APPEND _scale_test_env
             "TINYLAMB_EXPR_FUZZ_REGRESSION_DIR=${CMAKE_SOURCE_DIR}/expression/testdata/expression_fuzzer_regressions")
        set(_discovery_mode "")
        if(CMAKE_CROSSCOMPILING)
            set(_discovery_mode DISCOVERY_MODE PRE_TEST)
        endif()
        if(SCALE_TEST_LIGHTWEIGHT_FILTER)
            gtest_discover_tests(${target_name}
                                 ${_discovery_mode}
                                 DISCOVERY_TIMEOUT ${TINYLAMB_GTEST_DISCOVERY_TIMEOUT}
                                 TEST_FILTER "${SCALE_TEST_LIGHTWEIGHT_FILTER}"
                                 PROPERTIES
                                 TIMEOUT 60
                                 ENVIRONMENT "${_scale_test_env}")
            gtest_discover_tests(${target_name}
                                 ${_discovery_mode}
                                 DISCOVERY_TIMEOUT ${TINYLAMB_GTEST_DISCOVERY_TIMEOUT}
                                 TEST_FILTER "-${SCALE_TEST_LIGHTWEIGHT_FILTER}"
                                 PROPERTIES
                                 LABELS "scale"
                                 TIMEOUT 600
                                 ENVIRONMENT "${_scale_test_env}")
        else()
            gtest_discover_tests(${target_name}
                                 ${_discovery_mode}
                                 DISCOVERY_TIMEOUT ${TINYLAMB_GTEST_DISCOVERY_TIMEOUT}
                                 PROPERTIES
                                 LABELS "scale"
                                 TIMEOUT 600
                                 ENVIRONMENT "${_scale_test_env}")
        endif()
    endfunction()

add_simple_test(common/log_message_test.cpp)
add_simple_test(common/memory_budget_test.cpp)
add_simple_test(common/query_grant_test.cpp)
add_simple_test(common/crc32c_test.cpp)
add_simple_test(common/platform/platform_test.cpp)
add_simple_test(common/platform/range_selection_test.cpp)
add_simple_test(common/decoder_test.cpp)
add_simple_test(common/serdes_test.cpp)
add_simple_test(common/status_or_test.cpp)
add_simple_test(common/string_util_test.cpp)
add_simple_test(common/binary_fuse_filter_test.cpp)
add_simple_test(common/grafite_filter_test.cpp)
add_simple_test(common/dynamic_flat_filter_test.cpp)
add_simple_test(common/memento_filter_test.cpp)
add_simple_test(common/sieve_cache_test.cpp)
add_simple_test(common/kll_sketch_test.cpp)
add_simple_test(common/ultraloglog_test.cpp)
add_simple_test(common/sublime_sketch_test.cpp)
add_simple_test(common/fulltext_analyzer_test.cpp)
add_simple_test(recovery/log_record_batch_test.cpp)
add_simple_test(common/runtime_filter_test.cpp)
add_simple_test(common/parallel_work_test.cpp)
add_simple_test(common/fused_csv_parser_test.cpp)
add_simple_test(type/value_test.cpp)
add_simple_test(type/numeric_test.cpp)
add_simple_test(type/collation_test.cpp)
add_simple_test(type/row_test.cpp)
add_simple_test(type/constraint_test.cpp)
add_simple_test(type/column_test.cpp)
add_simple_test(type/schema_test.cpp)
add_simple_test(page/page_manager_test.cpp)
add_simple_test(page/predictive_translation_test.cpp)
add_simple_test(page/page_lsm_store_test.cpp)
# These tests supply global allocation operators to count or fail allocations.
# Keep TSan instrumentation and its C runtime, which intercepts malloc/free.
if(TINYLAMB_ENABLE_TSAN AND CMAKE_CXX_COMPILER_ID STREQUAL "Clang" AND
   CMAKE_SYSTEM_NAME STREQUAL "Linux")
    foreach(target decoder_test string_util_test page_lsm_store_test)
        target_link_options(${target} PRIVATE -fno-sanitize-link-c++-runtime)
    endforeach()
endif()
add_simple_test(recovery/logger_test.cpp)
add_simple_test(recovery/logger_segment_test.cpp)
add_simple_test(recovery/recovery_manager_test.cpp)
add_simple_test(recovery/checkpoint_manager_test.cpp)
add_simple_test(index/lsm_index_test.cpp)
add_simple_test(index/diva_range_filter_test.cpp)
add_simple_test(table/table_test.cpp)
add_simple_test(table/index_test.cpp)
add_simple_test(table/full_scan_iterator_test.cpp)
add_simple_test(table/full_scan_mvcc_fastpath_test.cpp)
add_simple_test(index/index_scan_iterator_test.cpp)
add_simple_test(transaction/transaction_test.cpp)
add_simple_test(expression/expression_test.cpp)
add_simple_test(expression/in_expression_test.cpp)
add_simple_test(expression/differential_test.cpp)
add_simple_test(expression/rewrite_test.cpp)
add_simple_test(expression/bytecode_test.cpp)
add_simple_test(expression/jit_test.cpp)
add_simple_test(expression/pax_jit_test.cpp)
add_simple_test(expression/parameter_slot_test.cpp)
# Issue #33: expression_fuzzer differential replay corpus (see
# expression/expression_fuzzer.hpp; its regression directory is included
# in the test environment configured earlier in this file).
add_simple_test(expression/expression_fuzzer_test.cpp
        SOURCES expression/expression_fuzzer.cpp)
add_simple_test(executor/executor_test_part1.cpp
        TARGET executor_test
        SOURCES
        executor/executor_test_part2.cpp
        executor/executor_test_part3.cpp
        executor/executor_test_part4.cpp
        executor/executor_test_part5.cpp)
add_simple_test(executor/parallel_index_scan_test.cpp)
add_simple_test(executor/relational_regression_test_part1.cpp
        TARGET relational_regression_test
        SOURCES
        executor/relational_regression_test_part2.cpp
        executor/relational_regression_test_part3.cpp
        executor/relational_regression_test_part4.cpp
        executor/relational_regression_test_part5.cpp
        executor/relational_regression_test_part6.cpp
        executor/relational_regression_test_part7.cpp
        executor/relational_regression_test_part8.cpp
        executor/relational_regression_test_part9.cpp
        executor/relational_regression_test_part10.cpp
        executor/relational_regression_test_part11.cpp
        executor/relational_regression_test_part12.cpp)
add_simple_test(common/sorted_distinct_runs_test.cpp)
add_simple_test(executor/data_chunk_test.cpp)
add_simple_test(executor/columnar_tlcs_fast_path_test.cpp)
add_simple_test(executor/zippy_topk_agg_test.cpp)
add_simple_test(executor/polar_adaptive_router_test.cpp)
add_simple_test(executor/distinct_test.cpp)
add_simple_test(executor/sort_collation_test.cpp)
add_simple_test(executor/sort_shape_executor_test.cpp)
add_simple_test(executor/grouped_aggregate_test.cpp)
add_simple_test(executor/window_spill_test.cpp)
add_simple_test(executor/window_coeval_test.cpp)
add_simple_test(executor/detail/flat_int_key_map_test.cpp)
add_simple_test(executor/detail/columnar_table_test.cpp)
add_simple_test(executor/detail/work_table_index_test.cpp)
add_simple_test(executor/detail/scan_filter_test.cpp)
add_simple_test(executor/detail/planning_heuristics_test.cpp)
add_simple_test(executor/detail/typed_stream_aggregate_test.cpp)
add_simple_test(executor/detail/fused_grouped_join_test.cpp)
add_simple_test(executor/detail/analytics_factorized_join_test.cpp)
add_simple_test(executor/linear_chained_hash_table_test.cpp)
add_simple_test(executor/factorized_ftree_test.cpp)
add_simple_test(executor/vectorized_chunk_compactor_test.cpp)
add_simple_test(executor/detail/execution_strategies_test.cpp)
add_simple_test(executor/merge_append_test.cpp)
add_simple_test(expression/function_call_test.cpp)
add_simple_test(expression/json_text_test.cpp)
add_simple_test(query/join_reduction_test.cpp)
add_simple_test(query/select_rewrites_test.cpp)
add_simple_test(table/pax_chunk/pax_chunk_codecs_test.cpp)
add_simple_test(table/pax_chunk/fsst_like_test.cpp)
add_simple_test(table/fragment/fragment_test.cpp)
add_simple_test(table/memtable/memtable_sync_test.cpp)
add_simple_test(table/sorted_run/sorted_run_test.cpp)
add_simple_test(table/workload/workload_test.cpp)
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang|AppleClang")
    target_compile_options(pax_chunk_codecs_test PRIVATE ${_pax_compile_opts})
endif()
add_simple_test(table/fuzz/pax_storage_fuzzer_test.cpp)
target_sources(pax_storage_fuzzer_test PRIVATE
        table/fuzz/row_codec_fuzzer.cpp
        table/fuzz/memcmp_fuzzer.cpp
        table/fuzz/pax_mutate_fuzzer.cpp
        table/fuzz/lsm_merge_fuzzer.cpp
        table/fuzz/memtable_model_fuzzer.cpp
        table/fuzz/schema_fuzzer.cpp
        table/fuzz/chunk_footer_fuzzer.cpp
        table/fuzz/region_scheme_fuzzer.cpp
        table/fuzz/nullmap_varchar_fuzzer.cpp
        table/fuzz/footer_sections_fuzzer.cpp
        table/fuzz/encode_agree_fuzzer.cpp)
target_compile_definitions(pax_storage_fuzzer_test PRIVATE TINYLAMB_FUZZ_NO_MAIN_SYMBOL=1)
target_compile_options(pax_storage_fuzzer_test PRIVATE -UNDEBUG)
add_simple_test(executor/spill_file_test.cpp)
add_simple_test(executor/query_memory_test.cpp)
add_simple_test(database/catalog_test.cpp)
add_simple_test(plan/plan_test.cpp)
add_simple_test(type/column_name_test.cpp)
add_simple_test(plan/optimizer_test_part1.cpp
        TARGET optimizer_test
        SOURCES
        plan/optimizer_test_part2.cpp
        plan/optimizer_test_part3.cpp)
add_simple_test(plan/cascades_test_part1.cpp
        TARGET cascades_test
        SOURCES
        plan/cascades_test_part2.cpp
        plan/cascades_test_part3.cpp
        plan/cascades_test_part4.cpp)
add_simple_test(plan/collation_property_test.cpp)
add_simple_test(plan/sort_shape_test.cpp)
add_simple_test(plan/aggregate_shape_test.cpp)
add_simple_test(plan/window_shape_test.cpp)
add_simple_test(plan/phase0_contract_test.cpp)
add_simple_test(plan/decision_trace_test.cpp)
add_simple_test(executor/detail/runtime_filter_cost_model_test.cpp)
add_simple_test(plan/plan_quality_fuzzer_test.cpp SOURCES plan/plan_quality_fuzzer.cpp)
add_simple_test(plan/rpt_transfer_pass_test.cpp)
add_simple_test(executor/rpt_dynamic_execution_test.cpp)
add_simple_test(plan/full_scan_plan_test.cpp)
add_simple_test(plan/late_materialization_join_plan_test.cpp)
add_simple_test(plan/plan_memo_oracle_test.cpp)
add_simple_test(table/table_statistics_test.cpp)
add_simple_test(table/fastlanes_bitpack_test.cpp)
add_simple_test(table/alp_compression_test.cpp)
add_simple_test(table/fastlanes_for_test.cpp)
add_simple_test(table/fastlanes_delta_test.cpp)
add_simple_test(table/fastlanes_rle_test.cpp)
add_simple_test(table/onpair16_compression_test.cpp)
if(TINYLAMB_HAS_ZSTD)
    target_compile_definitions(onpair16_compression_test PRIVATE TINYLAMB_HAS_ZSTD=1)
    target_include_directories(onpair16_compression_test PRIVATE "${TINYLAMB_ZSTD_INCLUDE_DIR}")
    target_link_libraries(onpair16_compression_test PRIVATE "${TINYLAMB_ZSTD_LIBRARY}")
endif()
if(TINYLAMB_ZSTD_LIBRARY AND TINYLAMB_ZSTD_INCLUDE_DIR)
    target_compile_definitions(alp_compression_test PRIVATE TINYLAMB_HAS_ZSTD=1)
    target_include_directories(alp_compression_test PRIVATE "${TINYLAMB_ZSTD_INCLUDE_DIR}")
    target_link_libraries(alp_compression_test PRIVATE "${TINYLAMB_ZSTD_LIBRARY}")
endif()
add_simple_test(table/tlcs_compression_test.cpp)
add_simple_test(table/tlcs_file_test.cpp)
add_simple_test(query/query_test_part1.cpp
        TARGET query_test
        SOURCES
        query/query_test_part2.cpp
        query/query_test_part3.cpp)
add_simple_test(query/date_array_and_compare_test.cpp)
add_simple_test(query/late_materialization_sql_test.cpp)
add_simple_test(query/sql_clustered_order_test.cpp)
add_simple_test(query/sql_collation_test.cpp)
add_simple_test(query/table_sample_test.cpp)
add_simple_test(query/googlesql_frontend_test.cpp)
add_simple_test(query/googlesql_ast_test.cpp)
add_simple_test(query/sql_template_test.cpp)
add_simple_test(query/sql_overfit_guard_test.cpp)
add_simple_test(query/sql_engine_tpcc_test.cpp)
add_simple_test(query/sql_engine_tpch_test.cpp)
add_simple_test(query/googlesql_compliance_test.cpp)
add_simple_test(query/sql_oracle_fuzzer_test.cpp)
add_simple_test(query/sql_join_fuzzer_test.cpp)
add_simple_test(query/sql_aggregate_fuzzer_test.cpp)
add_simple_test(query/sql_plan_cache_fuzzer_test.cpp)
add_simple_test(query/sql_session_fuzzer_test.cpp)
# Changing the corpus regenerates the parameter list and reruns gtest discovery.
set(_ooc_corpus "${CMAKE_CURRENT_SOURCE_DIR}/query/testdata/ooc_regressions")
file(GLOB _ooc_files CONFIGURE_DEPENDS RELATIVE "${_ooc_corpus}" "${_ooc_corpus}/*.test")
if(NOT _ooc_files)
    message(FATAL_ERROR "No committed OOC regressions in ${_ooc_corpus}")
endif()
string(JOIN "\",\n    \"" _ooc_file_literals ${_ooc_files})
file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/generated/ooc_regression_files.hpp"
     CONTENT "constexpr char kOocCorpus[] = \"${_ooc_corpus}\";\nconstexpr const char* kOocRegressionFiles[] = {\n    \"${_ooc_file_literals}\"};\n")
add_simple_test(query/sql_ooc_fuzzer_test.cpp)
target_include_directories(sql_ooc_fuzzer_test PRIVATE "${CMAKE_CURRENT_BINARY_DIR}/generated")

configure_file(cmake/ooc_test_scheduling.cmake ooc_test_scheduling.cmake COPYONLY)
set_property(DIRECTORY APPEND PROPERTY TEST_INCLUDE_FILES
             "${CMAKE_CURRENT_BINARY_DIR}/ooc_test_scheduling.cmake")
add_simple_test(query/expr_oracle_fuzzer_test.cpp)
add_simple_test(query/sql_diff_oracle_fuzzer_test.cpp)
add_simple_test(query/griffin_fuzzer_test.cpp)
add_simple_test(expression/expr_simplify_oracle_test.cpp)
target_sources(googlesql_compliance_test PRIVATE
        query/googlesql_compliance_file.cpp)
target_compile_definitions(googlesql_compliance_test PRIVATE
        TINYLAMB_GOOGLESQL_COMPLIANCE_DIR="${CMAKE_SOURCE_DIR}/query/testdata/googlesql_compliance")
if(TINYLAMB_ENABLE_GOOGLESQL)
    target_compile_definitions(googlesql_compliance_test PRIVATE
            TINYLAMB_GOOGLESQL_COMPLIANCE_RUN=1)
endif()
add_simple_test(server/postgres_protocol_test.cpp LIBS tinylamb::postgres_server)
add_simple_test(server/postgres_server_test.cpp LIBS tinylamb::postgres_server)
add_simple_test(benchmark/tpcc_workload_test.cpp LIBS tinylamb::tpcc)

# Coverage-focused tests.
add_simple_test(executor/relational_extra_test.cpp)
add_simple_test(benchmark/tpcc_workload_extra_test.cpp LIBS tinylamb::tpcc)
add_simple_test(server/postgres_server_extra_test.cpp LIBS tinylamb::postgres_server)
add_simple_test(server/postgres_server_main_test.cpp LIBS tinylamb::postgres_server)
add_dependencies(postgres_server_main_test tinylamb_server)
add_simple_test(table/table_statistics_extra_test.cpp)
add_simple_test(query/sql_extra_test.cpp)
add_simple_test(query/sql_audit_regression_test.cpp)
add_simple_test(query/pipeline_p3a_sql_test.cpp)
add_simple_test(query/sql_bugfix_regression_test.cpp)
add_simple_test(query/analytical_features_test.cpp)
add_simple_test(query/foreign_key_test.cpp)
add_simple_test(query/merge_test.cpp)
add_simple_test(query/alter_table_test.cpp)
add_simple_test(query/fulltext_search_test.cpp)
add_simple_test(query/matview_test.cpp)
add_simple_test(query/sibling_aggregate_fusion_test.cpp)
add_simple_test(query/next_rule_b_test.cpp)
add_simple_test(query/next_rule_d_test.cpp)
add_simple_test(type/value_extra_test.cpp)
add_simple_test(type/row_schema_extra_test.cpp)
add_simple_test(common/util_extra_test.cpp)
add_simple_test(plan/plan_extra_test.cpp)
add_simple_test(executor/executor_extra_test.cpp)
add_simple_test(database/database_extra_test.cpp)
add_simple_test(database/out_of_line_storage_test.cpp)
add_simple_test(database/vector_test.cpp)
add_simple_test(transaction/transaction_extra_test.cpp)
add_simple_test(transaction/index_key_history_test.cpp)
add_simple_test(query/sql_function_coverage_test.cpp)
add_simple_test(query/sql_function_edge_test.cpp)
add_simple_test(query/sql_expression_matrix_test.cpp)
add_simple_test(query/sql_statement_sweep_test.cpp)
add_simple_test(query/sql_plan_and_cast_sweep_test.cpp)
add_simple_test(query/plan_cache_unit_test.cpp)
add_simple_test(expression/proto_json_helpers_test.cpp)
add_simple_test(query/sql_window_agg_coverage_test.cpp
        SOURCES query/sql_window_agg_coverage_test_part2.cpp)
add_simple_test(query/sql_engine_coverage_test.cpp)
add_simple_test(query/sql_grouping_sets_test.cpp)
add_simple_test(executor/executor_feature_test_part1.cpp
        TARGET executor_feature_test
        SOURCES
        executor/executor_feature_test_part2.cpp)
add_simple_test(executor/band_join_test.cpp)
add_simple_test(executor/dynamic_filter_join_test.cpp)
add_simple_test(executor/fast_compose_token_hash_test.cpp)
add_simple_test(executor/hash_semi_reduction_test.cpp)
add_simple_test(executor/parachute_filter_test.cpp)
add_simple_test(executor/generalized_unnest_test.cpp)
add_simple_test(executor/split_join_test.cpp)
add_simple_test(executor/multi_index_covering_scan_test.cpp)

add_simple_test(executor/zigzag_join_test.cpp)
add_simple_test(executor/late_materialization_join_test.cpp)
add_simple_test(plan/cascades_rules_coverage_test.cpp)
add_simple_test(type/interval_test.cpp)
add_simple_test(transaction/transaction_coverage_test.cpp)
add_simple_test(expression/expr_extra_test.cpp)
add_simple_test(expression/function_call_ast_sweep_test.cpp)
add_simple_test(expression/function_call_ast_edges_test.cpp)
add_simple_test(expression/function_call_ast_deep_sweep_test.cpp)
add_simple_test(expression/expression_coverage_test.cpp)
add_simple_test(executor/expression_eval_coverage_test.cpp)
add_simple_test(executor/expression_eval_function_sweep_test.cpp)
add_simple_test(executor/explain_subquery_coverage_test.cpp)
add_simple_test(executor/parallel_exec_coverage_test.cpp)
add_simple_test(executor/executor_ops_extra_test.cpp)
add_simple_test(query/sql_frontend_coverage_test.cpp)
add_simple_test(query/sql_engine_extra_test.cpp)
add_simple_test(plan/cascades_coverage_test.cpp)
add_simple_test(plan/cascades_predicate_coverage_test.cpp)
add_simple_test(executor/executor_coverage_test.cpp)
add_simple_test(executor/executor_direct_coverage_test.cpp)
add_simple_test(executor/executor_relational_direct_test.cpp)
add_simple_test(executor/detail/detail_direct_coverage_test.cpp)
add_simple_test(executor/detail/detail_direct_coverage_part2_test.cpp)
add_simple_test(executor/detail/detail_direct_coverage_part3_test.cpp)
add_simple_test(executor/detail/detail_direct_coverage_part4_test.cpp)
add_simple_test(executor/detail/detail_direct_coverage_part5_test.cpp)
add_simple_test(query/sql_feature_coverage_test.cpp)
add_simple_test(query/query_direct_coverage_test.cpp)
add_simple_test(query/tpcds_query_test_part1.cpp
        TARGET tpcds_query_test
        SOURCES
        query/tpcds_query_test_part2.cpp)
add_simple_test(query/sql_scalar_coverage_test.cpp)
add_simple_test(query/sql_interval_coverage_test.cpp)
add_simple_test(query/sql_parser_feature_coverage_test.cpp)
add_simple_test(query/sql_relational_eval_coverage_test.cpp)
add_simple_test(common/regex_guard_test.cpp)
add_simple_test(expression/proto_text_sweep_test.cpp)
add_simple_test(query/sql_explain_format_coverage_test.cpp)
add_simple_test(query/sql_subquery_shapes_coverage_test.cpp)
add_simple_test(query/sql_cast_matrix_coverage_test.cpp)
add_simple_test(query/sql_dml_paths_coverage_test.cpp)
add_simple_test(query/sql_ast_function_sweep_test.cpp)
add_simple_test(cli_main_test.cpp)
add_dependencies(cli_main_test tinylamb)
add_simple_test(common/spill/spill_store_test.cpp)
add_simple_test(type/row_block_codec_test.cpp)
if(TARGET tinylamb::flock)
    add_simple_test(cloud/flock/flock_cpp_test.cpp LIBS tinylamb::flock)
endif()
add_simple_test(executor/detail/ooc/ooc_primitives_test.cpp)
add_simple_test(executor/detail/ooc/crocsort_merge_test.cpp)
add_simple_test(executor/detail/ooc/join_memory_planner_test.cpp)
add_simple_test(executor/detail/pipeline/pipeline_p3a_test.cpp
        SOURCES executor/detail/pipeline/pipeline_p3a_test_part2.cpp)
add_simple_test(executor/detail/pipeline/pipeline_p3b_test.cpp
        SOURCES executor/detail/pipeline/pipeline_p3b_test_part2.cpp)
add_scale_test(common/ooc_scale_baseline_test.cpp
        LIGHTWEIGHT_FILTER "OocScaleBaselineTest.ReportsBaselineStructureFootprintsAndPressure:OocScaleBaselineTest.SmallMemoryCapAdmitsValidBudgetQueries")

add_executable(rule_fuzzer plan/rule_fuzzer.cpp)
tinylamb_apply_options(rule_fuzzer)
target_link_libraries(rule_fuzzer
        PRIVATE
        tinylamb::sql
        tinylamb::test_util
        Threads::Threads
)

endif()

########################################
## Fuzzing
########################################
if(TINYLAMB_ENABLE_FUZZ)
# -fsanitize=fuzzer is the clang libFuzzer driver; GCC has no fuzzer
# sanitizer nor the runtime, and no PC-guard coverage instrumentation to
# feed it. Fuzz targets are clang-only by design (see fuzzer-nightly.yml
# which pins CC=clang); fail at configure time with this explanation
# instead of dozens of cryptic compile errors across every fuzzer target.
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        message(FATAL_ERROR
                "TINYLAMB_ENABLE_FUZZ requires clang (libFuzzer is clang-only); "
                "reconfigure with -DCMAKE_CXX_COMPILER=clang++ or turn the "
                "option off. The deterministic *_fuzzer_test replay suites "
                "still build and run under GCC.")
    endif()
function(add_fuzzer_test file_path)
    set(fuzzer_option "-fsanitize=fuzzer,undefined,bounds")
# When the global sanitizer interface lib is active the linked static
# libraries are ASAN-instrumented, so the link line must load the ASAN
# runtime too.
    if(TINYLAMB_ENABLE_SANITIZERS)
        set(fuzzer_option "${fuzzer_option},address")
    endif()
    get_filename_component(filename ${file_path} NAME)
    string(REPLACE ".cpp" "" target_name ${filename})
    add_executable(${target_name} ${file_path})
# -UNDEBUG keeps the harness assertions alive: several fuzzers encode
# commits and oracle checks inside assert(), and RelWithDebInfo's global
# -DNDEBUG would silently strip them out.
    target_compile_options(${target_name} PRIVATE -g ${fuzzer_option}
            -fno-sanitize-recover=undefined,bounds -UNDEBUG)
    target_link_options(${target_name} PRIVATE ${fuzzer_option})
# Optional extra libraries come first so a layer that links tinylamb::core
# itself (e.g. tinylamb::sql) does not shadow the default.
    target_link_libraries(${target_name} PRIVATE ${ARGN} tinylamb::core)
endfunction()

add_fuzzer_test(recovery/logger_fuzzer.cpp)
add_fuzzer_test(recovery/recovery_checkpoint_fuzzer.cpp)
add_fuzzer_test(transaction/mvcc_fuzzer.cpp)
add_fuzzer_test(index/lsm_index_fuzzer.cpp)
add_fuzzer_test(type/value_fuzzer.cpp)
add_fuzzer_test(type/date_interval_fuzzer.cpp)
add_fuzzer_test(type/collation_sort_codec_fuzzer.cpp)
add_fuzzer_test(table/table_fuzzer.cpp)
add_fuzzer_test(table/fuzz/row_codec_fuzzer.cpp)
add_fuzzer_test(table/fuzz/memcmp_fuzzer.cpp)
add_fuzzer_test(table/fuzz/pax_mutate_fuzzer.cpp)
add_fuzzer_test(table/fuzz/lsm_merge_fuzzer.cpp)
add_fuzzer_test(table/fuzz/memtable_model_fuzzer.cpp)
add_fuzzer_test(table/fuzz/schema_fuzzer.cpp)
add_fuzzer_test(table/fuzz/chunk_footer_fuzzer.cpp)
add_fuzzer_test(table/fuzz/region_scheme_fuzzer.cpp)
add_fuzzer_test(table/fuzz/nullmap_varchar_fuzzer.cpp)
add_fuzzer_test(table/fuzz/footer_sections_fuzzer.cpp)
add_fuzzer_test(table/fuzz/encode_agree_fuzzer.cpp)
add_fuzzer_test(table/fuzz/tlcs_compression_fuzzer.cpp)
add_fuzzer_test(table/fuzz/tlcs_file_fuzzer.cpp)
add_fuzzer_test(expression/expression_fuzzer.cpp)
add_fuzzer_test(expression/cast_fuzzer.cpp)
add_fuzzer_test(expression/function_fuzzer.cpp)
add_fuzzer_test(expression/json_proto_fuzzer.cpp)
add_fuzzer_test(server/postgres_protocol_fuzzer.cpp tinylamb::postgres_server)
add_fuzzer_test(server/postgres_session_fuzzer.cpp tinylamb::postgres_server)
add_fuzzer_test(executor/data_chunk_fuzzer.cpp)
add_fuzzer_test(executor/zone_map_scan_filter_fuzzer.cpp)
add_fuzzer_test(executor/ooc_spill_memory_fuzzer.cpp)
add_fuzzer_test(executor/ooc_codec_runtime_filter_fuzzer.cpp)
add_fuzzer_test(executor/ooc_pipeline_sinks_fuzzer.cpp)
add_fuzzer_test(executor/window_eval_fuzzer.cpp)
add_fuzzer_test(query/googlesql_ast_fuzzer.cpp tinylamb::sql)
add_fuzzer_test(query/sql_oracle_fuzzer_libfuzzer.cpp tinylamb::sql)
add_fuzzer_test(query/sql_join_fuzzer_libfuzzer.cpp tinylamb::sql)
add_fuzzer_test(query/sql_aggregate_fuzzer_libfuzzer.cpp tinylamb::sql)
add_fuzzer_test(query/sql_plan_cache_fuzzer_libfuzzer.cpp tinylamb::sql)
add_fuzzer_test(query/sql_session_fuzzer_libfuzzer.cpp tinylamb::sql)
add_fuzzer_test(query/sql_ooc_fuzzer_libfuzzer.cpp tinylamb::sql)
add_fuzzer_test(query/expr_oracle_fuzzer_libfuzzer.cpp tinylamb::sql)
add_fuzzer_test(query/griffin_fuzzer_libfuzzer.cpp tinylamb::sql)
add_fuzzer_test(query/sql_diff_oracle_fuzzer_libfuzzer.cpp tinylamb::sql)
add_fuzzer_test(plan/plan_quality_fuzzer_libfuzzer.cpp)
target_sources(plan_quality_fuzzer_libfuzzer PRIVATE plan/plan_quality_fuzzer.cpp)
add_fuzzer_test(query/sql_fastpath_diff_fuzzer.cpp tinylamb::sql)
endif()

########################################
## Fuzzing Replay
########################################
if(TINYLAMB_ENABLE_FUZZ AND BUILD_TESTING)
function(add_replay_test file_path input_mode)
# Link the UBSan runtime: tinylamb::core objects are compiled with
# -fsanitize=undefined (see the TINYLAMB_ENABLE_FUZZ block above), which
# requires the runtime at link time.  -fsanitize-trap=undefined only
# affects how the replay TU's own checks are lowered and would leave
# __ubsan_* references in the libraries undefined.
    set(fuzzer_option "-fsanitize=undefined,bounds")
    if(TINYLAMB_ENABLE_SANITIZERS)
        set(fuzzer_option "${fuzzer_option},address")
    endif()
    get_filename_component(filename ${file_path} NAME)
    string(REPLACE ".cpp" "" target_name ${filename})
    add_executable(${target_name} ${file_path})
# -UNDEBUG keeps the harness assertions alive; see add_fuzzer_test.
    target_compile_options(${target_name} PRIVATE -g ${fuzzer_option}
            -fno-sanitize-recover=undefined,bounds -UNDEBUG)
    target_link_options(${target_name} PRIVATE ${fuzzer_option})
    target_link_libraries(${target_name} PRIVATE tinylamb_test_workspace
            ${tinylamb_gtest_main} ${ARGN} tinylamb::core)
    if(input_mode STREQUAL "DIRECTORY")
        set(replay_input "${CMAKE_CURRENT_BINARY_DIR}/fuzz-replay-${target_name}")
        file(MAKE_DIRECTORY "${replay_input}")
        file(WRITE "${replay_input}/seed" "x")
    else()
        set(replay_input "${CMAKE_CURRENT_BINARY_DIR}/fuzz-replay-${target_name}.seed")
        file(WRITE "${replay_input}" "x")
    endif()
    add_test(NAME ${target_name} COMMAND ${target_name} "${replay_input}")
    set_tests_properties(${target_name} PROPERTIES TIMEOUT 60)
endfunction()

add_replay_test(recovery/logger_fuzzer_replay.cpp FILE)
add_replay_test(table/table_fuzzer_replay.cpp FILE)
add_replay_test(server/postgres_protocol_fuzzer_replay.cpp DIRECTORY
        tinylamb::postgres_server)
add_replay_test(query/googlesql_ast_fuzzer_replay.cpp DIRECTORY
        tinylamb::sql)

add_executable(postgres_session_fuzzer_replay_test
               server/postgres_session_fuzzer_replay_test.cpp
               server/postgres_session_fuzzer.cpp)
tinylamb_apply_options(postgres_session_fuzzer_replay_test)
target_link_libraries(postgres_session_fuzzer_replay_test PRIVATE
        tinylamb_test_workspace ${tinylamb_gtest_main}
        tinylamb::postgres_server tinylamb::test_util)
gtest_discover_tests(postgres_session_fuzzer_replay_test
        PROPERTIES TIMEOUT 60)
endif()

########################################
## Benchmark comparison & script Python tests
########################################
# The comparison harness and repo lint scripts ship pure-unittest regression
# files (backend tests skip themselves when optional requirements are absent).
# Register them with CTest so `ctest`, CI and scripts/verify_all.sh actually
# run them instead of relying on someone invoking each file by hand.
if(BUILD_TESTING)
  find_package(Python3 COMPONENTS Interpreter QUIET)
  if(Python3_Interpreter_FOUND)
    if(TINYLAMB_ENABLE_ADBC)
      execute_process(
          COMMAND "${Python3_EXECUTABLE}" -c "import adbc_driver_manager.dbapi, pyarrow"
          RESULT_VARIABLE _adbc_python_modules
          OUTPUT_QUIET ERROR_QUIET)
      if(_adbc_python_modules STREQUAL "0")
        add_test(NAME tinylamb_adbc_python
                 COMMAND "${Python3_EXECUTABLE}"
                         "${CMAKE_CURRENT_SOURCE_DIR}/server/adbc_driver_test.py"
                         "$<TARGET_FILE:adbc_driver_tinylamb>" "$<TARGET_FILE:tinylamb>")
        set_tests_properties(tinylamb_adbc_python PROPERTIES TIMEOUT 60)
      endif()
    endif()
    add_test(NAME tinylamb_offline_import
             COMMAND "${Python3_EXECUTABLE}" "${CMAKE_CURRENT_SOURCE_DIR}/cloud/import_test.py"
                     "$<TARGET_FILE:tinylamb_import>")
    set_tests_properties(tinylamb_offline_import PROPERTIES TIMEOUT 60)
    add_test(NAME tinylamb_cloud_scripts
             COMMAND "${Python3_EXECUTABLE}" -m unittest -q cloud.cloud_scripts_test
             WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}")
    set_tests_properties(tinylamb_cloud_scripts PROPERTIES TIMEOUT 60)
    if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
      add_executable(distcomp_worker tools/distcomp/distcomp_worker.cpp)
      tinylamb_apply_options(distcomp_worker)
      target_link_libraries(distcomp_worker PRIVATE tinylamb_common Threads::Threads)

      add_executable(distcomp_coord tools/distcomp/distcomp_coord.cpp)
      tinylamb_apply_options(distcomp_coord)
      target_link_libraries(distcomp_coord PRIVATE tinylamb_common Threads::Threads)

      add_executable(distcomp_job_cache_test tools/distcomp/distcomp_job_cache_test.cpp)
      tinylamb_apply_options(distcomp_job_cache_test)
      target_link_libraries(distcomp_job_cache_test PRIVATE tinylamb_common Threads::Threads)

      add_test(NAME distcomp_job_cache_test
               COMMAND distcomp_job_cache_test "$<TARGET_FILE:distcomp_worker>")
      set(_distcomp_test_env "")
      if(TINYLAMB_ENABLE_TSAN)
        if(TINYLAMB_TSAN_DETECT_DEADLOCKS)
          set(_distcomp_test_env "TSAN_OPTIONS=detect_deadlocks=1 die_after_fork=0")
        else()
          set(_distcomp_test_env "TSAN_OPTIONS=detect_deadlocks=0 die_after_fork=0")
        endif()
      endif()
      set_tests_properties(distcomp_job_cache_test PROPERTIES
                           ENVIRONMENT "${_distcomp_test_env}"
                           TIMEOUT 60)
    endif()
    set(_comparison_py_dir "${CMAKE_CURRENT_SOURCE_DIR}/benchmark/comparison")
    set(_comparison_py_work "${CMAKE_CURRENT_BINARY_DIR}/python-comparison-tests")
    file(MAKE_DIRECTORY "${_comparison_py_work}")
    file(GLOB _comparison_py_tests CONFIGURE_DEPENDS "${_comparison_py_dir}/*_test.py")
    foreach(_test ${_comparison_py_tests})
      get_filename_component(_test_name "${_test}" NAME_WE)
      add_test(NAME "python_${_test_name}"
               COMMAND "${Python3_EXECUTABLE}" "${_test}"
               WORKING_DIRECTORY "${_comparison_py_work}")
      set_tests_properties("python_${_test_name}" PROPERTIES
                           ENVIRONMENT "PYTHONPATH=${_comparison_py_dir}"
                           TIMEOUT 60)
    endforeach()

    file(GLOB _script_py_tests CONFIGURE_DEPENDS
         "${CMAKE_CURRENT_SOURCE_DIR}/scripts/*_test.py")
    foreach(_test ${_script_py_tests})
      get_filename_component(_script_test "${_test}" NAME_WE)
      add_test(NAME "python_scripts_${_script_test}"
               COMMAND "${Python3_EXECUTABLE}" -m unittest -q "scripts.${_script_test}"
               WORKING_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}")
      set_tests_properties("python_scripts_${_script_test}" PROPERTIES
                           TIMEOUT 60)
    endforeach()
  endif()
endif()
