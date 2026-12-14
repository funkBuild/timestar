include(FetchContent)
FetchContent_Declare(
  googletest
  GIT_REPOSITORY https://github.com/google/googletest.git
  GIT_TAG v1.18.0
  GIT_SHALLOW TRUE
)
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
# Do not let the embedded googletest add itself to `make install`.
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

include(GoogleTest)

add_executable(timestar_index_crash_worker crash/index_crash_worker.cpp)
target_link_libraries(timestar_index_crash_worker PRIVATE libtimestar)
# The table store's: it serves requests through the protocol handler, so it
# needs both halves of the libtimestar <-> proto_conv cycle.
add_executable(timestar_table_crash_worker crash/table_crash_worker.cpp)
target_link_libraries(timestar_table_crash_worker PRIVATE
    "$<LINK_GROUP:RESCAN,libtimestar,libtimestar_proto_conv>" timestar_proto Seastar::seastar)

# Collect test files from organized subdirectories
file(GLOB_RECURSE UNIT_STORAGE_TESTS CONFIGURE_DEPENDS unit/storage/*.cpp)
file(GLOB_RECURSE UNIT_ENCODING_TESTS CONFIGURE_DEPENDS unit/encoding/*.cpp)
file(GLOB_RECURSE UNIT_QUERY_TESTS CONFIGURE_DEPENDS unit/query/*.cpp)
file(GLOB_RECURSE UNIT_INDEX_TESTS CONFIGURE_DEPENDS unit/index/*.cpp)
list(FILTER UNIT_INDEX_TESTS EXCLUDE REGEX ".*/deprecated/.*")
file(GLOB_RECURSE UNIT_HTTP_TESTS CONFIGURE_DEPENDS unit/http/*.cpp)
file(GLOB_RECURSE UNIT_DOCSTORE_TESTS CONFIGURE_DEPENDS unit/docstore/*.cpp)
# Stack-level property fuzzing (see docs/fuzzer_design.md). Seeded and bounded by
# default so it runs as an ordinary unit test; TIMESTAR_FUZZ_SEED /
# TIMESTAR_FUZZ_ITERATIONS widen it for nightly runs.
file(GLOB_RECURSE UNIT_FUZZ_TESTS CONFIGURE_DEPENDS unit/fuzz/*.cpp)
# NOTE: the proto tests (proto_converter_test, proto_write_fast_path_test,
# protobuf_integration_test) were historically excluded here and built as
# standalone binaries to avoid ODR violations when the proto package was
# named "timestar".  The package is now "timestar_pb" (no collision with the
# internal timestar:: namespace), so they compile into the main test binaries;
# this is required for scripts/run_coverage.sh (which only runs
# timestar_unit_test) to measure proto path coverage.  The main test targets
# link timestar_proto so these TUs can include timestar.pb.h.
file(GLOB_RECURSE UNIT_CORE_TESTS CONFIGURE_DEPENDS unit/core/*.cpp)
file(GLOB_RECURSE UNIT_RETENTION_TESTS CONFIGURE_DEPENDS unit/retention/*.cpp)
file(GLOB_RECURSE UNIT_UTILS_TESTS CONFIGURE_DEPENDS unit/utils/*.cpp)
file(GLOB_RECURSE UNIT_BACKUP_TESTS CONFIGURE_DEPENDS unit/backup/*.cpp)
file(GLOB_RECURSE INTEGRATION_TESTS CONFIGURE_DEPENDS integration/*.cpp)
file(GLOB_RECURSE E2E_TESTS CONFIGURE_DEPENDS e2e/*.cpp)
file(GLOB_RECURSE PERFORMANCE_TESTS CONFIGURE_DEPENDS performance/*.cpp)

# Identify standalone test executables with their own main() functions
# These are built separately and should NOT be included in the main test executables
set(STANDALONE_TESTS
    unit/query/query_parser_detailed_test.cpp
)

# Remove standalone tests with their own main() from the main test lists
foreach(STANDALONE_TEST ${STANDALONE_TESTS})
    list(REMOVE_ITEM UNIT_STORAGE_TESTS ${CMAKE_CURRENT_SOURCE_DIR}/${STANDALONE_TEST})
    list(REMOVE_ITEM UNIT_ENCODING_TESTS ${CMAKE_CURRENT_SOURCE_DIR}/${STANDALONE_TEST})
    list(REMOVE_ITEM UNIT_QUERY_TESTS ${CMAKE_CURRENT_SOURCE_DIR}/${STANDALONE_TEST})
    list(REMOVE_ITEM UNIT_INDEX_TESTS ${CMAKE_CURRENT_SOURCE_DIR}/${STANDALONE_TEST})
    list(REMOVE_ITEM UNIT_HTTP_TESTS ${CMAKE_CURRENT_SOURCE_DIR}/${STANDALONE_TEST})
endforeach()

# Combine all test sources
set(TEST_SRCS
    main.cpp
    ${UNIT_STORAGE_TESTS}
    ${UNIT_ENCODING_TESTS}
    ${UNIT_QUERY_TESTS}
    ${UNIT_INDEX_TESTS}
    ${UNIT_DOCSTORE_TESTS}
    ${UNIT_HTTP_TESTS}
    ${UNIT_FUZZ_TESTS}
    ${UNIT_CORE_TESTS}
    ${UNIT_RETENTION_TESTS}
    ${UNIT_UTILS_TESTS}
    ${UNIT_BACKUP_TESTS}
    ${INTEGRATION_TESTS}
    ${E2E_TESTS}
    ${PERFORMANCE_TESTS}
)

# Source file paths for source-inspection tests — shared across test targets
set(SOURCE_INSPECTION_DEFS
    TSM_COMPACTOR_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/tsm_compactor.cpp"
    QUERY_RUNNER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/query/query_runner.cpp"
    WAL_FILE_MANAGER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/wal_file_manager.cpp"
    QUERY_RESULT_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/query/query_result.hpp"
    ENGINE_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/core/engine.cpp"
    WAL_FILE_MANAGER_CPP_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/wal_file_manager.cpp"
    ENGINE_CPP_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/core/engine.cpp"
    TSM_TOMBSTONE_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/tsm_tombstone.cpp"
    TSM_FILE_MANAGER_CPP_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/tsm_file_manager.cpp"
    TSM_HPP_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/tsm.hpp"
    BLOOM_FILTER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/bloom_filter.hpp"

    HTTP_SERVER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../bin/timestar_http_server.cpp"
    HTTP_LIB_DIR="${CMAKE_CURRENT_SOURCE_DIR}/../lib/http"
    HTTP_STREAM_HANDLER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/http/http_stream_handler.cpp"
    HTTP_METADATA_HANDLER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/http/http_metadata_handler.cpp"
    DERIVED_QUERY_EXECUTOR_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/query/derived_query_executor.cpp"
    HTTP_DERIVED_QUERY_HANDLER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/http/http_derived_query_handler.cpp"
    WAL_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/wal.cpp"
    HTTP_WRITE_HANDLER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/http/http_write_handler.cpp"
    TSM_CPP_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/tsm.cpp"
    ALP_ENCODER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/encoding/alp/alp_encoder.cpp"
    ALP_DECODER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/encoding/alp/alp_decoder.cpp"
    MANIFEST_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/index/native/manifest.cpp"
    TSM_WRITER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/tsm_writer.cpp"
    SSTABLE_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/index/native/sstable.cpp"
    BOOL_ENCODER_RLE_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/encoding/bool_encoder_rle.cpp"
    TSM_COMPACTOR_HPP_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/tsm_compactor.hpp"
    STRING_ENCODER_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/encoding/string_encoder.cpp"
    COMPACTION_CPP_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/index/native/compaction.cpp"
    MANIFEST_HPP_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/index/native/manifest.hpp"
    LINE_PARSER_HPP_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/utils/line_parser.hpp"
    WAL_FILE_MANAGER_HPP_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/storage/wal_file_manager.hpp"
    NATIVE_INDEX_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/index/native/native_index.cpp"
    INDEX_WAL_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/index/native/index_wal.cpp"
    NATIVE_INDEX_HPP_SOURCE_PATH="${CMAKE_CURRENT_SOURCE_DIR}/../lib/index/native/native_index.hpp"
)

# Main test executable with all tests
add_executable(timestar_test ${TEST_SRCS})
target_link_libraries(timestar_test libtimestar libtimestar_proto_conv timestar_proto gtest_main)
target_include_directories(timestar_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(timestar_test PRIVATE ${SOURCE_INSPECTION_DEFS})
target_compile_definitions(timestar_test PRIVATE INDEX_CRASH_WORKER_PATH="$<TARGET_FILE:timestar_index_crash_worker>"
    TABLE_CRASH_WORKER_PATH="$<TARGET_FILE:timestar_table_crash_worker>")
add_dependencies(timestar_test timestar_index_crash_worker timestar_table_crash_worker)

# Discover tests for CTest
# DISCOVERY_TIMEOUT: the post-build discovery step runs the binary to list its
# ~3.5k tests; under load (e.g. a benchmark soaking the machine) the default 5s
# is exceeded, CMake reports "Process terminated due to timeout", and make
# DELETES the just-linked binary -- which presents as a baffling successful
# build with no test executable.
gtest_discover_tests(timestar_test DISCOVERY_TIMEOUT 120)

# Optional: Create separate test executables for different categories
# This allows running specific test categories independently

# Unit tests only
set(UNIT_TEST_SRCS
    main.cpp
    ${UNIT_STORAGE_TESTS}
    ${UNIT_ENCODING_TESTS}
    ${UNIT_QUERY_TESTS}
    ${UNIT_INDEX_TESTS}
    ${UNIT_DOCSTORE_TESTS}
    ${UNIT_HTTP_TESTS}
    ${UNIT_FUZZ_TESTS}
    ${UNIT_CORE_TESTS}
    ${UNIT_RETENTION_TESTS}
    ${UNIT_UTILS_TESTS}
    ${UNIT_BACKUP_TESTS}
)
add_executable(timestar_unit_test ${UNIT_TEST_SRCS})
target_link_libraries(timestar_unit_test libtimestar libtimestar_proto_conv timestar_proto gtest_main)
target_include_directories(timestar_unit_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(timestar_unit_test PRIVATE ${SOURCE_INSPECTION_DEFS})
target_compile_definitions(timestar_unit_test PRIVATE INDEX_CRASH_WORKER_PATH="$<TARGET_FILE:timestar_index_crash_worker>"
    TABLE_CRASH_WORKER_PATH="$<TARGET_FILE:timestar_table_crash_worker>")
add_dependencies(timestar_unit_test timestar_index_crash_worker timestar_table_crash_worker)

gtest_discover_tests(timestar_unit_test DISCOVERY_TIMEOUT 120)

# Document store tests on their own: a small binary for working on
# lib/docstore and the LSM store without rebuilding and relinking the whole
# unit suite. The same sources are also part of timestar_unit_test and
# timestar_test, which remain the suites of record.
add_executable(timestar_docstore_test
    main.cpp
    ${UNIT_DOCSTORE_TESTS}
    unit/index/lsm_store_test.cpp
    unit/http/http_docstore_handlers_test.cpp
)
# libtimestar and libtimestar_proto_conv refer to each other; the big suites
# happen to pull in every symbol through their own objects, this one does not.
target_link_libraries(timestar_docstore_test
    "$<LINK_GROUP:RESCAN,libtimestar,libtimestar_proto_conv>" timestar_proto gtest_main)
target_include_directories(timestar_docstore_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(timestar_docstore_test PRIVATE ${SOURCE_INSPECTION_DEFS})
target_compile_definitions(timestar_docstore_test PRIVATE INDEX_CRASH_WORKER_PATH="$<TARGET_FILE:timestar_index_crash_worker>"
    TABLE_CRASH_WORKER_PATH="$<TARGET_FILE:timestar_table_crash_worker>")

add_dependencies(timestar_docstore_test timestar_index_crash_worker timestar_table_crash_worker)

# Backup & S3 tests standalone target for fast iteration
add_executable(timestar_backup_test
    main.cpp
    ${UNIT_BACKUP_TESTS}
)
target_link_libraries(timestar_backup_test
    "$<LINK_GROUP:RESCAN,libtimestar,libtimestar_proto_conv>" timestar_proto gtest_main)
target_include_directories(timestar_backup_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_compile_definitions(timestar_backup_test PRIVATE ${SOURCE_INSPECTION_DEFS})

# Integration tests only
if(INTEGRATION_TESTS)
    add_executable(timestar_integration_test 
        main.cpp
        ${INTEGRATION_TESTS}
    )
    target_link_libraries(timestar_integration_test libtimestar libtimestar_proto_conv gtest_main)
    target_include_directories(timestar_integration_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
endif()

# E2E tests only
if(E2E_TESTS)
    add_executable(timestar_e2e_test 
        main.cpp
        ${E2E_TESTS}
    )
    target_link_libraries(timestar_e2e_test libtimestar libtimestar_proto_conv gtest_main)
    target_include_directories(timestar_e2e_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
endif()

# Performance tests only (run separately due to their nature)
if(PERFORMANCE_TESTS)
    add_executable(timestar_perf_test 
        main.cpp
        ${PERFORMANCE_TESTS}
    )
    target_link_libraries(timestar_perf_test libtimestar libtimestar_proto_conv gtest_main)
    target_include_directories(timestar_perf_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
endif()

# Add custom targets for running specific test categories
add_custom_target(test-unit
    COMMAND timestar_unit_test
    DEPENDS timestar_unit_test
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running unit tests"
)

if(INTEGRATION_TESTS)
    add_custom_target(test-integration
        COMMAND timestar_integration_test
        DEPENDS timestar_integration_test
        WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
        COMMENT "Running integration tests"
    )
endif()

if(E2E_TESTS)
    add_custom_target(test-e2e
        COMMAND timestar_e2e_test
        DEPENDS timestar_e2e_test
        WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
        COMMENT "Running end-to-end tests"
    )
endif()

if(PERFORMANCE_TESTS)
    add_custom_target(test-perf
        COMMAND timestar_perf_test
        DEPENDS timestar_perf_test
        WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
        COMMENT "Running performance tests"
    )
endif()

# Standalone HTTP handler test (for targeted testing)
add_executable(timestar_http_test
    unit/http/http_query_handler_test.cpp
)
target_link_libraries(timestar_http_test libtimestar libtimestar_proto_conv gtest_main)
target_include_directories(timestar_http_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})

# NOTE: the former standalone proto test binaries (timestar_proto_conv_test,
# timestar_proto_integration_test) were folded into timestar_test /
# timestar_unit_test above once the proto package rename to "timestar_pb"
# removed the ODR hazard that motivated their isolation.

# Include subdirectories with standalone tests
add_subdirectory(benchmark)
