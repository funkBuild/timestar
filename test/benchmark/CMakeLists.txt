# Benchmarks respect the project-wide TIMESTAR_NATIVE_ARCH option (default
# OFF for portability — see the top-level CMakeLists.txt). When ON, benchmark
# targets add -march=native -mtune=native for a CPU-pinned local build; when
# OFF they use plain -O3 like the rest of the project.
if(TIMESTAR_NATIVE_ARCH)
    set(TIMESTAR_BENCH_ARCH_FLAGS -march=native -mtune=native)
else()
    set(TIMESTAR_BENCH_ARCH_FLAGS "")
endif()

# Helper: add a benchmark executable with standard settings.
# Usage: timestar_add_benchmark(NAME source.cpp [EXTRA_LIBS lib1 ...] [EXTRA_FLAGS -flag ...] [EXTRA_INCLUDES dir ...])
function(timestar_add_benchmark TARGET_NAME SOURCE_FILE)
    cmake_parse_arguments(BENCH "" "" "EXTRA_LIBS;EXTRA_FLAGS;EXTRA_INCLUDES" ${ARGN})

    add_executable(${TARGET_NAME} ${SOURCE_FILE})
    target_link_libraries(${TARGET_NAME} PRIVATE libtimestar libtimestar_proto_conv pthread ${BENCH_EXTRA_LIBS})
    target_include_directories(${TARGET_NAME} PRIVATE
        ${CMAKE_SOURCE_DIR}/lib/encoding
        ${CMAKE_SOURCE_DIR}/lib/storage
        ${CMAKE_SOURCE_DIR}/lib/core
        ${BENCH_EXTRA_INCLUDES}
    )
    target_compile_options(${TARGET_NAME} PRIVATE -O3 ${TIMESTAR_BENCH_ARCH_FLAGS} ${BENCH_EXTRA_FLAGS})
    add_test(NAME ${TARGET_NAME} COMMAND ${TARGET_NAME})
    set_tests_properties(${TARGET_NAME} PROPERTIES LABELS "benchmark")
endfunction()

# --- Encoder benchmarks ---

timestar_add_benchmark(encoder_benchmark encoder_benchmark.cpp)

timestar_add_benchmark(bit_operations_benchmark bit_operations_benchmark.cpp
    EXTRA_LIBS benchmark::benchmark
    EXTRA_INCLUDES ${CMAKE_SOURCE_DIR}/lib/utils)

timestar_add_benchmark(integer_encoder_benchmark integer_encoder_benchmark.cpp)

timestar_add_benchmark(integer_encoder_comparison integer_encoder_comparison.cpp)

# --- Query / aggregator benchmarks ---

timestar_add_benchmark(aggregator_performance_benchmark aggregator_performance_benchmark.cpp
    EXTRA_INCLUDES ${CMAKE_SOURCE_DIR}/lib/query ${CMAKE_SOURCE_DIR}/lib/utils)

# --- Storage benchmarks ---

timestar_add_benchmark(tsm_compaction_benchmark tsm_compaction_benchmark.cpp)

add_custom_target(run-compaction-bench
    COMMAND tsm_compaction_benchmark
    DEPENDS tsm_compaction_benchmark
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running TSM compaction performance benchmark"
)

add_executable(tsm_batch_read_benchmark tsm_batch_read_benchmark.cpp)
target_link_libraries(tsm_batch_read_benchmark PRIVATE libtimestar libtimestar_proto_conv Seastar::seastar)
target_include_directories(tsm_batch_read_benchmark PRIVATE
    ${CMAKE_SOURCE_DIR}/lib/storage ${CMAKE_SOURCE_DIR}/lib/core ${CMAKE_SOURCE_DIR}/lib/encoding)
target_compile_options(tsm_batch_read_benchmark PRIVATE -O3 ${TIMESTAR_BENCH_ARCH_FLAGS})
add_custom_target(run-batch-read-bench
    COMMAND tsm_batch_read_benchmark
    DEPENDS tsm_batch_read_benchmark
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running TSM batch read performance benchmark"
)

# --- Document store ---
#
# Not registered with ctest: it loads a production-shaped dataset and takes
# about a minute. Run it directly: ./test/benchmark/docstore_benchmark -c 1
add_executable(docstore_benchmark docstore_benchmark.cpp)
target_link_libraries(docstore_benchmark PRIVATE libtimestar libtimestar_proto_conv Seastar::seastar)
target_compile_options(docstore_benchmark PRIVATE -O3 ${TIMESTAR_BENCH_ARCH_FLAGS})
add_custom_target(run-docstore-bench
    COMMAND docstore_benchmark -c 1
    DEPENDS docstore_benchmark
    WORKING_DIRECTORY ${CMAKE_BINARY_DIR}
    COMMENT "Running document store benchmark"
)

# Table store through the DynamoDB protocol front-end. Not registered with
# ctest either: ./test/benchmark/table_benchmark -c 1
add_executable(table_benchmark table_benchmark.cpp)
# It links an HTTP handler, so both halves of the libtimestar <-> proto_conv
# cycle are needed (see timestar_docstore_test).
target_link_libraries(table_benchmark PRIVATE
    "$<LINK_GROUP:RESCAN,libtimestar,libtimestar_proto_conv>" timestar_proto Seastar::seastar)
target_compile_options(table_benchmark PRIVATE -O3 ${TIMESTAR_BENCH_ARCH_FLAGS})

# One LSM store filled past every level: job sizes and write amplification.
# Writes gigabytes, so not registered with ctest.
add_executable(lsm_fill_benchmark lsm_fill_benchmark.cpp)
target_link_libraries(lsm_fill_benchmark PRIVATE
    "$<LINK_GROUP:RESCAN,libtimestar,libtimestar_proto_conv>" timestar_proto Seastar::seastar)
target_compile_options(lsm_fill_benchmark PRIVATE -O3 ${TIMESTAR_BENCH_ARCH_FLAGS})

# Load generator for the DynamoDB protocol endpoint over real sockets: plain
# POSIX threads, no Seastar. It needs a running server, so it is not a test:
#   ./test/benchmark/dynamodb_http_load --port 8086 --workload mix
find_package(Threads REQUIRED)
add_executable(dynamodb_http_load dynamodb_http_load.cpp)
target_link_libraries(dynamodb_http_load PRIVATE Threads::Threads)
target_compile_options(dynamodb_http_load PRIVATE -O2)

# Codec stages in isolation (parse, write, verify, match): no reactor, no storage.
timestar_add_benchmark(docstore_codec_benchmark docstore_codec_benchmark.cpp)

# --- Comparison benchmarks ---

