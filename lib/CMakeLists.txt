# Collect source files from all subdirectories.
# CONFIGURE_DEPENDS ensures cmake re-runs when files are added/removed.
file(GLOB_RECURSE SRC_FILES CONFIGURE_DEPENDS
    core/*.cpp
    storage/*.cpp
    encoding/*.cpp
    query/*.cpp
    index/*.cpp
    docstore/*.cpp
    http/*.cpp
    utils/*.cpp
    retention/*.cpp
    config/*.cpp
    backup/*.cpp
)
# Exclude deprecated implementation files
list(FILTER SRC_FILES EXCLUDE REGEX ".*/deprecated/.*")
# Exclude proto_converters.cpp — it is built as a separate library
# (libtimestar_proto_conv) to avoid ODR violations between proto-generated
# classes and identically-named internal classes in the timestar namespace.
list(FILTER SRC_FILES EXCLUDE REGEX ".*/proto_converters\\.cpp$")
# Exclude proto_write_fast_path.cpp — also part of libtimestar_proto_conv.
list(FILTER SRC_FILES EXCLUDE REGEX ".*/proto_write_fast_path\\.cpp$")

find_package (Threads REQUIRED)
# Seastar is added via add_subdirectory in the top-level CMakeLists.txt,
# so find_package is only needed when building against a system-installed Seastar.
if(NOT TARGET Seastar::seastar)
    find_package(Seastar REQUIRED)
endif()
# xxHash is used for SeriesId128 generation (XXH3_128bits).
# It is available system-wide via libxxhash-dev.
find_path(XXHASH_INCLUDE_DIR NAMES xxhash.h)
find_library(XXHASH_LIBRARY NAMES xxhash)
if(NOT XXHASH_INCLUDE_DIR OR NOT XXHASH_LIBRARY)
    message(FATAL_ERROR "xxHash not found. Please install libxxhash-dev (Ubuntu/Debian) or xxhash-devel (CentOS/RHEL)")
endif()
message(STATUS "Found xxHash: ${XXHASH_LIBRARY}")

# Glaze is provided via FetchContent from parent CMakeLists.txt

# All SIMD files use Google Highway foreach_target for automatic runtime ISA
# dispatch — no manual -mavx flags needed. Highway handles per-target
# compilation internally.

add_library(libtimestar STATIC ${SRC_FILES})
# Canonical warning flags — see cmake/CompilerWarnings.cmake.
timestar_set_project_warnings(libtimestar)

# Precompiled header: parse the heavy Seastar-core + common-STL headers once
# instead of in every TU. See lib/pch.hpp for what's in (and deliberately out).
target_precompile_headers(libtimestar PRIVATE pch.hpp)
target_link_libraries(libtimestar Threads::Threads Seastar::seastar libzstd_static glaze::glaze ${XXHASH_LIBRARY} hwy roaring)

# Include both the lib directory and all subdirectories for header resolution
target_include_directories(libtimestar PUBLIC
    ${CMAKE_BINARY_DIR}/generated
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_CURRENT_SOURCE_DIR}/core
    ${CMAKE_CURRENT_SOURCE_DIR}/storage
    ${CMAKE_CURRENT_SOURCE_DIR}/encoding
    ${CMAKE_CURRENT_SOURCE_DIR}/query
    ${CMAKE_CURRENT_SOURCE_DIR}/index
    ${CMAKE_CURRENT_SOURCE_DIR}/index/native
    ${CMAKE_CURRENT_SOURCE_DIR}/docstore
    ${CMAKE_CURRENT_SOURCE_DIR}/http
    ${CMAKE_CURRENT_SOURCE_DIR}/cluster
    ${CMAKE_CURRENT_SOURCE_DIR}/utils
    ${CMAKE_CURRENT_SOURCE_DIR}/retention
    ${CMAKE_CURRENT_SOURCE_DIR}/config
    ${CMAKE_CURRENT_SOURCE_DIR}/backup
)
# Third-party headers consumed via plain paths go in as SYSTEM so their
# diagnostics do not count against our warning set.
target_include_directories(libtimestar SYSTEM PUBLIC
    ${XXHASH_INCLUDE_DIR}
    ${CMAKE_BINARY_DIR}/_deps/robin-map-src/include
)

# Separate library for protobuf↔C++ converters.
# Built in its own translation unit to avoid ODR violations: the proto package
# "timestar" generates classes (QueryRequest, StreamingBatch, etc.) whose fully-
# qualified names collide with identically-named internal C++ types.
add_library(libtimestar_proto_conv STATIC
    http/proto_converters.cpp
    http/proto_write_fast_path.cpp
)
timestar_set_project_warnings(libtimestar_proto_conv)
# Seastar::seastar: formatQueryResponseYielding() is a coroutine (yields to the
# reactor between per-series compression passes).  Linking seastar here is safe
# w.r.t. the ODR isolation above — the collision risk is between proto-generated
# and internal TimeStar types, not seastar's.
target_link_libraries(libtimestar_proto_conv PRIVATE timestar_proto Seastar::seastar)
target_include_directories(libtimestar_proto_conv PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/http
    ${CMAKE_CURRENT_SOURCE_DIR}/core
    ${CMAKE_CURRENT_SOURCE_DIR}/encoding
    ${CMAKE_CURRENT_SOURCE_DIR}/storage
    ${CMAKE_CURRENT_SOURCE_DIR}/encoding/integer
    ${CMAKE_CURRENT_SOURCE_DIR}/encoding/alp
)