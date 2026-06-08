cmake_minimum_required(VERSION 3.16)
project(cbdp)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Default to a sanitized debug build; use -DCMAKE_BUILD_TYPE=Release for
# performance measurements (AddressSanitizer makes timing meaningless).
if(NOT CMAKE_BUILD_TYPE)
   set(CMAKE_BUILD_TYPE Debug)
endif()
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wall -Wextra -Wconversion -Werror")
set(CMAKE_CXX_FLAGS_DEBUG "-g -O0 -fsanitize=address")
set(CMAKE_CXX_FLAGS_RELEASE "-O2 -DNDEBUG")

find_package(CURL REQUIRED)
find_package(Threads REQUIRED)

set(CMAKE_MODULE_PATH ${CMAKE_MODULE_PATH} "${CMAKE_SOURCE_DIR}/cmake/")
include("${CMAKE_SOURCE_DIR}/cmake/azure-storage-lite.cmake")

add_subdirectory(util)

# Azure-blob shared-state backend, compiled into the networked binaries only
# (unit tests use the local-file backend and stay free of the Azure dependency).
set(AZURE_BACKEND_SOURCES
        AzureBlobClient.cpp
        azure_shared_state.cc)

set(ETCD_BACKEND_SOURCES
        etcd_client.cc
        etcd_shared_state.cc)

set(NETWORKED_COMMON_SOURCES
        CurlEasyPtr.cpp
        query_phases.cc
        query_aggregate.cc
        shared_state.cc
        shared_state_factory.cc
        ${AZURE_BACKEND_SOURCES}
        ${ETCD_BACKEND_SOURCES})

add_executable(coordinator
        coordinator.cpp
        hybrid_coordinator.cc
        ${NETWORKED_COMMON_SOURCES})
target_include_directories(coordinator PUBLIC util .)
target_link_libraries(coordinator PUBLIC CURL::libcurl util_debug azure-storage-lite Threads::Threads)

add_executable(worker
        worker.cpp
        worker_session.cc
        distributed_scheduler.cc
        worker_p2p.cc
        ${NETWORKED_COMMON_SOURCES})
target_include_directories(worker PUBLIC util .)
target_link_libraries(worker PUBLIC CURL::libcurl util_debug azure-storage-lite Threads::Threads)

# Live smoke test for the Azure conditional-write (CAS) primitives. Needs real
# credentials in the environment, so it is built but not part of `ctest` (which
# must stay offline). Run manually: see tools/azure_cas_smoke.cpp.
add_executable(azure_cas_smoke
        tools/azure_cas_smoke.cpp
        AzureBlobClient.cpp
        CurlEasyPtr.cpp)
target_include_directories(azure_cas_smoke PUBLIC util .)
target_link_libraries(azure_cas_smoke PUBLIC CURL::libcurl util_debug azure-storage-lite Threads::Threads)

# Unit tests for the pure logic (domain extraction, hashing, shared state,
# task encoding). No network or curl involved.
enable_testing()
add_executable(unit_tests
        tests/unit_tests.cc
        distributed_scheduler.cc
        query_phases.cc
        shared_state.cc
        worker_p2p.cc)
target_include_directories(unit_tests PUBLIC util .)
target_link_libraries(unit_tests PUBLIC util_debug Threads::Threads)
add_test(NAME unit_tests COMMAND unit_tests)
