cmake_minimum_required(VERSION 3.20)
project(Http2ServerTests LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_RUNTIME_OUTPUT_DIRECTORY)
    set(CMAKE_RUNTIME_OUTPUT_DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/../bin")
endif()

find_package(Threads REQUIRED)
find_package(GTest QUIET)

if(TARGET GTest::gmock)
    set(GTEST_LIBS GTest::gtest GTest::gmock)
elseif(EXISTS "/usr/src/googletest/CMakeLists.txt")
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    set(BUILD_GMOCK ON CACHE BOOL "" FORCE)
    add_subdirectory("/usr/src/googletest" "${CMAKE_CURRENT_BINARY_DIR}/googletest" EXCLUDE_FROM_ALL)
    set(GTEST_LIBS gtest gmock)
else()
    message(FATAL_ERROR "GoogleTest/GoogleMock not found. Please install googletest / libgmock-dev.")
endif()

set(PROJECT_CODE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../code")

# The code under test, as the http2_server_lib library (it also adds nghttp2).
if(NOT TARGET http2_server_lib)
    add_subdirectory("${PROJECT_CODE_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/http2_server_code" EXCLUDE_FROM_ALL)
endif()

enable_testing()

add_executable(http2_unit_tests
    main.cpp
    nghttp2/nghttp2EngineTest.cpp
    tcpConnection/UniqueFdTest.cpp
    tcpConnection/TcpServerTest.cpp
    http2/Http2ModelsTest.cpp
    http2/StreamManagerTest.cpp
    http2/Http2ServerTest.cpp
)

target_include_directories(http2_unit_tests PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}"
    "${CMAKE_CURRENT_SOURCE_DIR}/mocks"
)

target_compile_options(http2_unit_tests PRIVATE
    -Wall
    -Wextra
    -Wpedantic
)

target_link_libraries(http2_unit_tests PRIVATE
    http2_server_lib
    ${GTEST_LIBS}
    Threads::Threads
)

add_test(NAME http2_unit_tests COMMAND http2_unit_tests)
