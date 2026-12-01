cmake_minimum_required(VERSION 3.20)
project(seekdb_sirius_reader LANGUAGES CXX)

find_package(Threads REQUIRED)
set(SEEKDB_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../..")
set(SEEKDB_SIRIUS_API_DIR "${SEEKDB_ROOT}/src/sql/engine/sirius")

include(CTest)
if(BUILD_TESTING)
  find_package(GTest REQUIRED)
  add_executable(test_arrow_scan_reader
    "${SEEKDB_ROOT}/unittest/sql/sirius/test_arrow_scan_reader.cpp")
  target_compile_features(test_arrow_scan_reader PRIVATE cxx_std_17)
  target_include_directories(test_arrow_scan_reader PRIVATE
    "${SEEKDB_ROOT}/src" "${SEEKDB_SIRIUS_API_DIR}")
  target_link_libraries(test_arrow_scan_reader PRIVATE GTest::gtest_main Threads::Threads)
  include(GoogleTest)
  gtest_discover_tests(test_arrow_scan_reader)
endif()
