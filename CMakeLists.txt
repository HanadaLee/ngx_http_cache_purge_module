cmake_minimum_required(VERSION 3.16)
project(ngx_http_cache_modules LANGUAGES C CXX)

find_package(RocksDB CONFIG REQUIRED)
find_package(Threads REQUIRED)

add_library(ngx_http_cache_rocksdb STATIC rocksdb/ngx_http_cache_rocksdb.cc)
target_compile_features(ngx_http_cache_rocksdb PRIVATE cxx_std_17)
set_target_properties(ngx_http_cache_rocksdb PROPERTIES POSITION_INDEPENDENT_CODE ON)
target_include_directories(ngx_http_cache_rocksdb PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}")
target_link_libraries(ngx_http_cache_rocksdb PUBLIC RocksDB::rocksdb Threads::Threads)
target_compile_options(ngx_http_cache_rocksdb PRIVATE -Wall -Wextra -Werror)

option(CACHE_PURGE_STORE_TESTS "Build RocksDB tests" OFF)
option(CACHE_PURGE_STORE_SANITIZE "Enable address and undefined behavior sanitizers" OFF)
if(CACHE_PURGE_STORE_SANITIZE)
  target_compile_options(ngx_http_cache_rocksdb PUBLIC -fsanitize=address,undefined -fno-omit-frame-pointer)
  target_link_options(ngx_http_cache_rocksdb PUBLIC -fsanitize=address,undefined)
endif()

if(CACHE_PURGE_STORE_TESTS)
  enable_testing()
  find_package(Python3 REQUIRED COMPONENTS Interpreter)
  add_executable(cache_purge_store_test t/store_runtime.cc t/ngx_http_cache_purge_store_c_api.c)
  target_compile_features(cache_purge_store_test PRIVATE cxx_std_17)
  target_link_libraries(cache_purge_store_test PRIVATE ngx_http_cache_rocksdb)
  target_compile_options(cache_purge_store_test PRIVATE -Wall -Wextra -Werror)
  add_test(NAME store_runtime COMMAND cache_purge_store_test)
  add_test(NAME store_process_runtime COMMAND ${Python3_EXECUTABLE}
    ${CMAKE_CURRENT_SOURCE_DIR}/t/store_process_runtime.py
    --binary $<TARGET_FILE:cache_purge_store_test>
    --output ${CMAKE_CURRENT_BINARY_DIR}/store-process-results.json)
  set_tests_properties(store_runtime store_process_runtime PROPERTIES TIMEOUT 120)
endif()
