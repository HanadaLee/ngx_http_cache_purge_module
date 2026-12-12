.DEFAULT_GOAL := help
.PHONY: help build test test-http test-sanitize
help build test test-http test-sanitize:
	$(MAKE) -C .. $@

# Use the configured nginx headers and core implementations in native tests.
NGX_DIRS := objs src/core src/event src/event/modules src/event/quic src/os/unix \
            src/http src/http/modules src/http/v2 src/http/v3
NGX_FLAGS := $(addprefix -I$(NGINX_SOURCE)/,$(NGX_DIRS)) -I.. \
             -std=gnu89 -Wall -Wextra -Werror -Wno-unused-parameter \
             -Wdeclaration-after-statement -O2 -g -ffunction-sections \
             -fdata-sections -Wl,--gc-sections -Dngx_http_cache_purge_test_main=main
NGX_CORE := $(NGINX_SOURCE)/src/os/unix/ngx_alloc.c \
            $(NGINX_SOURCE)/src/core/ngx_string.c ngx_http_cache_purge_test_log.c
NGX_FILES := $(NGINX_SOURCE)/src/os/unix/ngx_files.c ../ngx_http_cache_purge_files.c
NGX_INDEX := ../ngx_http_cache_purge_index.c ../ngx_http_cache_purge_jobs.c
NGX_LIBS := $(BUILD_DIR)/libngx_http_cache_rocksdb.a -lrocksdb -lstdc++ -pthread

ifeq ($(SANITIZE),1)
NGX_FLAGS += -fsanitize=address,undefined -fno-omit-frame-pointer
endif
ifeq ($(EXTENSION),1)
NGX_FLAGS += -DNGX_EXT=1
endif
ifneq ($(BUILD_DIR),)
STATE_INDEX := -DNGX_HTTP_CACHE_PURGE_BACKEND_TEST=1 $(NGX_INDEX) $(NGX_LIBS)
endif

.PHONY: index-tests native-files native-jobs shared-state
index-tests:
	$(CC) $(NGX_FLAGS) $(NGX_CORE) $(NGX_INDEX) ngx_http_cache_purge_catalog_test.c \
	    $(NGX_LIBS) -o $(BUILD_DIR)/cache_purge_catalog_test
	$(CC) $(NGX_FLAGS) $(NGX_CORE) $(NGX_INDEX) ngx_http_cache_purge_jobs_test.c \
	    $(NGX_LIBS) -o $(BUILD_DIR)/cache_purge_jobs_test

native-files:
	$(CC) $(NGX_FLAGS) $(NGX_FILES) ngx_http_cache_purge_test_log.c \
	    ngx_http_cache_purge_native_files_test.c -o $(NATIVE_DIR)/$@

native-jobs:
	$(CC) $(NGX_FLAGS) -DNGX_HTTP_CACHE_PURGE_NATIVE_TEST=1 \
	    $(NGX_CORE) $(NGX_INDEX) $(NGX_FILES) ngx_http_cache_purge_jobs_test.c \
	    $(NGX_LIBS) -o $(NATIVE_DIR)/$@

shared-state:
	$(CC) $(NGX_FLAGS) $(NGX_CORE) $(NGINX_SOURCE)/src/core/ngx_slab.c \
	    $(NGINX_SOURCE)/src/core/ngx_shmtx.c $(NGINX_SOURCE)/src/core/ngx_hash.c \
	    ../ngx_http_cache_purge_runtime.c ngx_http_cache_purge_state_test.c \
	    $(STATE_INDEX) -pthread -o $(NATIVE_DIR)/$@
