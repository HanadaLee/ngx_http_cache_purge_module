
/*
 * Copyright (C) Hanada
 */


#ifndef _NGX_HTTP_CACHE_PURGE_H_INCLUDED_
#define _NGX_HTTP_CACHE_PURGE_H_INCLUDED_

#include <ngx_config.h>
#include <ngx_core.h>
#include <ngx_http.h>
#include "ngx_http_cache_purge_internal.h"


typedef struct {
    ngx_file_uniq_t  uniq;
    off_t            size;
    ngx_err_t        error;
} ngx_http_cache_purge_native_file_t;


/* Background-only native file operations. No module metadata is stored. */
ngx_int_t ngx_http_cache_purge_native_file(u_char *name,
    ngx_uint_t invalidate, ngx_file_uniq_t expected,
    uint64_t issued, ngx_http_cache_purge_native_file_t *result,
    ngx_log_t *log);

typedef enum {
    NGX_HTTP_CACHE_PURGE_NODE_READ = 0,
    NGX_HTTP_CACHE_PURGE_NODE_INVALIDATE,
    NGX_HTTP_CACHE_PURGE_NODE_DELETE,
    NGX_HTTP_CACHE_PURGE_NODE_CLEAR,
    NGX_HTTP_CACHE_PURGE_NODE_CLEAR_ERROR
} ngx_http_cache_purge_node_action_e;


ngx_int_t ngx_http_cache_purge_native_node(ngx_http_file_cache_t *cache,
    const u_char *key, ngx_file_uniq_t expected,
    ngx_http_cache_purge_node_action_e action);
ngx_int_t ngx_http_cache_purge_native_identity(ngx_http_file_cache_t *cache,
    const u_char *key, ngx_file_uniq_t *uniq);

typedef struct ngx_http_cache_purge_shared_s   ngx_http_cache_purge_shared_t;
typedef struct ngx_http_cache_purge_message_s  ngx_http_cache_purge_message_t;

typedef struct {
    ngx_slab_pool_t                *pool;
    ngx_http_cache_purge_shared_t  *shared;
    ngx_socket_t                    channel[2];
#if (NGX_HTTP_CACHE_EARLY_GUARD_REQUIRED)
    ngx_shm_zone_t                 *early_zone;
#endif
} ngx_http_cache_purge_state_t;


typedef struct {
    uint64_t  delete_before;
    uint64_t  invalidate_before;
    uint64_t  propagate_delete;
    uint64_t  propagate_invalidate;
} ngx_http_cache_purge_match_t;


typedef enum {
    NGX_HTTP_CACHE_PURGE_RECORD = 0,
    NGX_HTTP_CACHE_PURGE_SUBMIT,
    NGX_HTTP_CACHE_PURGE_STATUS,
    NGX_HTTP_CACHE_PURGE_LOOKUP
} ngx_http_cache_purge_work_type_e;


#define NGX_HTTP_CACHE_PURGE_MESSAGE_MAX  (256 * 1024)

/*
 * Queued work owns its strings in the trailing allocation. It contains no
 * request, cache-node, shared-memory or database pointers.
 */
typedef union {
    ngx_http_cache_purge_entry_t  entry;
    ngx_http_cache_purge_job_t    job;
} ngx_http_cache_purge_data_t;


typedef struct {
    ngx_uint_t                    type;
    size_t                        size;
    ngx_http_cache_purge_match_t  match;
    ngx_http_cache_purge_data_t   data;
} ngx_http_cache_purge_work_t;


/* zone->data points to a cycle-owned state context. */
#if (NGX_EXT)
ngx_int_t ngx_http_cache_purge_state_signature(ngx_conf_t *cf,
    ngx_str_t *signature);
ngx_int_t ngx_http_cache_purge_state_import(ngx_shm_zone_t *zone,
    ngx_slab_snapshot_t *snap, uintptr_t root);
#endif
ngx_int_t ngx_http_cache_purge_state_init(ngx_shm_zone_t *zone, void *old);
ngx_int_t ngx_http_cache_purge_state_enqueue(
    ngx_http_cache_purge_state_t *state, ngx_uint_t type, const void *input,
    ngx_http_cache_purge_message_t **message);

/*
 * Only the database owner consumes work. The caller supplies an
 * aligned MESSAGE_MAX-byte private buffer; task completion runs on its event
 * loop. Record-only batches may complete on the database thread.
 * Detached submissions remain accepted and continue in the background.
 * Completion/poll output is a match for LOOKUP, otherwise a job.
 */
ngx_int_t ngx_http_cache_purge_state_take(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_work_t *work,
    ngx_http_cache_purge_message_t **message, ngx_uint_t records_only);
void ngx_http_cache_purge_state_complete(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_message_t *message, int result, const void *output);
ngx_int_t ngx_http_cache_purge_state_poll(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_message_t **message, int *result, void *output);
void ngx_http_cache_purge_state_detach(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_message_t **message);

ngx_int_t ngx_http_cache_purge_state_install(
    ngx_http_cache_purge_state_t *state, const ngx_http_cache_purge_job_t *job);
void ngx_http_cache_purge_state_finish(ngx_http_cache_purge_state_t *state,
    const u_char id[16]);
ngx_int_t ngx_http_cache_purge_state_match(ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_entry_t *identity, uint64_t now,
    ngx_http_cache_purge_match_t *match);
ngx_int_t ngx_http_cache_purge_state_match_local(
    ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_entry_t *identity, uint64_t now,
    ngx_http_cache_purge_match_t *match);
ngx_int_t ngx_http_cache_purge_state_match_url(
    ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_entry_t *identity, uint64_t now,
    ngx_http_cache_purge_match_t *match);
void ngx_http_cache_purge_state_collect(ngx_http_cache_purge_state_t *state,
    uint64_t now);

void ngx_http_cache_purge_state_stats(ngx_http_cache_purge_state_t *state,
    ngx_uint_t *rules, ngx_uint_t *messages, size_t *bytes);
void ngx_http_cache_purge_state_cleanup_stats(
    ngx_http_cache_purge_state_t *state, uint64_t stats[3]);

/* Cache manager access to shared state. */
void ngx_http_cache_purge_state_open(ngx_http_cache_purge_state_t *state);
void ngx_http_cache_purge_state_loaded(ngx_http_cache_purge_state_t *state);
void ngx_http_cache_purge_state_close(ngx_http_cache_purge_state_t *state);
ngx_uint_t ngx_http_cache_purge_state_drain(ngx_http_cache_purge_state_t *state,
    u_char id[16]);
ngx_uint_t ngx_http_cache_purge_state_pending(
    ngx_http_cache_purge_state_t *state);
void ngx_http_cache_purge_state_account(ngx_http_cache_purge_state_t *state,
    ngx_uint_t retained, ngx_uint_t failed);
void ngx_http_cache_purge_state_result(ngx_http_cache_purge_job_t *dst,
    const ngx_http_cache_purge_job_t *src);
ngx_int_t ngx_http_cache_purge_copy_job(ngx_http_cache_purge_work_t *work,
    const ngx_http_cache_purge_job_t *job);

typedef struct ngx_http_cache_purge_owner_s  ngx_http_cache_purge_owner_t;

/* Create the notification pipe in init_module, before workers fork. */
ngx_int_t ngx_http_cache_purge_channel_init(ngx_cycle_t *cycle,
    ngx_http_cache_purge_state_t *state);
void ngx_http_cache_purge_channel_close(void *data);
ngx_uint_t ngx_http_cache_purge_store_ready(
    ngx_http_cache_purge_state_t *state);
ngx_uint_t ngx_http_cache_purge_state_ready(
    ngx_http_cache_purge_state_t *state);
ngx_int_t ngx_http_cache_purge_owner_start(ngx_cycle_t *cycle,
    ngx_http_cache_purge_state_t *state, const ngx_str_t *path,
    const ngx_http_cache_rocksdb_options_t *options,
    ngx_http_file_cache_t **caches, ngx_uint_t count, ngx_msec_t propagation,
    ngx_uint_t threaded, ngx_http_cache_purge_owner_t **owner);
void ngx_http_cache_purge_owner_stop(ngx_http_cache_purge_owner_t *owner);

#if (NGX_EXPR)
#include <ngx_http_expr_module.h>
typedef ngx_array_t   ngx_http_cache_purge_value_t;
typedef ngx_array_t  *ngx_http_cache_purge_flag_t;
#else
typedef ngx_http_complex_value_t  ngx_http_cache_purge_value_t;
typedef ngx_flag_t                ngx_http_cache_purge_flag_t;
#endif

typedef enum {
    NGX_HTTP_CACHE_PURGE_MISC = 0,
    NGX_HTTP_CACHE_PURGE_NAMESPACE,
    NGX_HTTP_CACHE_PURGE_HOST,
    NGX_HTTP_CACHE_PURGE_KEYS
} ngx_http_cache_purge_key_e;


typedef enum {
    NGX_HTTP_CACHE_PURGE_TYPE = 0,
    NGX_HTTP_CACHE_PURGE_ACTION,
    NGX_HTTP_CACHE_PURGE_VALUES
} ngx_http_cache_purge_value_e;


typedef enum {
    NGX_HTTP_CACHE_PURGE_TAGS = 0,
    NGX_HTTP_CACHE_PURGE_OPERATION,
    NGX_HTTP_CACHE_PURGE_HEADERS,
    NGX_HTTP_CACHE_PURGE_GROUPS
} ngx_http_cache_purge_group_e;


typedef enum {
    NGX_HTTP_CACHE_PURGE_PROXY = 0,
    NGX_HTTP_CACHE_PURGE_FASTCGI,
    NGX_HTTP_CACHE_PURGE_SCGI,
    NGX_HTTP_CACHE_PURGE_UWSGI,
    NGX_HTTP_CACHE_PURGE_PROTOCOLS,

    NGX_HTTP_CACHE_PURGE_PROPAGATION = NGX_HTTP_CACHE_PURGE_PROTOCOLS,
    NGX_HTTP_CACHE_PURGE_IGNORE_PROPAGATION,
    NGX_HTTP_CACHE_PURGE_FLAGS
} ngx_http_cache_purge_flag_e;


typedef void (*ngx_http_cache_purge_finalize_pt)(ngx_http_request_t *r,
    ngx_int_t rc);
typedef ngx_int_t (*ngx_http_cache_purge_create_pt)(ngx_http_request_t *r);


typedef struct {
    ngx_buf_tag_t                     tag;
    ngx_http_cache_purge_create_pt    create;
    ngx_http_cache_purge_finalize_pt  finalize;
} ngx_http_cache_purge_upstream_t;


typedef struct {
    ngx_http_cache_purge_state_t      state;
    ngx_http_cache_purge_owner_t     *owner;
    ngx_path_t                       *path;
    ngx_shm_zone_t                   *zone;
    ngx_msec_t                        propagation;
    ngx_http_cache_rocksdb_options_t  options;
    ngx_array_t                       caches;
    ngx_array_t                       locations;
    ngx_int_t                         keys[NGX_HTTP_CACHE_PURGE_KEYS];
    ngx_http_complex_value_t          defaults[NGX_HTTP_CACHE_PURGE_VALUES];
    ngx_array_t                       groups[NGX_HTTP_CACHE_PURGE_GROUPS];
    ngx_http_cache_purge_upstream_t   upstream[NGX_HTTP_CACHE_PURGE_PROTOCOLS];
} ngx_http_cache_purge_main_conf_t;


typedef struct {
    ngx_http_cache_purge_value_t   *value[NGX_HTTP_CACHE_PURGE_VALUES];
    ngx_array_t                    *group[NGX_HTTP_CACHE_PURGE_GROUPS];
    ngx_http_cache_purge_flag_t     flag[NGX_HTTP_CACHE_PURGE_FLAGS];
    ngx_str_t                       api;
} ngx_http_cache_purge_loc_conf_t;


extern ngx_module_t  ngx_http_cache_purge_module;

#if (NGX_HTTP_CACHE_EARLY_GUARD_REQUIRED)
void ngx_http_cache_purge_early_id(const void *ns, size_t nslen,
    const void *url, size_t len, u_char *id);
ngx_int_t ngx_http_cache_purge_early_guard(ngx_http_request_t *r,
    time_t started, u_char *id);
#endif

ngx_int_t ngx_http_cache_key_get_url(ngx_http_request_t *r, ngx_str_t *value,
    ngx_str_t *host);
ngx_int_t ngx_http_cache_purge_guard_variable(ngx_http_request_t *r,
    ngx_http_variable_value_t *v, uintptr_t data);
ngx_int_t ngx_http_cache_purge_propagation_variable(ngx_http_request_t *r,
    ngx_http_variable_value_t *v, uintptr_t data);
ngx_int_t ngx_http_cache_purge_init_handlers(ngx_conf_t *cf);
ngx_int_t ngx_http_cache_purge_api_handler(ngx_http_request_t *r);
ngx_flag_t ngx_http_cache_purge_get_flag(ngx_http_request_t *r, ngx_uint_t n);
ngx_int_t ngx_http_cache_purge_get_value(ngx_http_request_t *r,
    ngx_http_cache_purge_value_e n,
    ngx_str_t *value);
ngx_int_t ngx_http_cache_purge_get_key(ngx_http_request_t *r,
    ngx_http_cache_purge_key_e n,
    ngx_str_t *value);
ngx_array_t *ngx_http_cache_purge_get_group(ngx_http_request_t *r,
    ngx_http_cache_purge_group_e n);
ngx_int_t ngx_http_cache_purge_get_pair(ngx_http_request_t *r,
    ngx_http_cache_purge_group_e n,
    ngx_str_t value[2]);
ngx_uint_t ngx_http_cache_purge_state_active(
    ngx_http_cache_purge_state_t *state);
ngx_uint_t ngx_http_cache_purge_state_filtering(
    ngx_http_cache_purge_state_t *state, uint64_t date);
ngx_uint_t ngx_http_cache_purge_state_complex(
    ngx_http_cache_purge_state_t *state);
ngx_uint_t ngx_http_cache_purge_state_tagged(
    ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now);


#endif /* _NGX_HTTP_CACHE_PURGE_H_INCLUDED_ */
