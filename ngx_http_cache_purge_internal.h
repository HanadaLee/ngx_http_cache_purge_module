
/*
 * Copyright (C) Hanada
 */


#ifndef _NGX_HTTP_CACHE_PURGE_INTERNAL_H_INCLUDED_
#define _NGX_HTTP_CACHE_PURGE_INTERNAL_H_INCLUDED_

#include <ngx_config.h>
#include <ngx_core.h>
#include "rocksdb/ngx_http_cache_rocksdb.h"


#define NGX_HTTP_CACHE_PURGE_TEXT          32768
#define NGX_HTTP_CACHE_PURGE_TAG_MAX       128
#define NGX_HTTP_CACHE_PURGE_TAG_SELECT    32
#define NGX_HTTP_CACHE_PURGE_TAG_LENGTH    1024
#define NGX_HTTP_CACHE_PURGE_TAG_LIST_MAX                                     \
    (NGX_HTTP_CACHE_PURGE_TAG_SELECT * (NGX_HTTP_CACHE_PURGE_TAG_LENGTH + 1)  \
        - 1)

/* Compact external index; no cache-file metadata or publication states. */
typedef struct ngx_http_cache_purge_catalog_s  ngx_http_cache_purge_catalog_t;
typedef struct ngx_http_cache_purge_scan_s     ngx_http_cache_purge_scan_t;

typedef enum {
    NGX_HTTP_CACHE_PURGE_SELECT_URL = 0,
    NGX_HTTP_CACHE_PURGE_SELECT_PREFIX,
    NGX_HTTP_CACHE_PURGE_SELECT_KEY,
    NGX_HTTP_CACHE_PURGE_SELECT_HOST,
    NGX_HTTP_CACHE_PURGE_SELECT_TAG
} ngx_http_cache_purge_select_type_e;


typedef struct {
    unsigned char                   id[24];
    unsigned char                   hash[16];
    uint64_t                        uniq;
    uint64_t                        created;
    uint64_t                        retain_until;
    ngx_http_cache_rocksdb_bytes_t  url;
    ngx_http_cache_rocksdb_bytes_t  host;
    ngx_http_cache_rocksdb_bytes_t  namespace_value;
    ngx_http_cache_rocksdb_bytes_t  misc;
    ngx_http_cache_rocksdb_bytes_t  root;
    ngx_http_cache_rocksdb_bytes_t  zone;
    ngx_http_cache_rocksdb_bytes_t  path;
    size_t                          tag_count;
    ngx_http_cache_rocksdb_bytes_t  tags[NGX_HTTP_CACHE_PURGE_TAG_MAX];
} ngx_http_cache_purge_entry_t;


typedef struct {
    ngx_http_cache_purge_select_type_e  type;
    unsigned                            host_scope;
    ngx_http_cache_rocksdb_bytes_t      value;
    ngx_http_cache_rocksdb_bytes_t      namespace_value;
    ngx_http_cache_rocksdb_bytes_t      misc;
    ngx_http_cache_rocksdb_bytes_t      host;
} ngx_http_cache_purge_select_t;


/* Persistent index and job records store integers in network byte order. */
static ngx_inline uint64_t
ngx_http_cache_purge_read_uint(const u_char *p, size_t length)
{
    uint64_t  value;

    value = 0;

    while (length--) {
        value = (value << 8) | *p++;
    }

    return value;
}


static ngx_inline u_char *
ngx_http_cache_purge_write_uint(u_char *p, uint64_t value, size_t length)
{
    while (length) {
        *p++ = (u_char) (value >> (--length * 8));
    }

    return p;
}


static ngx_inline int
ngx_http_cache_purge_bytes_equal(ngx_http_cache_rocksdb_bytes_t a,
    ngx_http_cache_rocksdb_bytes_t b)
{
    if (a.len != b.len || a.len == 0) {
        return a.len == b.len;
    }

    return ngx_memcmp(a.data, b.data, a.len) == 0;
}


static ngx_inline int
ngx_http_cache_purge_select_equal(const ngx_http_cache_purge_select_t *a,
    const ngx_http_cache_purge_select_t *b)
{
    return a->type == b->type && a->host_scope == b->host_scope
           && ngx_http_cache_purge_bytes_equal(a->value, b->value)
           && ngx_http_cache_purge_bytes_equal(a->namespace_value,
                                               b->namespace_value)
           && ngx_http_cache_purge_bytes_equal(a->misc, b->misc)
           && ngx_http_cache_purge_bytes_equal(a->host, b->host);
}


static ngx_inline int
ngx_http_cache_purge_select_tags(ngx_http_cache_rocksdb_bytes_t value,
    ngx_http_cache_rocksdb_bytes_t *tags, size_t *count, int text)
{
    size_t  i, start;

    *count = 0;

    if (value.len == 0 || value.data == NULL
        || value.len > NGX_HTTP_CACHE_PURGE_TAG_LIST_MAX)
    {
        return NGX_HTTP_CACHE_ROCKSDB_INVALID;
    }

    for (start = 0, i = 0; i <= value.len; i++) {
        if (i != value.len && value.data[i] != ',') {
            if (text && (value.data[i] == 0 || value.data[i] == '\r'
                         || value.data[i] == '\n'))
            {
                return NGX_HTTP_CACHE_ROCKSDB_INVALID;
            }

            continue;
        }

        if (i == start || i - start > NGX_HTTP_CACHE_PURGE_TAG_LENGTH
            || *count == NGX_HTTP_CACHE_PURGE_TAG_SELECT)
        {
            return NGX_HTTP_CACHE_ROCKSDB_INVALID;
        }

        tags[*count].data = value.data + start;
        tags[(*count)++].len = i - start;
        start = i + 1;
    }

    return 0;
}


int ngx_http_cache_purge_catalog_open(ngx_http_cache_rocksdb_t *store,
    ngx_log_t *log, ngx_http_cache_purge_catalog_t **catalog,
    ngx_http_cache_rocksdb_error_t *error);
void ngx_http_cache_purge_catalog_close(
    ngx_http_cache_purge_catalog_t *catalog);
int ngx_http_cache_purge_catalog_put(ngx_http_cache_purge_catalog_t *catalog,
    const ngx_http_cache_purge_entry_t *entry,
    ngx_http_cache_rocksdb_error_t *error);
/*
 * Entry strings are borrowed until the next catalog operation. Mutation
 * inputs must be caller-owned. The fixed id/hash members are copied.
 */
int ngx_http_cache_purge_catalog_get(ngx_http_cache_purge_catalog_t *catalog,
    const unsigned char id[24], ngx_http_cache_purge_entry_t *entry,
    ngx_http_cache_rocksdb_error_t *error);
typedef int (*ngx_http_cache_purge_check_pt)(void *data,
    const ngx_http_cache_purge_entry_t *entry,
    ngx_http_cache_rocksdb_error_t *error);
/*
 * Walk one configured root. Start with a zero bookmark; DONE ends the range.
 * A failed callback leaves that row for retry. Each call closes its snapshot.
 */
int ngx_http_cache_purge_catalog_walk(ngx_http_cache_purge_catalog_t *catalog,
    ngx_http_cache_rocksdb_bytes_t root, unsigned char after[24], size_t limit,
    ngx_http_cache_purge_check_pt check, void *data,
    ngx_http_cache_rocksdb_error_t *error);
int ngx_http_cache_purge_catalog_remove(
    ngx_http_cache_purge_catalog_t *catalog, const unsigned char id[24],
    uint64_t expected, ngx_http_cache_rocksdb_error_t *error);
int ngx_http_cache_purge_catalog_retain(
    ngx_http_cache_purge_catalog_t *catalog, const unsigned char id[24],
    uint64_t expected, uint64_t until, ngx_http_cache_rocksdb_error_t *error);
int ngx_http_cache_purge_catalog_collect(
    ngx_http_cache_purge_catalog_t *catalog, uint64_t now, size_t limit,
    size_t *removed, ngx_http_cache_rocksdb_error_t *error);
typedef int (*ngx_http_cache_purge_tag_pt)(void *data,
    ngx_http_cache_rocksdb_bytes_t tag);
int ngx_http_cache_purge_catalog_tags(ngx_http_cache_purge_catalog_t *catalog,
    const ngx_http_cache_purge_entry_t *identity,
    ngx_http_cache_purge_tag_pt handler, void *data,
    ngx_http_cache_rocksdb_error_t *error);
int ngx_http_cache_purge_scan_open(ngx_http_cache_purge_catalog_t *catalog,
    const ngx_http_cache_purge_select_t *selector,
    ngx_http_cache_rocksdb_bytes_t after, int retained, uint64_t now,
    ngx_http_cache_purge_scan_t **scan, ngx_http_cache_rocksdb_error_t *error);
/* Returns file identity and location, without selector strings or TAGs. */
int ngx_http_cache_purge_scan_next(ngx_http_cache_purge_scan_t *scan,
    ngx_http_cache_purge_entry_t *entry, ngx_http_cache_rocksdb_error_t *error);
ngx_http_cache_rocksdb_bytes_t ngx_http_cache_purge_scan_bookmark(
    ngx_http_cache_purge_scan_t *scan);
void ngx_http_cache_purge_scan_close(ngx_http_cache_purge_scan_t *scan);

/* Single-owner background jobs. All calls may block; never call on a HIT. */
typedef struct ngx_http_cache_purge_jobs_s  ngx_http_cache_purge_jobs_t;

typedef enum {
    NGX_HTTP_CACHE_PURGE_DELETE = 0,
    NGX_HTTP_CACHE_PURGE_INVALIDATE
} ngx_http_cache_purge_action_e;


typedef struct {
    unsigned char                   id[16];
    ngx_http_cache_purge_action_e   action;
    unsigned                        done;
    uint64_t                        issued;
    uint64_t                        retain_until;
    uint64_t                        visited;
    uint64_t                        affected;
    uint64_t                        skipped;
    uint32_t                        error;
    ngx_http_cache_purge_select_t   select;
    ngx_http_cache_rocksdb_bytes_t  bookmark;
} ngx_http_cache_purge_job_t;


/*
 * Apply one native file operation and arrange its native-node update.
 * NOT_FOUND means absent; CONFLICT means a replaced file was preserved.
 * DONE preserves a refreshed entry.
 * Other errors leave this entry pending for a later background retry.
 */
typedef int (*ngx_http_cache_purge_apply_pt)(void *data,
    const ngx_http_cache_purge_entry_t *entry, unsigned action,
    uint64_t issued, ngx_http_cache_rocksdb_error_t *error);

int ngx_http_cache_purge_jobs_open(ngx_http_cache_rocksdb_t *store,
    ngx_http_cache_purge_catalog_t *catalog, ngx_log_t *log,
    ngx_http_cache_purge_jobs_t **jobs, ngx_http_cache_rocksdb_error_t *error);
void ngx_http_cache_purge_jobs_close(ngx_http_cache_purge_jobs_t *jobs);

/*
 * Submit inputs are caller-owned. Returned strings are borrowed until the
 * next jobs operation. A duplicate does not restart work or extend retention.
 * Successful submission is durable; the caller must publish its shared rule
 * before returning 202 or starting background file processing.
 */
int ngx_http_cache_purge_job_submit(ngx_http_cache_purge_jobs_t *jobs,
    const ngx_http_cache_purge_job_t *job, ngx_http_cache_purge_job_t *accepted,
    ngx_http_cache_rocksdb_error_t *error);
int ngx_http_cache_purge_job_get(ngx_http_cache_purge_jobs_t *jobs,
    const unsigned char id[16], ngx_http_cache_purge_job_t *job,
    ngx_http_cache_rocksdb_error_t *error);
int ngx_http_cache_purge_job_next(ngx_http_cache_purge_jobs_t *jobs,
    const unsigned char *after, ngx_http_cache_purge_job_t *job,
    ngx_http_cache_rocksdb_error_t *error);
int ngx_http_cache_purge_job_step(ngx_http_cache_purge_jobs_t *jobs,
    const unsigned char id[16], uint64_t now, size_t limit,
    ngx_http_cache_purge_apply_pt apply, void *data,
    ngx_http_cache_purge_job_t *job, ngx_http_cache_rocksdb_error_t *error);

#endif /* _NGX_HTTP_CACHE_PURGE_INTERNAL_H_INCLUDED_ */
