
/*
 * Copyright (C) Hanada
 */


#include <ngx_config.h>
#include <ngx_core.h>
#include <ngx_http.h>
#include "ngx_http_cache_purge.h"


#ifndef NGX_EIO
#define NGX_EIO  EIO
#endif


/* The caller holds the native cache-zone mutex. */
static ngx_http_file_cache_node_t *ngx_http_cache_purge_native_lookup(
    ngx_http_file_cache_t *cache, const u_char *key);


static ngx_http_file_cache_node_t *
ngx_http_cache_purge_native_lookup(ngx_http_file_cache_t *cache,
    const u_char *key)
{
    ngx_int_t                    compare;
    ngx_rbtree_key_t             hash;
    ngx_rbtree_node_t           *node, *sentinel;
    ngx_http_file_cache_node_t  *file;

    ngx_memcpy(&hash, key, sizeof(hash));
    node = cache->sh->rbtree.root;
    sentinel = cache->sh->rbtree.sentinel;

    while (node != sentinel) {
        if (hash != node->key) {
            node = hash < node->key ? node->left : node->right;
            continue;
        }

        file = (ngx_http_file_cache_node_t *) node;
        compare = ngx_memcmp(key + sizeof(hash), file->key,
                             NGX_HTTP_CACHE_KEY_LEN - sizeof(hash));

        if (compare == 0) {
            return file;
        }

        node = compare < 0 ? node->left : node->right;
    }

    return NULL;
}


/* Read fill identity without retaining a node pointer or statting a file. */
ngx_int_t
ngx_http_cache_purge_native_identity(ngx_http_file_cache_t *cache,
    const u_char *key, ngx_file_uniq_t *uniq)
{
    ngx_int_t                    rc;
    ngx_http_file_cache_node_t  *file;

    *uniq = 0;
    rc = NGX_DECLINED;
    ngx_shmtx_lock(&cache->shpool->mutex);
    file = ngx_http_cache_purge_native_lookup(cache, key);

    if (file != NULL && file->exists && file->uniq != 0) {
        *uniq = file->uniq;
        rc = NGX_OK;
    }

    ngx_shmtx_unlock(&cache->shpool->mutex);

    return rc;
}


/* Node state is touched only by a worker, under the native cache-zone lock. */
ngx_int_t
ngx_http_cache_purge_native_node(ngx_http_file_cache_t *cache,
    const u_char *key, ngx_file_uniq_t expected,
    ngx_http_cache_purge_node_action_e action)
{
    ngx_int_t                    rc;
    ngx_http_file_cache_node_t  *file;

    ngx_shmtx_lock(&cache->shpool->mutex);
    file = ngx_http_cache_purge_native_lookup(cache, key);

    if (file == NULL || (expected != 0 && expected != file->uniq)) {
        ngx_shmtx_unlock(&cache->shpool->mutex);

        return NGX_DECLINED;
    }

    rc = NGX_OK;

    switch (action) {
    case NGX_HTTP_CACHE_PURGE_NODE_READ:
        rc = file->purged;
        break;

    case NGX_HTTP_CACHE_PURGE_NODE_INVALIDATE:
        file->valid_sec = 0;
        file->error = 0;
        file->purged = 1;
        break;

    case NGX_HTTP_CACHE_PURGE_NODE_DELETE:
        if (file->fs_size < 0 || file->fs_size > cache->sh->size) {
            rc = NGX_ERROR;
            break;
        }
        cache->sh->size -= file->fs_size;
        file->fs_size = 0;
        file->exists = 0;
        file->error = 0;
        file->purged = 0;
        break;

    case NGX_HTTP_CACHE_PURGE_NODE_CLEAR:
        file->purged = 0;
        break;

    case NGX_HTTP_CACHE_PURGE_NODE_CLEAR_ERROR:
        if (file->error) {
            file->error = 0;
            file->valid_sec = 0;
        }
        break;

    default:
        rc = NGX_ERROR;
        break;
    }

    ngx_shmtx_unlock(&cache->shpool->mutex);

    return rc;
}


/* These operations run in the background executor, never on a cache HIT. */
ngx_int_t
ngx_http_cache_purge_native_file(u_char *name, ngx_uint_t invalidate,
    ngx_file_uniq_t expected, uint64_t issued,
    ngx_http_cache_purge_native_file_t *result, ngx_log_t *log)
{
    size_t                        size;
    time_t                        expired;
    u_char                       *p;
    ssize_t                       n;
    ngx_int_t                     rc, mode;
    ngx_file_t                    file;
    ngx_file_info_t               info, link_info;
    ngx_http_file_cache_header_t  header;

    ngx_memzero(result, sizeof(*result));
    ngx_memzero(&file, sizeof(ngx_file_t));
    file.fd = NGX_INVALID_FILE;
    file.name.data = name;
    file.name.len = ngx_strlen(name);
    file.log = log;

    mode = invalidate ? NGX_FILE_RDWR : NGX_FILE_RDONLY;
    file.fd = ngx_open_file(name, mode|NGX_FILE_NONBLOCK|NGX_FILE_NOFOLLOW
                                  |O_CLOEXEC, NGX_FILE_OPEN, 0);

    if (file.fd == NGX_INVALID_FILE) {
        result->error = ngx_errno;

        return result->error == NGX_ENOENT ? NGX_DECLINED : NGX_ERROR;
    }

    rc = NGX_ERROR;

    if (ngx_fd_info(file.fd, &info) == NGX_FILE_ERROR) {
        result->error = ngx_errno;
        rc = NGX_ERROR;
        goto done;
    }

    if (!ngx_is_file(&info)) {
        result->error = NGX_EINVAL;
        rc = NGX_ERROR;
        goto done;
    }

    result->uniq = ngx_file_uniq(&info);
    result->size = ngx_file_fs_size(&info);

    if (expected != 0 && expected != result->uniq) {
        result->error = 0;
        rc = NGX_DECLINED;
        goto done;
    }

    if (invalidate || issued != 0) {
        p = (u_char *) &header;
        size = 0;

        while (size != sizeof(ngx_http_file_cache_header_t)) {
            n = ngx_read_file(&file, p + size,
                              sizeof(ngx_http_file_cache_header_t) - size,
                              (off_t) size);

            if (n > 0) {
                size += n;
                continue;
            }

            if (n < 0 && ngx_errno == NGX_EINTR) {
                continue;
            }

            if (n < 0) {
                result->error = ngx_errno;
                rc = NGX_ERROR;
                goto done;
            }

            if (invalidate) {
                result->error = NGX_EINVAL;
                rc = NGX_ERROR;
                goto done;
            }

            result->error = 0;
            rc = NGX_OK;
            goto check_path;
        }

        if (header.version != NGX_HTTP_CACHE_VERSION
            || header.header_start < sizeof(ngx_http_file_cache_header_t)
            || header.body_start < header.header_start
            || (off_t) header.body_start > ngx_file_size(&info))
        {
            if (invalidate) {
                result->error = NGX_EINVAL;
                rc = NGX_ERROR;
                goto done;
            }

            result->error = 0;
            rc = NGX_OK;
            goto check_path;
        }

        if (issued != 0 && header.date >= 0
            && (uint64_t) header.date >= issued)
        {
            rc = NGX_DONE;
            goto done;
        }
    }

check_path:

    if (ngx_link_info(name, &link_info) == NGX_FILE_ERROR) {
        result->error = ngx_errno;
        rc = result->error == NGX_ENOENT ? NGX_DECLINED : NGX_ERROR;
        goto done;
    }

    if (!ngx_is_file(&link_info) || link_info.st_dev != info.st_dev
        || ngx_file_uniq(&link_info) != result->uniq)
    {
        result->error = 0;
        rc = NGX_DECLINED;
        goto done;
    }

    if (!invalidate) {
        if (ngx_delete_file(name) == NGX_FILE_ERROR) {
            result->error = ngx_errno;
            rc = result->error == NGX_ENOENT ? NGX_DECLINED : NGX_ERROR;
            goto done;
        }

        result->error = 0;
        rc = NGX_OK;
        goto done;
    }

    expired = 0;
    n = ngx_write_file(&file, (u_char *) &expired, sizeof(time_t),
                       offsetof(ngx_http_file_cache_header_t, valid_sec));
    if (n != sizeof(time_t)) {
        result->error = n == NGX_ERROR ? ngx_errno : NGX_EIO;
        rc = NGX_ERROR;
        goto done;
    }

    result->error = 0;
    rc = NGX_OK;

done:

    if (file.fd != NGX_INVALID_FILE
        && ngx_close_file(file.fd) == NGX_FILE_ERROR && rc == NGX_OK)
    {
        result->error = ngx_errno;
        rc = NGX_ERROR;
    }

    return rc;
}
