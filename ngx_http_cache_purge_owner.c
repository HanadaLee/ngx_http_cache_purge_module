
/*
 * Copyright (C) Hanada
 */


#include "ngx_http_cache_purge.h"
#include <pthread.h>
#include <sched.h>


/* Single-process mode also works in builds without nginx thread pools. */
#if !(NGX_THREADS)
typedef pthread_mutex_t  ngx_thread_mutex_t;
typedef pthread_cond_t   ngx_thread_cond_t;

#define ngx_thread_mutex_create(m, log)   pthread_mutex_init(m, NULL)
#define ngx_thread_mutex_destroy(m, log)  pthread_mutex_destroy(m)
#define ngx_thread_mutex_lock(m, log)     pthread_mutex_lock(m)
#define ngx_thread_mutex_unlock(m, log)   pthread_mutex_unlock(m)
#define ngx_thread_cond_create(c, log)    pthread_cond_init(c, NULL)
#define ngx_thread_cond_destroy(c, log)   pthread_cond_destroy(c)
#define ngx_thread_cond_signal(c, log)    pthread_cond_signal(c)
#define ngx_thread_cond_wait(c, m, log)   pthread_cond_wait(c, m)
#endif


#define NGX_HTTP_CACHE_PURGE_FILE_BATCH     8
#define NGX_HTTP_CACHE_PURGE_TAG_BATCH      16

#define NGX_HTTP_CACHE_PURGE_OWNER_IDLE     0
#define NGX_HTTP_CACHE_PURGE_OWNER_QUEUED   1
#define NGX_HTTP_CACHE_PURGE_OWNER_RUNNING  2
#define NGX_HTTP_CACHE_PURGE_OWNER_DONE     3


/*
 * Production work runs in the native cache manager; single mode uses a thread.
 */
typedef struct {
    ngx_http_cache_rocksdb_bytes_t  root;
    ngx_http_cache_rocksdb_bytes_t  zone;
    u_char                          after[24];
} ngx_http_cache_purge_target_t;


typedef struct {
    ngx_uint_t       target;
    ngx_uint_t       action;
    ngx_file_uniq_t  uniq;
    u_char           hash[16];
} ngx_http_cache_purge_delta_t;


typedef enum {
    NGX_HTTP_CACHE_PURGE_OWNER_OPEN = 0,
    NGX_HTTP_CACHE_PURGE_OWNER_MESSAGE,
    NGX_HTTP_CACHE_PURGE_OWNER_NEXT,
    NGX_HTTP_CACHE_PURGE_OWNER_STEP,
    NGX_HTTP_CACHE_PURGE_OWNER_MAINTAIN,
    NGX_HTTP_CACHE_PURGE_OWNER_SWEEP
} ngx_http_cache_purge_operation_e;


struct ngx_http_cache_purge_owner_s {
    ngx_http_cache_purge_state_t     *state;
    ngx_http_file_cache_t           **caches;
    ngx_http_cache_purge_target_t    *targets;
    ngx_uint_t                        target_count;
    ngx_log_t                        *log;
    ngx_connection_t                 *connection;
    ngx_event_t                       timer;
    ngx_http_cache_purge_message_t   *ticket;
    ngx_msec_t                        next_at;
    ngx_msec_t                        maintain_at;
    ngx_msec_t                        sweep_at;
    ngx_msec_t                        sweep_deadline;
    ngx_msec_t                        propagation;
    ngx_uint_t                        sweep_target;
    ngx_uint_t                        sweep_count;
    ngx_uint_t                        opened;
    ngx_uint_t                        restoring;
    ngx_uint_t                        restored;
    ngx_uint_t                        pending;
    ngx_uint_t                        selected;
    ngx_uint_t                        after_set;
    ngx_uint_t                        quota;
    ngx_uint_t                        threaded;
    int                               last_error;

    pthread_t                         thread;
    ngx_thread_mutex_t                mutex;
    ngx_thread_cond_t                 condition;
    int                               phase;
    int                               stopping;
    ngx_http_cache_purge_operation_e  operation;
    int                               result;
    int                               notify_fd;
    int                               have_job;

    uint64_t                          now;
    u_char                            after[16];
    u_char                            current[16];
    char                             *path;
    ngx_http_cache_rocksdb_options_t  options;
    ngx_http_cache_rocksdb_t         *store;
    ngx_http_cache_purge_catalog_t   *catalog;
    ngx_http_cache_purge_jobs_t      *jobs;
    ngx_http_cache_purge_work_t      *work;
    ngx_http_cache_rocksdb_error_t    error;
    ngx_http_cache_purge_delta_t      changes[NGX_HTTP_CACHE_PURGE_FILE_BATCH];
    ngx_uint_t                        change_count;
    u_char                            tags[NGX_HTTP_CACHE_PURGE_TAG_BATCH]
                                          [NGX_HTTP_CACHE_PURGE_TAG_LENGTH];
};


static ngx_uint_t ngx_http_cache_purge_owner_idle(
    ngx_http_cache_purge_owner_t *o, ngx_uint_t count, ngx_msec_t deadline);
static ngx_int_t ngx_http_cache_purge_file_name(u_char *name,
    const ngx_http_cache_purge_entry_t *entry);
static int ngx_http_cache_purge_owner_check(void *data,
    const ngx_http_cache_purge_entry_t *entry,
    ngx_http_cache_rocksdb_error_t *error);
static int ngx_http_cache_purge_owner_file(void *data,
    const ngx_http_cache_purge_entry_t *entry, unsigned action,
    uint64_t issued, ngx_http_cache_rocksdb_error_t *error);
static int ngx_http_cache_purge_owner_result(ngx_http_cache_purge_owner_t *o,
    ngx_http_cache_purge_job_t *job);
static void ngx_http_cache_purge_owner_close(ngx_http_cache_purge_owner_t *o);
static void ngx_http_cache_purge_owner_match(ngx_http_cache_purge_owner_t *o);
static int ngx_http_cache_purge_add_tag(void *data,
    ngx_http_cache_rocksdb_bytes_t tag);
static int ngx_http_cache_purge_owner_records(ngx_http_cache_purge_owner_t *o);
static int ngx_http_cache_purge_owner_execute(ngx_http_cache_purge_owner_t *o);
static void *ngx_http_cache_purge_owner_thread(void *data);
static void ngx_http_cache_purge_owner_deliver(ngx_http_cache_purge_owner_t *o);
static void ngx_http_cache_purge_owner_drive(ngx_http_cache_purge_owner_t *o);
static void ngx_http_cache_purge_owner_read_handler(ngx_event_t *event);
static void ngx_http_cache_purge_owner_timer_handler(ngx_event_t *event);
static void ngx_http_cache_purge_owner_exit(void);


static ngx_http_cache_purge_owner_t  *ngx_http_cache_purge_manager_owner;


ngx_int_t
ngx_http_cache_purge_channel_init(ngx_cycle_t *cycle,
    ngx_http_cache_purge_state_t *state)
{
    ngx_pool_cleanup_t  *cleanup;

    if (pipe(state->channel) == -1) {
        return NGX_ERROR;
    }

    if (ngx_nonblocking(state->channel[0]) == -1
        || ngx_nonblocking(state->channel[1]) == -1
        || fcntl(state->channel[0], F_SETFD, FD_CLOEXEC) == -1
        || fcntl(state->channel[1], F_SETFD, FD_CLOEXEC) == -1)
    {
        ngx_http_cache_purge_channel_close(state);

        return NGX_ERROR;
    }

    cleanup = ngx_pool_cleanup_add(cycle->pool, 0);

    if (cleanup == NULL) {
        ngx_http_cache_purge_channel_close(state);

        return NGX_ERROR;
    }

    cleanup->handler = ngx_http_cache_purge_channel_close;
    cleanup->data = state;

    return NGX_OK;
}


void
ngx_http_cache_purge_channel_close(void *data)
{
    ngx_uint_t                     i;
    ngx_http_cache_purge_state_t  *state;

    state = data;

    for (i = 0; i < 2; i++) {
        if (state->channel[i] != -1) {
            (void) ngx_close_file(state->channel[i]);
            state->channel[i] = -1;
        }
    }
}


static ngx_uint_t
ngx_http_cache_purge_owner_idle(ngx_http_cache_purge_owner_t *o,
    ngx_uint_t count, ngx_msec_t deadline)
{
    ngx_uint_t  queued;

    ngx_time_update();
    queued = ngx_http_cache_purge_state_pending(o->state);

    return !queued
           && (count == 0
               || (ngx_msec_int_t) (ngx_current_msec - deadline) < 0);
}


static ngx_int_t
ngx_http_cache_purge_file_name(u_char *name,
    const ngx_http_cache_purge_entry_t *entry)
{
    u_char  *p;

    if (entry->root.len > NGX_MAX_PATH - 2
        || entry->path.len > NGX_MAX_PATH - 2 - entry->root.len)
    {
        return NGX_ERROR;
    }

    p = ngx_cpymem(name, entry->root.data, entry->root.len);
    *p++ = '/';
    p = ngx_cpymem(p, entry->path.data, entry->path.len);
    *p = '\0';

    return NGX_OK;
}


static int
ngx_http_cache_purge_owner_check(void *data,
    const ngx_http_cache_purge_entry_t *entry,
    ngx_http_cache_rocksdb_error_t *error)
{
    ngx_http_cache_purge_owner_t  *o = data;

    int              rc;
    ngx_uint_t       retained, failed;
    ngx_file_info_t  info;
    u_char           name[NGX_MAX_PATH];

    if (!ngx_http_cache_purge_owner_idle(o, o->sweep_count, o->sweep_deadline))
    {
        return NGX_HTTP_CACHE_ROCKSDB_BUSY;
    }

    o->sweep_count++;

    if (entry->retain_until != 0) {
        return 0;
    }

    if (ngx_http_cache_purge_file_name(name, entry) != NGX_OK) {
        error->code = NGX_HTTP_CACHE_ROCKSDB_INVALID;
        ngx_cpystrn((u_char *) error->message,
                    (u_char *) "invalid cache index cleanup path",
                    sizeof(error->message));

        return NGX_HTTP_CACHE_ROCKSDB_INVALID;
    }

    rc = 0;
    retained = failed = 0;

    if (ngx_link_info(name, &info) == NGX_FILE_ERROR) {
        if (ngx_errno == NGX_ENOENT) {
            rc = ngx_http_cache_purge_catalog_retain(
                o->catalog, entry->id, entry->uniq,
                o->now + (o->propagation + 999) / 1000, error);
            retained = rc == 0;
            failed = rc != 0;

        } else {
            failed = 1;
        }
    }

    ngx_http_cache_purge_state_account(o->state, retained, failed);

    return rc;
}


static int
ngx_http_cache_purge_owner_file(void *data,
    const ngx_http_cache_purge_entry_t *entry, unsigned action,
    uint64_t issued, ngx_http_cache_rocksdb_error_t *error)
{
    ngx_int_t                           rc;
    ngx_uint_t                          i;
    ngx_http_cache_purge_delta_t       *delta;
    ngx_http_cache_purge_owner_t       *o;
    ngx_http_cache_purge_native_file_t  file;
    u_char                              name[NGX_MAX_PATH];

    o = data;

    for (i = 0; i < o->target_count; i++) {
        if (ngx_http_cache_purge_bytes_equal(entry->root, o->targets[i].root)
            && ngx_http_cache_purge_bytes_equal(entry->zone,
                                                o->targets[i].zone))
        {
            break;
        }
    }

    if (i == o->target_count
        || o->change_count == NGX_HTTP_CACHE_PURGE_FILE_BATCH
        || ngx_http_cache_purge_file_name(name, entry) != NGX_OK)
    {
        error->code = NGX_HTTP_CACHE_ROCKSDB_INVALID;
        ngx_cpystrn((u_char *) error->message,
                    (u_char *) "purge file has an unknown cache root/zone "
                               "or invalid path",
                    sizeof(error->message));

        return error->code;
    }

    rc = ngx_http_cache_purge_native_file(
        name, action == NGX_HTTP_CACHE_PURGE_INVALIDATE,
        (ngx_file_uniq_t) entry->uniq, issued, &file, o->log);

    if (rc == NGX_DONE) {
        return NGX_HTTP_CACHE_ROCKSDB_DONE;
    }

    if (rc == NGX_ERROR) {
        error->code = NGX_HTTP_CACHE_ROCKSDB_IO;
        ngx_snprintf((u_char *) error->message, sizeof(error->message),
                     "native cache file operation failed: errno %d%Z",
                     file.error);

        return error->code;
    }

    if (rc == NGX_DECLINED && file.error != NGX_ENOENT) {
        return NGX_HTTP_CACHE_ROCKSDB_CONFLICT;
    }

    delta = &o->changes[o->change_count++];
    delta->target = i;
    delta->uniq = (ngx_file_uniq_t) entry->uniq;
    ngx_memcpy(delta->hash, entry->hash, sizeof(delta->hash));
    delta->action =
        rc == NGX_DECLINED || action == NGX_HTTP_CACHE_PURGE_DELETE ?
            NGX_HTTP_CACHE_PURGE_NODE_DELETE :
            NGX_HTTP_CACHE_PURGE_NODE_INVALIDATE;

    return rc == NGX_DECLINED ? NGX_HTTP_CACHE_ROCKSDB_NOT_FOUND : 0;
}


static int
ngx_http_cache_purge_owner_result(ngx_http_cache_purge_owner_t *o,
    ngx_http_cache_purge_job_t *job)
{
    if (ngx_http_cache_purge_copy_job(o->work, job) != NGX_OK) {
        return NGX_HTTP_CACHE_ROCKSDB_LIMIT;
    }

    o->have_job = 1;

    return 0;
}


static void
ngx_http_cache_purge_owner_close(ngx_http_cache_purge_owner_t *o)
{
    ngx_http_cache_purge_jobs_close(o->jobs);
    ngx_http_cache_purge_catalog_close(o->catalog);
    o->jobs = NULL;
    o->catalog = NULL;

    if (o->store != NULL) {
        (void) ngx_http_cache_rocksdb_close(&o->store, NULL);
    }
}


static void
ngx_http_cache_purge_owner_match(ngx_http_cache_purge_owner_t *o)
{
    ngx_http_cache_purge_match_t  match, *result;

    (void) ngx_http_cache_purge_state_match(o->state, &o->work->data.entry,
                                            o->now, &match);
    result = &o->work->match;
    result->delete_before =
        ngx_max(result->delete_before, match.delete_before);
    result->invalidate_before =
        ngx_max(result->invalidate_before, match.invalidate_before);
    result->propagate_delete =
        ngx_max(result->propagate_delete, match.propagate_delete);
    result->propagate_invalidate =
        ngx_max(result->propagate_invalidate, match.propagate_invalidate);
    o->work->data.entry.tag_count = 0;
}


static int
ngx_http_cache_purge_add_tag(void *data, ngx_http_cache_rocksdb_bytes_t tag)
{
    ngx_http_cache_purge_owner_t  *o = data;

    size_t                         i;
    ngx_http_cache_purge_entry_t  *entry;

    /* The catalog reuses its dictionary buffer on the next iteration. */
    entry = &o->work->data.entry;
    i = entry->tag_count++;
    ngx_memcpy(o->tags[i], tag.data, tag.len);
    entry->tags[i].data = o->tags[i];
    entry->tags[i].len = tag.len;

    if (entry->tag_count == NGX_HTTP_CACHE_PURGE_TAG_BATCH) {
        ngx_http_cache_purge_owner_match(o);
    }

    return 0;
}


static int
ngx_http_cache_purge_owner_records(ngx_http_cache_purge_owner_t *o)
{
    int         rc;
    ngx_uint_t  i;

    for (i = 0; /* void */; i++) {
        rc = ngx_http_cache_purge_catalog_put(o->catalog, &o->work->data.entry,
                                              &o->error);
        ngx_http_cache_purge_state_complete(o->state, o->ticket, rc, NULL);
        o->ticket = NULL;

        if (rc != 0 || i == 15) {
            return rc;
        }

        if (ngx_http_cache_purge_state_take(o->state, o->work, &o->ticket, 1)
            != NGX_OK)
        {
            return 0;
        }
    }
}


static int
ngx_http_cache_purge_owner_execute(ngx_http_cache_purge_owner_t *o)
{
    int                             rc, copied;
    size_t                          removed;
    ngx_msec_t                      deadline;
    ngx_uint_t                      i;
    ngx_http_cache_purge_job_t      job;
    ngx_http_cache_purge_target_t  *target;

    ngx_memzero(&o->error, sizeof(o->error));
    ngx_memzero(&job, sizeof(job));
    o->have_job = 0;
    o->change_count = 0;
    rc = 0;

    switch (o->operation) {
    case NGX_HTTP_CACHE_PURGE_OWNER_OPEN:
        rc = ngx_http_cache_rocksdb_open(o->path, &o->options, &o->store,
                                         &o->error);
        if (rc == 0) {
            rc = ngx_http_cache_purge_catalog_open(o->store, o->log,
                                                   &o->catalog, &o->error);
        }

        if (rc == 0) {
            rc = ngx_http_cache_purge_jobs_open(o->store, o->catalog, o->log,
                                                &o->jobs, &o->error);
        }

        if (rc != 0) {
            ngx_http_cache_purge_owner_close(o);
        }

        return rc;

    case NGX_HTTP_CACHE_PURGE_OWNER_MESSAGE:
        if (o->work->type == NGX_HTTP_CACHE_PURGE_LOOKUP) {
            ngx_memzero(&o->work->match, sizeof(o->work->match));

            o->work->data.entry.tag_count = 0;
            rc = ngx_http_cache_purge_catalog_tags(o->catalog,
                                                   &o->work->data.entry,
                                                   ngx_http_cache_purge_add_tag,
                                                   o, &o->error);
            if (rc == 0 && o->work->data.entry.tag_count) {
                ngx_http_cache_purge_owner_match(o);
            }

            return rc;
        }

        if (o->work->type == NGX_HTTP_CACHE_PURGE_RECORD) {
            return ngx_http_cache_purge_owner_records(o);
        }

        if (o->work->type == NGX_HTTP_CACHE_PURGE_SUBMIT) {
            rc = ngx_http_cache_purge_job_submit(o->jobs, &o->work->data.job,
                                                 &job, &o->error);

        } else {
            rc = ngx_http_cache_purge_job_get(o->jobs, o->work->data.job.id,
                                              &job, &o->error);
        }

        if (rc == 0) {
            ngx_http_cache_purge_state_result(&o->work->data.job, &job);
            o->have_job = 1;
        }

        return rc;

    case NGX_HTTP_CACHE_PURGE_OWNER_NEXT:
        rc = ngx_http_cache_purge_job_next(
            o->jobs, o->after_set ? o->after : NULL, &job, &o->error);
        if (rc == 0) {
            rc = ngx_http_cache_purge_owner_result(o, &job);
        }

        return rc;

    case NGX_HTTP_CACHE_PURGE_OWNER_STEP:
        rc = ngx_http_cache_purge_job_step(
            o->jobs, o->current, o->now, NGX_HTTP_CACHE_PURGE_FILE_BATCH,
            ngx_http_cache_purge_owner_file, o, &job, &o->error);
        if (job.issued != 0) {
            copied = ngx_http_cache_purge_owner_result(o, &job);

            if (copied != 0) {
                rc = copied;
            }
        }

        return rc;

    case NGX_HTTP_CACHE_PURGE_OWNER_MAINTAIN:
        deadline = ngx_current_msec + 5;
        for (i = 0; i < 32 && ngx_http_cache_purge_owner_idle(o, i, deadline);
             i++)
        {
            rc = ngx_http_cache_purge_catalog_collect(o->catalog, o->now, 1,
                                                      &removed, &o->error);

            if (rc != 0 || removed == 0) {
                break;
            }
        }

        if (rc == 0) {
            rc = ngx_http_cache_rocksdb_sync(o->store, &o->error);
        }

        return rc;

    case NGX_HTTP_CACHE_PURGE_OWNER_SWEEP:
        target = &o->targets[o->sweep_target];
        o->sweep_count = 0;
        o->sweep_deadline = ngx_current_msec + 5;
        return ngx_http_cache_purge_catalog_walk(
            o->catalog, target->root, target->after,
            NGX_HTTP_CACHE_PURGE_FILE_BATCH, ngx_http_cache_purge_owner_check,
            o, &o->error);
    }

    return NGX_HTTP_CACHE_ROCKSDB_INVALID;
}


static void *
ngx_http_cache_purge_owner_thread(void *data)
{
    sigset_t                       set;
    struct sched_param             priority;
    ngx_http_cache_purge_owner_t  *o;

    o = data;
    sigfillset(&set);
    sigdelset(&set, SIGILL);
    sigdelset(&set, SIGFPE);
    sigdelset(&set, SIGSEGV);
    sigdelset(&set, SIGBUS);
    (void) pthread_sigmask(SIG_BLOCK, &set, NULL);
    (void) setpriority(PRIO_PROCESS, 0, 10);
    ngx_memzero(&priority, sizeof(priority));
    (void) pthread_setschedparam(pthread_self(), SCHED_BATCH, &priority);

    (void) ngx_thread_mutex_lock(&o->mutex, o->log);

    for ( ;; ) {
        while (o->phase != NGX_HTTP_CACHE_PURGE_OWNER_QUEUED && !o->stopping) {
            if (ngx_thread_cond_wait(&o->condition, &o->mutex, o->log)
                != NGX_OK)
            {
                o->stopping = 1;
            }
        }

        if (o->phase != NGX_HTTP_CACHE_PURGE_OWNER_QUEUED && o->stopping) {
            break;
        }

        o->phase = NGX_HTTP_CACHE_PURGE_OWNER_RUNNING;
        (void) ngx_thread_mutex_unlock(&o->mutex, o->log);
        o->result = ngx_http_cache_purge_owner_execute(o);
        (void) ngx_thread_mutex_lock(&o->mutex, o->log);
        o->phase = NGX_HTTP_CACHE_PURGE_OWNER_DONE;
        (void) ngx_thread_mutex_unlock(&o->mutex, o->log);

        if (ngx_write_fd(o->notify_fd, "d", 1) == NGX_ERROR
            && ngx_errno != NGX_EAGAIN)
        {
            ngx_log_error(NGX_LOG_WARN, o->log, ngx_errno,
                          "cache purge completion notification failed");
        }

        (void) ngx_thread_mutex_lock(&o->mutex, o->log);
    }

    (void) ngx_thread_mutex_unlock(&o->mutex, o->log);
    ngx_http_cache_purge_owner_close(o);

    return NULL;
}


static void
ngx_http_cache_purge_owner_deliver(ngx_http_cache_purge_owner_t *o)
{
    ngx_int_t                      rc;
    ngx_uint_t                     i, nodes_ok;
    ngx_http_cache_purge_job_t    *job;
    ngx_http_cache_purge_delta_t  *delta;

    nodes_ok = 1;

    for (i = 0; i < o->change_count; i++) {
        delta = &o->changes[i];
        rc = ngx_http_cache_purge_native_node(
            o->caches[delta->target], delta->hash, delta->uniq, delta->action);

        if (rc == NGX_ERROR) {
            nodes_ok = 0;
            ngx_log_error(NGX_LOG_ALERT, o->log, 0,
                          "cache purge native node accounting failed");
        }
    }

    if (o->result != 0 && o->result != NGX_HTTP_CACHE_ROCKSDB_DONE
        && o->result != NGX_HTTP_CACHE_ROCKSDB_NOT_FOUND
        && o->result != NGX_HTTP_CACHE_ROCKSDB_BUSY
        && o->last_error != o->result)
    {
        ngx_log_error(NGX_LOG_WARN, o->log, 0,
                      "cache purge background error %d: %s", o->result,
                      o->error.message);
    }

    o->last_error = o->result;
    job = o->have_job ? &o->work->data.job : NULL;

    switch (o->operation) {
    case NGX_HTTP_CACHE_PURGE_OWNER_OPEN:
        o->opened = o->result == 0;
        o->next_at = ngx_current_msec;
        if (o->result == NGX_HTTP_CACHE_ROCKSDB_BUSY) {
            /* The previous owner releases the lock during the handoff. */
            o->next_at += ngx_http_cache_purge_store_ready(o->state) ? 25 : 100;

        } else if (!o->opened) {
            o->next_at += 1000;
        }

        if (o->opened) {
            o->restoring = 1;
            o->pending = 1;
            ngx_http_cache_purge_state_open(o->state);
        }
        break;

    case NGX_HTTP_CACHE_PURGE_OWNER_MESSAGE:
        if (o->ticket != NULL) {
            ngx_http_cache_purge_state_complete(
                o->state, o->ticket, o->result,
                o->work->type == NGX_HTTP_CACHE_PURGE_LOOKUP ?
                    (const void *) &o->work->match :
                    (const void *) job);
            o->ticket = NULL;
        }

        if (o->result == 0 && job != NULL && !job->done) {
            o->pending = 1;
        }
        break;

    case NGX_HTTP_CACHE_PURGE_OWNER_NEXT:
        if (o->result == 0 && job != NULL) {
            rc = ngx_http_cache_purge_state_install(o->state, job);

            if (rc == NGX_BUSY && o->restoring) {
                o->selected = ngx_http_cache_purge_state_drain(o->state,
                                                               o->current);
                o->next_at = ngx_current_msec + (o->selected ? 0 : 100);
                break;
            }

            if (rc != NGX_OK) {
                o->next_at = ngx_current_msec + 1000;
                break;
            }

            if (o->restoring) {
                o->restored = 1;
                ngx_memcpy(o->after, job->id, 16);
                o->after_set = 1;

            } else {
                ngx_memcpy(o->current, job->id, 16);
                o->selected = 1;
            }

        } else if (o->result == NGX_HTTP_CACHE_ROCKSDB_DONE) {
            if (o->restoring) {
                o->restoring = 0;
                o->pending = o->restored;
                ngx_http_cache_purge_state_loaded(o->state);

            } else if (!o->after_set) {
                o->pending = 0;
            }

            o->after_set = 0;

        } else {
            o->next_at = ngx_current_msec + 1000;
        }
        break;

    case NGX_HTTP_CACHE_PURGE_OWNER_STEP:
        if (job != NULL && job->done && nodes_ok) {
            ngx_http_cache_purge_state_finish(o->state, job->id);
        }

        if (!o->restoring) {
            ngx_memcpy(o->after, o->current, 16);
            o->after_set = 1;
        }

        o->selected = 0;
        /* File cleanup may be slow; foreground workers must keep running. */
        o->next_at = ngx_current_msec + (o->result == 0 ? 50 : 1000);
        break;

    case NGX_HTTP_CACHE_PURGE_OWNER_MAINTAIN:
        o->maintain_at = ngx_current_msec + 1000;
        break;

    case NGX_HTTP_CACHE_PURGE_OWNER_SWEEP:
        if (o->result == NGX_HTTP_CACHE_ROCKSDB_DONE) {
            ngx_memzero(o->targets[o->sweep_target].after, 24);
            o->sweep_target = (o->sweep_target + 1) % o->target_count;
        }
        o->sweep_at =
            ngx_current_msec
            + (o->result == 0 || o->result == NGX_HTTP_CACHE_ROCKSDB_BUSY ?
                   250 :
                   1000);
        break;
    }
}


static void
ngx_http_cache_purge_owner_drive(ngx_http_cache_purge_owner_t *o)
{
    int             operation;
    ngx_int_t       rc;
    ngx_msec_t      delay;
    ngx_uint_t      complete, queued;
    ngx_msec_int_t  retry;

    if (o->timer.timer_set) {
        ngx_del_timer(&o->timer);
    }

    if (o->threaded) {
        (void) ngx_thread_mutex_lock(&o->mutex, o->log);
        complete = o->phase == NGX_HTTP_CACHE_PURGE_OWNER_DONE;

        if (complete) {
            o->phase = NGX_HTTP_CACHE_PURGE_OWNER_IDLE;
        }

        rc = (o->phase == NGX_HTTP_CACHE_PURGE_OWNER_IDLE) ? NGX_OK
                                                            : NGX_AGAIN;
        (void) ngx_thread_mutex_unlock(&o->mutex, o->log);

        if (complete) {
            ngx_http_cache_purge_owner_deliver(o);
        }

        if (rc != NGX_OK) {
            ngx_add_timer(&o->timer, 100);

            return;
        }
    }

    ngx_http_cache_purge_state_collect(o->state, (uint64_t) ngx_time());
    operation = -1;

    if (!o->opened) {
        if ((ngx_msec_int_t) (ngx_current_msec - o->next_at) >= 0) {
            operation = NGX_HTTP_CACHE_PURGE_OWNER_OPEN;
        }

    } else if ((ngx_msec_int_t) (ngx_current_msec - o->maintain_at) >= 0) {
        operation = NGX_HTTP_CACHE_PURGE_OWNER_MAINTAIN;

    } else if (o->pending && o->quota >= (o->restoring ? 1U : 16U)
               && (ngx_msec_int_t) (ngx_current_msec - o->next_at) >= 0)
    {
        operation = o->selected ? NGX_HTTP_CACHE_PURGE_OWNER_STEP :
                                  NGX_HTTP_CACHE_PURGE_OWNER_NEXT;
        o->quota = 0;

    } else if (ngx_http_cache_purge_state_take(o->state, o->work, &o->ticket, 0)
               == NGX_OK)
    {
        operation = NGX_HTTP_CACHE_PURGE_OWNER_MESSAGE;
        o->quota++;

    } else if (o->pending
               && (ngx_msec_int_t) (ngx_current_msec - o->next_at) >= 0)
    {
        operation = o->selected ? NGX_HTTP_CACHE_PURGE_OWNER_STEP :
                                  NGX_HTTP_CACHE_PURGE_OWNER_NEXT;
        o->quota = 0;

    } else if (!o->pending && o->target_count != 0
               && (ngx_msec_int_t) (ngx_current_msec - o->sweep_at) >= 0)
    {
        operation = NGX_HTTP_CACHE_PURGE_OWNER_SWEEP;
    }

    if (operation != -1) {
        o->operation = operation;
        o->now = (uint64_t) ngx_time();

        if (o->threaded) {
            (void) ngx_thread_mutex_lock(&o->mutex, o->log);
            o->phase = NGX_HTTP_CACHE_PURGE_OWNER_QUEUED;
            (void) ngx_thread_cond_signal(&o->condition, o->log);
            (void) ngx_thread_mutex_unlock(&o->mutex, o->log);

        } else {
            o->result = ngx_http_cache_purge_owner_execute(o);

            if (o->store != NULL && ngx_http_cache_purge_manager_owner == NULL)
            {
                /* Register after RocksDB initializes its process globals. */

                if (atexit(ngx_http_cache_purge_owner_exit) != 0) {
                    ngx_log_error(NGX_LOG_ALERT, o->log, 0,
                                  "cache purge manager cleanup failed");
                    ngx_http_cache_purge_owner_close(o);
                    exit(2);
                }

                ngx_http_cache_purge_manager_owner = o;
            }

            ngx_http_cache_purge_owner_deliver(o);
        }
    }

    delay = o->pending ? 10 : 100;

    if (operation != -1 && !o->threaded) {
        queued = ngx_http_cache_purge_state_pending(o->state);

        if (queued
            || (o->pending
                && (ngx_msec_int_t) (ngx_current_msec - o->next_at) >= 0)
            || (!o->pending && o->target_count != 0
                && (ngx_msec_int_t) (ngx_current_msec - o->sweep_at) >= 0))
        {
            delay = 1;
        }
    }

    if (!o->opened) {
        retry = (ngx_msec_int_t) (o->next_at - ngx_current_msec);
        if (retry > 0 && (ngx_msec_t) retry < delay) {
            delay = (ngx_msec_t) retry;
        }
    }

    ngx_add_timer(&o->timer, delay);
}


static void
ngx_http_cache_purge_owner_read_handler(ngx_event_t *event)
{
    ssize_t                        n;
    ngx_connection_t              *c;
    ngx_http_cache_purge_owner_t  *o;
    u_char                         buffer[256];

    c = event->data;
    o = c->data;

    do {
        n = ngx_read_fd(c->fd, buffer, sizeof(buffer));
    } while (n > 0 || (n == -1 && ngx_errno == NGX_EINTR));

    (void) ngx_handle_read_event(event, 0);
    ngx_http_cache_purge_owner_drive(o);
}


static void
ngx_http_cache_purge_owner_timer_handler(ngx_event_t *event)
{
    ngx_http_cache_purge_owner_drive(event->data);
}


ngx_int_t
ngx_http_cache_purge_owner_start(ngx_cycle_t *cycle,
    ngx_http_cache_purge_state_t *state, const ngx_str_t *path,
    const ngx_http_cache_rocksdb_options_t *options,
    ngx_http_file_cache_t **caches, ngx_uint_t count, ngx_msec_t propagation,
    ngx_uint_t threaded, ngx_http_cache_purge_owner_t **out)
{
    int                              rc;
    u_char                          *p;
    ngx_uint_t                       i, j;
    pthread_attr_t                   attr;
    ngx_http_cache_purge_owner_t    *o;
    ngx_http_cache_rocksdb_bytes_t  *field;
    ngx_str_t                        names[2];

    *out = NULL;
    o = ngx_pcalloc(cycle->pool, sizeof(*o));

    if (o == NULL) {
        return NGX_ERROR;
    }

    o->state = state;
    o->threaded = threaded;
    o->log = cycle->log;
    o->options = *options;
    o->propagation = propagation;
    o->notify_fd = state->channel[1];
    o->next_at = ngx_current_msec;
    o->maintain_at = ngx_current_msec + 1000;
    o->sweep_at = ngx_current_msec + 1000;
    o->path = ngx_pnalloc(cycle->pool, path->len + 1);
    o->targets = ngx_pcalloc(cycle->pool, count * sizeof(*o->targets));
    o->caches = ngx_palloc(cycle->pool, count * sizeof(*o->caches));

    if (o->path == NULL || o->targets == NULL || o->caches == NULL) {
        return NGX_ERROR;
    }

    ngx_memcpy(o->path, path->data, path->len);
    o->path[path->len] = 0;
    o->target_count = count;

    for (i = 0; i < count; i++) {
        o->caches[i] = caches[i];
        names[0] = caches[i]->path->name;
        names[1] = caches[i]->shm_zone->shm.name;

        for (j = 0; j < 2; j++) {
            field = j ? &o->targets[i].zone : &o->targets[i].root;
            p = ngx_pnalloc(cycle->pool, names[j].len);

            if (p == NULL) {
                return NGX_ERROR;
            }

            ngx_memcpy(p, names[j].data, names[j].len);
            field->data = p;
            field->len = names[j].len;
        }
    }

    o->work = ngx_alloc(NGX_HTTP_CACHE_PURGE_MESSAGE_MAX, cycle->log);

    if (o->work == NULL) {
        return NGX_ERROR;
    }

    if (threaded) {
        if (ngx_thread_mutex_create(&o->mutex, o->log) != NGX_OK) {
            ngx_free(o->work);

            return NGX_ERROR;
        }

        if (ngx_thread_cond_create(&o->condition, o->log) != NGX_OK) {
            (void) ngx_thread_mutex_destroy(&o->mutex, o->log);
            ngx_free(o->work);

            return NGX_ERROR;
        }

        if (pthread_attr_init(&attr) != 0) {
            goto failed;
        }

        rc = pthread_attr_setstacksize(&attr, 1024 * 1024);

        if (rc == 0) {
            rc = pthread_create(&o->thread, &attr,
                                ngx_http_cache_purge_owner_thread, o);
        }

        pthread_attr_destroy(&attr);

        if (rc != 0) {
            goto failed;
        }
    }

    o->connection = ngx_get_connection(state->channel[0], cycle->log);

    if (o->connection == NULL) {
        ngx_http_cache_purge_owner_stop(o);

        return NGX_ERROR;
    }

    o->connection->data = o;
    o->connection->read->handler = ngx_http_cache_purge_owner_read_handler;
    o->connection->read->log = cycle->log;
    o->timer.data = o;
    o->timer.handler = ngx_http_cache_purge_owner_timer_handler;
    o->timer.log = cycle->log;
    o->timer.cancelable = 1;

    if (ngx_handle_read_event(o->connection->read, 0) != NGX_OK) {
        ngx_http_cache_purge_owner_stop(o);

        return NGX_ERROR;
    }

    *out = o;
    ngx_http_cache_purge_owner_drive(o);

    return NGX_OK;

failed:

    (void) ngx_thread_cond_destroy(&o->condition, o->log);
    (void) ngx_thread_mutex_destroy(&o->mutex, o->log);
    ngx_free(o->work);

    return NGX_ERROR;
}


void
ngx_http_cache_purge_owner_stop(ngx_http_cache_purge_owner_t *o)
{
    if (o == NULL) {
        return;
    }

    if (o == ngx_http_cache_purge_manager_owner) {
        ngx_http_cache_purge_manager_owner = NULL;
    }

    if (o->timer.timer_set) {
        ngx_del_timer(&o->timer);
    }

    if (o->threaded) {
        (void) ngx_thread_mutex_lock(&o->mutex, o->log);
        o->stopping = 1;
        (void) ngx_thread_cond_signal(&o->condition, o->log);
        (void) ngx_thread_mutex_unlock(&o->mutex, o->log);
        pthread_join(o->thread, NULL);
        (void) ngx_thread_cond_destroy(&o->condition, o->log);
        (void) ngx_thread_mutex_destroy(&o->mutex, o->log);

    } else {
        ngx_http_cache_purge_owner_close(o);
    }

    if (o->phase == NGX_HTTP_CACHE_PURGE_OWNER_DONE) {
        ngx_http_cache_purge_owner_deliver(o);
    }

    ngx_http_cache_purge_state_close(o->state);

    if (o->connection != NULL) {
        ngx_close_connection(o->connection);
        o->state->channel[0] = -1;
    }

    ngx_free(o->work);
}


static void
ngx_http_cache_purge_owner_exit(void)
{
    ngx_http_cache_purge_owner_stop(ngx_http_cache_purge_manager_owner);
    ngx_http_cache_purge_manager_owner = NULL;
}
