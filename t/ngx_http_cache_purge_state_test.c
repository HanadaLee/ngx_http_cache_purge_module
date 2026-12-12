
/*
 * Copyright (C) Hanada
 */


#include "ngx_http_cache_purge.h"
#include <sys/wait.h>


ngx_pid_t              ngx_pid;
ngx_int_t              ngx_ncpu = 2;
volatile ngx_cycle_t  *ngx_cycle;

#if (NGX_EXT)
static ngx_time_t       ngx_http_cache_purge_time;
volatile ngx_time_t    *ngx_cached_time = &ngx_http_cache_purge_time;

static void ngx_http_cache_purge_test_restore(ngx_shm_zone_t *zone);
#endif

static ngx_http_cache_rocksdb_bytes_t ngx_http_cache_purge_text(
    const char *text);
static ngx_http_cache_purge_job_t ngx_http_cache_purge_job(unsigned number,
    unsigned type, const char *value);
static void ngx_http_cache_purge_reference(
    const ngx_http_cache_purge_job_t *jobs, size_t count,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_uint_t local_only, ngx_http_cache_purge_match_t *match);
static void ngx_http_cache_purge_test_urls(ngx_http_cache_purge_state_t *state);
static void ngx_http_cache_purge_test_mixed(
    ngx_http_cache_purge_state_t *state);
static void ngx_http_cache_purge_test_tags(ngx_http_cache_purge_state_t *state);
static void ngx_http_cache_purge_test_dates(
    ngx_http_cache_purge_state_t *state);
static void ngx_http_cache_purge_empty(ngx_http_cache_purge_state_t *state);


static unsigned  ngx_http_cache_purge_checks;


#define ngx_expect(test)                                                      \
    do {                                                                      \
        if (!(test)) {                                                        \
            fprintf(stderr, "line %d: %s\n", __LINE__, #test);                \
            exit(1);                                                          \
        }                                                                     \
        ngx_http_cache_purge_checks++;                                        \
    } while (0)


static ngx_http_cache_rocksdb_bytes_t
ngx_http_cache_purge_text(const char *text)
{
    ngx_http_cache_rocksdb_bytes_t  value;

    value.data = (const u_char *) text;
    value.len = strlen(text);

    return value;
}


static ngx_http_cache_purge_job_t
ngx_http_cache_purge_job(unsigned number, unsigned type, const char *value)
{
    ngx_http_cache_purge_job_t  job;

    memset(&job, 0, sizeof(job));
    job.id[14] = (u_char) (number >> 8);
    job.id[15] = (u_char) number;
    job.issued = 200;
    job.retain_until = 320;
    job.select.type = type;
    job.select.value = ngx_http_cache_purge_text(value);

    return job;
}


static void
ngx_http_cache_purge_reference(const ngx_http_cache_purge_job_t *jobs,
    size_t count, const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_uint_t local_only, ngx_http_cache_purge_match_t *match)
{
    size_t                                i, j;
    uint64_t                             *local, *propagate;
    const ngx_http_cache_purge_job_t     *job;
    const ngx_http_cache_purge_select_t  *s;
    ngx_http_cache_rocksdb_bytes_t        value;

    memset(match, 0, sizeof(*match));

    for (i = 0; i < count; i++) {
        job = &jobs[i];
        s = &job->select;

        if (job->done && (local_only || job->retain_until <= now)) {
            continue;
        }

        if (s->namespace_value.len != entry->namespace_value.len
            || (s->namespace_value.len
                && memcmp(s->namespace_value.data, entry->namespace_value.data,
                          s->namespace_value.len)))
        {
            continue;
        }

        value = s->type == NGX_HTTP_CACHE_PURGE_SELECT_HOST ? entry->host :
                                                              entry->url;

        if (s->type == NGX_HTTP_CACHE_PURGE_SELECT_TAG) {
            if (s->host_scope
                && (s->host.len != entry->host.len
                    || (s->host.len && memcmp(s->host.data, entry->host.data,
                                              s->host.len))))
            {
                continue;
            }

            for (j = 0; j < entry->tag_count; j++) {
                value = entry->tags[j];

                if (value.len == s->value.len
                    && !memcmp(value.data, s->value.data, value.len))
                {
                    break;
                }
            }

            if (j == entry->tag_count) {
                continue;
            }
        }

        if (s->value.len > value.len
            || (s->type != NGX_HTTP_CACHE_PURGE_SELECT_PREFIX
                && s->value.len != value.len)
            || memcmp(s->value.data, value.data, s->value.len))
        {
            continue;
        }

        if (s->type == NGX_HTTP_CACHE_PURGE_SELECT_KEY
            && (s->misc.len != entry->misc.len
                || (s->misc.len
                    && memcmp(s->misc.data, entry->misc.data, s->misc.len))))
        {
            continue;
        }

        local = job->action == NGX_HTTP_CACHE_PURGE_DELETE ?
                    &match->delete_before :
                    &match->invalidate_before;
        propagate = job->action == NGX_HTTP_CACHE_PURGE_DELETE ?
                        &match->propagate_delete :
                        &match->propagate_invalidate;

        if (!job->done && job->issued > *local) {
            *local = job->issued;
        }

        if (job->retain_until > now && job->issued > *propagate) {
            *propagate = job->issued;
        }
    }
}


static void
ngx_http_cache_purge_test_urls(ngx_http_cache_purge_state_t *state)
{
    ngx_int_t                     a, b;
    ngx_uint_t                    i, j, k, pass;
    ngx_http_cache_purge_entry_t  entry;
    ngx_http_cache_purge_match_t  fast, full, expected;
    u_char                        values[128][8], query[8];
    ngx_http_cache_purge_job_t    jobs[128];

    memset(&entry, 0, sizeof(entry));

    for (i = 0; i < 128; i++) {
        jobs[i] = ngx_http_cache_purge_job(
            i,
            i % 3 == 0 ? NGX_HTTP_CACHE_PURGE_SELECT_URL :
                         NGX_HTTP_CACHE_PURGE_SELECT_PREFIX,
            "x");
        jobs[i].issued = 600 + i;
        jobs[i].retain_until = 1200;
        jobs[i].action = i % 2;
        jobs[i].select.namespace_value =
            ngx_http_cache_purge_text(i % 3 ? "scope" : "");
        jobs[i].select.value.data = values[i];
        jobs[i].select.value.len = i % 7 + 1;

        for (j = 0; j < jobs[i].select.value.len; j++) {
            values[i][j] = ((i / 7) >> j) & 1 ? 255 : 0;
        }
    }

    /* Permuted installation includes duplicate, nested and binary selectors. */

    for (i = 0; i < 128; i++) {
        ngx_expect(
            ngx_http_cache_purge_state_install(state, &jobs[(i * 37) % 128])
            == NGX_OK);
    }

    for (pass = 0; pass < 2; pass++) {
        if (pass) {
            for (i = 0; i < 128; i += 3) {
                jobs[i].done = 1;
                ngx_http_cache_purge_state_finish(state, jobs[i].id);
            }
        }

        for (i = 1; i < 512; i++) {
            for (j = 0, k = i; k > 1; k >>= 1) {
                query[j++] = k & 1 ? 255 : 0;
            }

            entry.url.data = query;
            entry.url.len = j;
            entry.namespace_value =
                ngx_http_cache_purge_text(i % 3 ? "scope" : "");
            a = ngx_http_cache_purge_state_match_url(state, &entry, 1000,
                                                     &fast);
            b = ngx_http_cache_purge_state_match_local(state, &entry, 1000,
                                                       &full);
            ngx_expect(a == b && memcmp(&fast, &full, sizeof(fast)) == 0);
            ngx_http_cache_purge_reference(jobs, 128, &entry, 1000, 1,
                                           &expected);
            ngx_expect(memcmp(&fast, &expected, sizeof(fast)) == 0);
        }
    }

    /* Collection must not leave references to removed ancestor rules. */
    ngx_http_cache_purge_state_collect(state, 1201);

    for (i = 0; i < 128; i++) {
        entry.url = jobs[i].select.value;
        entry.namespace_value = jobs[i].select.namespace_value;
        a = ngx_http_cache_purge_state_match_url(state, &entry, 1201, &fast);
        b = ngx_http_cache_purge_state_match_local(state, &entry, 1201, &full);
        ngx_expect(a == b && memcmp(&fast, &full, sizeof(fast)) == 0);
        ngx_http_cache_purge_reference(jobs, 128, &entry, 1201, 1, &expected);
        ngx_expect(memcmp(&fast, &expected, sizeof(fast)) == 0);
        jobs[i].done = 1;
        ngx_http_cache_purge_state_finish(state, jobs[i].id);
    }

    ngx_http_cache_purge_state_collect(state, 1202);
}


static void
ngx_http_cache_purge_test_mixed(ngx_http_cache_purge_state_t *state)
{
    uint64_t                      now;
    ngx_uint_t                    i, j, k, pass, local;
    ngx_http_cache_purge_entry_t  entry;
    ngx_http_cache_purge_match_t  actual, expected;
    u_char                        values[120][8], query[8];
    ngx_http_cache_purge_job_t    jobs[120];

    memset(&entry, 0, sizeof(entry));

    for (i = 0; i < 120; i++) {
        jobs[i] = ngx_http_cache_purge_job(
            i, i % 6 < 5 ? i % 6 : NGX_HTTP_CACHE_PURGE_SELECT_TAG, "x");
        jobs[i].issued = 600 + i;
        jobs[i].retain_until = 1200 + i % 2;
        jobs[i].action = (i / 6) % 2;
        jobs[i].select.host_scope = i % 6 == 5;
        jobs[i].select.value.data = values[i];
        jobs[i].select.value.len = (i / 6) % 5 + 1;

        for (j = 0; j < jobs[i].select.value.len; j++) {
            values[i][j] = ((i / 30) >> j) & 1 ? 255 : 0;
        }

        jobs[i].select.namespace_value =
            ngx_http_cache_purge_text(i % 2 ? "" : "scope");
        jobs[i].select.misc = ngx_http_cache_purge_text(i % 3 ? "" : "misc");

        if (i % 6 == 5) {
            jobs[i].select.host = jobs[i].select.value;
        }
    }

    for (i = 0; i < 120; i++) {
        ngx_expect(
            ngx_http_cache_purge_state_install(state, &jobs[(i * 37) % 120])
            == NGX_OK);
    }

    for (pass = 0; pass < 3; pass++) {
        now = pass == 0 ? 1000 : 1200 + pass - 1;

        if (pass == 1) {
            for (i = 0; i < 120; i += 5) {
                jobs[i].done = 1;
                ngx_http_cache_purge_state_finish(state, jobs[i].id);
            }
        }

        ngx_http_cache_purge_state_collect(state, now);

        for (i = 1; i < 128; i++) {
            for (j = 0, k = i; k > 1; k >>= 1) {
                query[j++] = k & 1 ? 255 : 0;
            }

            entry.url.data = query;
            entry.url.len = j;
            entry.host = entry.url;
            entry.namespace_value =
                ngx_http_cache_purge_text(i % 2 ? "" : "scope");
            entry.misc = ngx_http_cache_purge_text(i % 3 ? "" : "misc");
            entry.tag_count = i % 4;

            for (k = 0; k < entry.tag_count; k++) {
                entry.tags[k] = entry.url;
            }

            for (local = 0; local < 2; local++) {
                if (local) {
                    (void) ngx_http_cache_purge_state_match_local(
                        state, &entry, now, &actual);
                } else {
                    (void) ngx_http_cache_purge_state_match(state, &entry, now,
                                                            &actual);
                }

                ngx_http_cache_purge_reference(jobs, 120, &entry, now, local,
                                               &expected);
                ngx_expect(memcmp(&actual, &expected, sizeof(actual)) == 0);
            }
        }
    }

    for (i = 0; i < 120; i++) {
        ngx_http_cache_purge_state_finish(state, jobs[i].id);
    }

    ngx_http_cache_purge_state_collect(state, 1202);
}


static void
ngx_http_cache_purge_test_tags(ngx_http_cache_purge_state_t *state)
{
    size_t                        used, bytes;
    ngx_uint_t                    i, rules, messages;
    ngx_http_cache_purge_job_t    job, other, extra;
    ngx_http_cache_purge_entry_t  entry;
    ngx_http_cache_purge_match_t  match;
    char                          batch[512];

    memset(&entry, 0, sizeof(entry));
    other = ngx_http_cache_purge_job(1, NGX_HTTP_CACHE_PURGE_SELECT_TAG,
                                     "unmatched");
    ngx_expect(ngx_http_cache_purge_state_install(state, &other) == NGX_OK);
    job = ngx_http_cache_purge_job(0, NGX_HTTP_CACHE_PURGE_SELECT_TAG, "Aa");
    ngx_expect(ngx_hash_key((u_char *) "Aa", 2)
               == ngx_hash_key((u_char *) "BB", 2));
    ngx_expect(ngx_http_cache_purge_state_install(state, &job) == NGX_OK);

    for (i = 0; i < 128; i++) {
        entry.tags[i] = ngx_http_cache_purge_text("BB");
    }

    for (i = 0; i <= 128; i++) {
        entry.tag_count = i;
        ngx_expect(ngx_http_cache_purge_state_match(state, &entry, 201, &match)
                   == NGX_DECLINED);

        if (i != 0) {
            entry.tags[i - 1] = ngx_http_cache_purge_text("Aa");
            ngx_expect(
                ngx_http_cache_purge_state_match(state, &entry, 201, &match)
                == NGX_OK
                && match.delete_before == 200);
            entry.tags[i - 1] = ngx_http_cache_purge_text("BB");
        }
    }

    entry.tags[127] = ngx_http_cache_purge_text("Aa");
    entry.namespace_value = ngx_http_cache_purge_text("other");
    ngx_expect(ngx_http_cache_purge_state_match(state, &entry, 201, &match)
               == NGX_DECLINED);
    entry.namespace_value = ngx_http_cache_purge_text("");
    ngx_http_cache_purge_state_finish(state, job.id);
    ngx_expect(
        ngx_http_cache_purge_state_match_local(state, &entry, 201, &match)
        == NGX_DECLINED);
    ngx_expect(ngx_http_cache_purge_state_match(state, &entry, 201, &match)
               == NGX_OK
               && !match.delete_before && match.propagate_delete == 200);

    for (i = 2; i < 5; i++) {
        extra = ngx_http_cache_purge_job(i, NGX_HTTP_CACHE_PURGE_SELECT_TAG,
                                         "boundary-unmatched");
        ngx_expect(ngx_http_cache_purge_state_install(state, &extra)
                   == NGX_OK);
        entry.tags[127] = ngx_http_cache_purge_text("BB");
        ngx_expect(ngx_http_cache_purge_state_match(state, &entry, 201, &match)
                   == NGX_DECLINED);
        entry.tags[127] = ngx_http_cache_purge_text("Aa");
        ngx_expect(ngx_http_cache_purge_state_match(state, &entry, 201, &match)
                   == NGX_OK
                   && !match.delete_before && match.propagate_delete == 200);
    }

    for (i = 2; i < 5; i++) {
        extra.id[15] = (u_char) i;
        ngx_http_cache_purge_state_finish(state, extra.id);
    }

    ngx_http_cache_purge_state_finish(state, other.id);
    ngx_http_cache_purge_state_collect(state, 321);

    used = 0;

    for (i = 0; i < 32; i++) {
        used += snprintf(batch + used, sizeof(batch) - used, "%sbatch-%02u",
                         i ? "," : "", (unsigned) i);
    }

    job = ngx_http_cache_purge_job(40, NGX_HTTP_CACHE_PURGE_SELECT_TAG, batch);

    for (i = 0; i < 8; i++) {
        job.id[15] = (u_char) (40 + i);
        ngx_expect(ngx_http_cache_purge_state_install(state, &job) == NGX_OK);
    }

    job.id[15] = 48;
    ngx_expect(ngx_http_cache_purge_state_install(state, &job) == NGX_BUSY);
    entry.tag_count = 1;
    entry.tags[0] = ngx_http_cache_purge_text("batch-31");
    ngx_expect(ngx_http_cache_purge_state_match(state, &entry, 201, &match)
               == NGX_OK
               && match.delete_before == 200);
    entry.namespace_value = ngx_http_cache_purge_text("other");
    ngx_expect(ngx_http_cache_purge_state_match(state, &entry, 201, &match)
               == NGX_DECLINED);

    for (i = 0; i < 8; i++) {
        job.id[15] = (u_char) (40 + i);
        ngx_http_cache_purge_state_finish(state, job.id);
    }

    ngx_http_cache_purge_state_collect(state, 322);
    ngx_http_cache_purge_state_stats(state, &rules, &messages, &bytes);
    ngx_expect(rules == 0);
}


static void
ngx_http_cache_purge_test_dates(ngx_http_cache_purge_state_t *state)
{
    ngx_http_cache_purge_job_t  older, newer;

    older = ngx_http_cache_purge_job(1, NGX_HTTP_CACHE_PURGE_SELECT_PREFIX,
                                     "http://a.test/");
    newer =
        ngx_http_cache_purge_job(2, NGX_HTTP_CACHE_PURGE_SELECT_TAG, "news");
    newer.issued = 250;
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 0) == 0);
    ngx_expect(ngx_http_cache_purge_state_install(state, &older) == NGX_OK);
    ngx_shmtx_lock(&state->pool->mutex);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 199) == 1);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 200) == 0);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 201) == 0);
    ngx_shmtx_unlock(&state->pool->mutex);
    ngx_expect(ngx_http_cache_purge_state_install(state, &newer) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 200) == 1);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 250) == 0);
    ngx_expect(ngx_http_cache_purge_state_complex(state) == 1);
    ngx_http_cache_purge_state_finish(state, newer.id);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 199) == 1);
    ngx_expect(ngx_http_cache_purge_state_complex(state) == 0);
    ngx_http_cache_purge_state_finish(state, older.id);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 0) == 0);
    ngx_expect(ngx_http_cache_purge_state_active(state) == 2);

    /* Completed restoration and repeated publication must not leak counts. */
    newer.done = 1;
    ngx_expect(ngx_http_cache_purge_state_install(state, &newer) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 0) == 0);
    newer.done = 0;
    ngx_expect(ngx_http_cache_purge_state_install(state, &newer) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_install(state, &newer) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 249) == 1);
    newer.done = 1;
    ngx_expect(ngx_http_cache_purge_state_install(state, &newer) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 0) == 0);
    ngx_http_cache_purge_state_collect(state, 1321);

    /* A timestamp at or beyond the atomic word limit must not wrap. */
    newer.issued = (ngx_atomic_uint_t) -1;
    newer.done = 0;
    ngx_expect(ngx_http_cache_purge_state_install(state, &newer) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, UINT64_MAX) == 1);
    ngx_http_cache_purge_state_finish(state, newer.id);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 0) == 0);
    ngx_http_cache_purge_state_collect(state, 1322);
    newer.issued = UINT64_MAX;
    ngx_expect(ngx_http_cache_purge_state_install(state, &newer) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, UINT64_MAX) == 1);
    ngx_http_cache_purge_state_finish(state, newer.id);
    ngx_http_cache_purge_state_collect(state, 1323);
}


static void
ngx_http_cache_purge_empty(ngx_http_cache_purge_state_t *state)
{
    size_t      bytes;
    ngx_uint_t  rules, messages;

    ngx_http_cache_purge_state_stats(state, &rules, &messages, &bytes);
    ngx_expect(rules == 0 && messages == 0 && bytes == 0);
    ngx_expect(ngx_http_cache_purge_state_filtering(state, 0) == 0);
}


#if (NGX_EXT)

static void
ngx_http_cache_purge_test_restore(ngx_shm_zone_t *zone)
{
    size_t                           bytes;
    ngx_uint_t                       rules, messages;
    ngx_http_cache_purge_job_t       job;
    ngx_http_cache_purge_state_t    *state;
    ngx_http_cache_purge_entry_t     entry;
    ngx_http_cache_purge_match_t     match;
    ngx_http_cache_purge_message_t  *message;

    state = zone->data;
    ngx_http_cache_purge_time.sec = 250;
    job = ngx_http_cache_purge_job(1, NGX_HTTP_CACHE_PURGE_SELECT_URL,
                                   "http://a.test/one");
    ngx_expect(ngx_http_cache_purge_state_install(state, &job) == NGX_OK);
    job.id[15] = 2;
    job.action = NGX_HTTP_CACHE_PURGE_INVALIDATE;
    job.done = 1;
    ngx_expect(ngx_http_cache_purge_state_install(state, &job) == NGX_OK);
    job.id[15] = 3;
    job.retain_until = 240;
    ngx_expect(ngx_http_cache_purge_state_install(state, &job) == NGX_OK);
    job.id[15] = 4;
    job.done = 0;
    ngx_expect(ngx_http_cache_purge_state_enqueue(
                   state, NGX_HTTP_CACHE_PURGE_SUBMIT, &job, &message)
               == NGX_OK);

    zone->restore = 1;
    zone->shm.exists = 1;
    ngx_expect(ngx_http_cache_purge_state_init(zone, NULL) == NGX_OK);
    ngx_http_cache_purge_state_stats(state, &rules, &messages, &bytes);
    ngx_expect(rules == 2 && messages == 0 && bytes == 0);
    ngx_expect(!ngx_http_cache_purge_state_ready(state));

    ngx_memzero(&entry, sizeof(entry));
    entry.url = ngx_http_cache_purge_text("http://a.test/one");
    ngx_expect(ngx_http_cache_purge_state_match(state, &entry, 250, &match)
               == NGX_OK);
    ngx_expect(match.delete_before == 200 && match.invalidate_before == 0);
    ngx_expect(match.propagate_delete == 200
               && match.propagate_invalidate == 200);

    job.id[15] = 1;
    ngx_http_cache_purge_state_finish(state, job.id);
    ngx_http_cache_purge_state_collect(state, 321);
    ngx_http_cache_purge_empty(state);
    zone->restore = 0;
}

#endif


int
ngx_http_cache_purge_test_main(void)
{
    size_t                           bytes;
    ngx_log_t                        log;
    ngx_uint_t                       i, baseline, rules, messages;
    ngx_cycle_t                      cycle;
    ngx_shm_zone_t                   zone;
    ngx_slab_pool_t                 *pool;
    ngx_http_cache_purge_job_t       job, result;
    ngx_http_cache_purge_work_t     *work;
    ngx_http_cache_purge_entry_t     entry;
    ngx_http_cache_purge_match_t     match;
    ngx_http_cache_purge_state_t     state, reloaded;
    ngx_http_cache_purge_message_t  *message, *taken, *pending[256];
    int                              code, status, ready[2], done[2];
    char                             byte, url[] = "http://a.test/one";
    char                             misc[] = { 'a', 0, 'b' };
    char                            *large;
    pid_t                            child;
#if (NGX_HTTP_CACHE_PURGE_BACKEND_TEST)
    ngx_http_cache_rocksdb_t         *store;
    ngx_http_cache_purge_jobs_t      *jobs;
    ngx_http_cache_purge_catalog_t   *catalog;
    ngx_http_cache_rocksdb_error_t    error;
    ngx_http_cache_rocksdb_options_t  options;
    char                              database[] = "/tmp/cache-state-XXXXXX";

#endif

    memset(&cycle, 0, sizeof(cycle));
    memset(&log, 0, sizeof(log));
    log.log_level = NGX_LOG_WARN;
    cycle.log = &log;
    ngx_cycle = &cycle;
    ngx_pid = getpid();
    ngx_pagesize = (ngx_uint_t) getpagesize();

    for (i = ngx_pagesize; i >>= 1; ngx_pagesize_shift++) { /* void */
    }

    ngx_slab_sizes_init();
    memset(&zone, 0, sizeof(zone));
    /* Reach the message-count limit independently of the 128-TAG size. */
    zone.shm.size = 2 * 1024 * 1024;
    zone.shm.addr = mmap(NULL, zone.shm.size, PROT_READ | PROT_WRITE,
                         MAP_SHARED | MAP_ANONYMOUS, -1, 0);
    ngx_expect(zone.shm.addr != MAP_FAILED);
    pool = (ngx_slab_pool_t *) zone.shm.addr;
    pool->end = zone.shm.addr + zone.shm.size;
    pool->min_shift = 3;
    pool->addr = zone.shm.addr;
    ngx_slab_init(pool);
    ngx_expect(ngx_shmtx_create(&pool->mutex, &pool->lock, NULL) == NGX_OK);
    memset(&state, 0, sizeof(state));
    zone.data = &state;
    ngx_expect(ngx_http_cache_purge_state_init(&zone, NULL) == NGX_OK);
    baseline = pool->pfree;
    work = ngx_alloc(NGX_HTTP_CACHE_PURGE_MESSAGE_MAX, &log);
    ngx_expect(work != NULL);
    memset(&entry, 0, sizeof(entry));
    entry.url = ngx_http_cache_purge_text("http://a.test/one");
    entry.host = ngx_http_cache_purge_text("a.test");

    /* Empty-table lookup must not acquire even the native shared mutex. */
    ngx_shmtx_lock(&pool->mutex);
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_DECLINED);
    ngx_expect(ngx_http_cache_purge_state_filtering(&state, 0) == 0);
    ngx_expect(
        ngx_http_cache_purge_state_match_url(&state, &entry, 201, &match)
        == NGX_DECLINED);
    ngx_shmtx_unlock(&pool->mutex);

    job = ngx_http_cache_purge_job(1, NGX_HTTP_CACHE_PURGE_SELECT_URL, url);
    ngx_expect(ngx_http_cache_purge_state_enqueue(
                   &state, NGX_HTTP_CACHE_PURGE_SUBMIT, &job, &message)
               == NGX_OK);
    /* Mutate the caller's buffer to verify that the queue owns its copy. */
    /* cppcheck-suppress unreadVariable */
    url[7] = 'b';
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_DECLINED);
    ngx_expect(
        ngx_http_cache_purge_state_poll(&state, &message, &code, &result)
        == NGX_AGAIN);
    ngx_expect(ngx_http_cache_purge_state_take(&state, work, &taken, 1)
               == NGX_DECLINED && taken == NULL);
    ngx_expect(ngx_http_cache_purge_state_take(&state, work, &taken, 0)
               == NGX_OK);
    ngx_expect(taken == message && work->type == NGX_HTTP_CACHE_PURGE_SUBMIT
               && work->data.job.select.value.data[7] == 'a'
               && work->data.job.select.value.data >= (u_char *) (work + 1)
               && work->data.job.select.value.data
                  < (u_char *) work + work->size);
    ngx_expect(ngx_http_cache_purge_state_filtering(&state, 0) == 0);
#if (NGX_HTTP_CACHE_PURGE_BACKEND_TEST)
    ngx_expect(mkdtemp(database) != NULL);
    ngx_http_cache_rocksdb_init_options(&options);
    ngx_expect(ngx_http_cache_rocksdb_open(database, &options, &store, &error)
               == 0);
    ngx_expect(ngx_http_cache_purge_catalog_open(store, &log, &catalog,
                                                 &error)
               == 0);
    ngx_expect(ngx_http_cache_purge_jobs_open(store, catalog, &log, &jobs,
                                              &error)
               == 0);
    ngx_expect(ngx_http_cache_purge_job_submit(jobs, &work->data.job,
                                               &result, &error)
               == 0);
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_DECLINED);
    ngx_expect(
        ngx_http_cache_purge_state_poll(&state, &message, &code, &result)
        == NGX_AGAIN);
    ngx_expect(
        ngx_http_cache_purge_job_get(jobs, work->data.job.id, &result, &error)
        == 0);
    ngx_http_cache_purge_state_complete(&state, taken, 0, &result);
    ngx_http_cache_purge_jobs_close(jobs);
    ngx_http_cache_purge_catalog_close(catalog);
    ngx_expect(ngx_http_cache_rocksdb_close(&store, &error) == 0);
#else
    ngx_http_cache_purge_state_complete(&state, taken, 0, &work->data.job);
#endif
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_OK
               && match.delete_before == 200 && match.propagate_delete == 200
               && !match.invalidate_before);
    ngx_expect(
        ngx_http_cache_purge_state_match_url(&state, &entry, 201, &match)
        == NGX_OK
        && match.delete_before == 200 && match.propagate_delete == 200
        && !match.invalidate_before);
    ngx_expect(
        ngx_http_cache_purge_state_poll(&state, &message, &code, &result)
        == NGX_OK
        && code == 0 && message == NULL && result.select.value.data == NULL);
    ngx_expect(ngx_http_cache_purge_state_filtering(&state, 0) == 1);
    ngx_expect(ngx_http_cache_purge_state_complex(&state) == 0);
    ngx_http_cache_purge_state_finish(&state, job.id);
    ngx_expect(ngx_http_cache_purge_state_filtering(&state, 0) == 0);
    ngx_expect(ngx_http_cache_purge_state_active(&state) == 1);
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 319, &match)
               == NGX_OK
               && !match.delete_before && match.propagate_delete);
    ngx_expect(
        ngx_http_cache_purge_state_match_url(&state, &entry, 319, &match)
        == NGX_DECLINED);
    ngx_expect(
        ngx_http_cache_purge_state_match_local(&state, &entry, 319, &match)
        == NGX_DECLINED);
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 320, &match)
               == NGX_DECLINED);
    ngx_http_cache_purge_state_collect(&state, 320);
    ngx_http_cache_purge_empty(&state);
    ngx_expect(pool->pfree == baseline);

    /* Failed durable acceptance must not publish a rule. */
    job = ngx_http_cache_purge_job(2, NGX_HTTP_CACHE_PURGE_SELECT_URL,
                                   "http://a.test/one");
    ngx_expect(ngx_http_cache_purge_state_enqueue(
                   &state, NGX_HTTP_CACHE_PURGE_SUBMIT, &job, &message)
               == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_take(&state, work, &taken, 0)
               == NGX_OK);
    ngx_http_cache_purge_state_complete(&state, taken,
                                        NGX_HTTP_CACHE_ROCKSDB_IO, NULL);
    ngx_expect(ngx_http_cache_purge_state_filtering(&state, 0) == 0);
    ngx_expect(
        ngx_http_cache_purge_state_poll(&state, &message, &code, &result)
        == NGX_OK
        && code == NGX_HTTP_CACHE_ROCKSDB_IO);
    ngx_http_cache_purge_empty(&state);

    /* Disconnecting the requester does not cancel the accepted operation. */
    ngx_expect(ngx_http_cache_purge_state_enqueue(
                   &state, NGX_HTTP_CACHE_PURGE_SUBMIT, &job, &message)
               == NGX_OK);
    ngx_http_cache_purge_state_detach(&state, &message);
    ngx_expect(message == NULL);
    ngx_expect(ngx_http_cache_purge_state_take(&state, work, &taken, 0)
               == NGX_OK);
    ngx_http_cache_purge_state_complete(&state, taken, 0, &work->data.job);
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_OK);
    ngx_http_cache_purge_state_finish(&state, job.id);
    ngx_http_cache_purge_state_collect(&state, 321);
    ngx_http_cache_purge_empty(&state);

    /* Key scope is the explicit URL/namespace/misc tuple, including NUL. */
    job = ngx_http_cache_purge_job(3, NGX_HTTP_CACHE_PURGE_SELECT_KEY,
                                   "http://a.test/one");
    job.select.misc.data = (u_char *) misc;
    job.select.misc.len = sizeof(misc);
    job.action = NGX_HTTP_CACHE_PURGE_INVALIDATE;
    ngx_expect(ngx_http_cache_purge_state_install(&state, &job) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_complex(&state) == 1);
    ngx_expect(ngx_http_cache_purge_state_install(&state, &job) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_complex(&state) == 1);
    job.done = 1;
    ngx_expect(ngx_http_cache_purge_state_install(&state, &job) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_complex(&state) == 0);
    job.done = 0;
    ngx_expect(ngx_http_cache_purge_state_install(&state, &job) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_complex(&state) == 1);
    ngx_expect(
        ngx_http_cache_purge_state_match_url(&state, &entry, 201, &match)
        == NGX_AGAIN
        && !match.delete_before && !match.propagate_invalidate);
    entry.url = ngx_http_cache_purge_text("http://a.test/other");
    ngx_expect(
        ngx_http_cache_purge_state_match_url(&state, &entry, 201, &match)
        == NGX_AGAIN);
    entry.url = ngx_http_cache_purge_text("http://a.test/one");
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_DECLINED);
    entry.misc = job.select.misc;
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_OK
               && match.invalidate_before == 200
               && match.propagate_invalidate == 200);
    entry.namespace_value = ngx_http_cache_purge_text("a.test");
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_DECLINED);
    entry.namespace_value = ngx_http_cache_purge_text("");
    ngx_http_cache_purge_state_finish(&state, job.id);
    ngx_expect(ngx_http_cache_purge_state_complex(&state) == 0);
    ngx_http_cache_purge_state_collect(&state, 322);

    /* Namespace TAGs and host TAGs have distinct scopes. */
    job = ngx_http_cache_purge_job(4, NGX_HTTP_CACHE_PURGE_SELECT_TAG, "news");
    ngx_expect(ngx_http_cache_purge_state_install(&state, &job) == NGX_OK);
    ngx_expect(
        ngx_http_cache_purge_state_match_url(&state, &entry, 201, &match)
        == NGX_AGAIN);
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_DECLINED);
    entry.tags[0] = ngx_http_cache_purge_text("news");
    entry.tag_count = 1;
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_OK);
    job.select.host_scope = 1;
    job.select.host = ngx_http_cache_purge_text("a.test");
    ngx_expect(ngx_http_cache_purge_state_install(&state, &job)
               == NGX_DECLINED);
    ngx_http_cache_purge_state_finish(&state, job.id);
    ngx_http_cache_purge_state_collect(&state, 323);
    ngx_expect(ngx_http_cache_purge_state_install(&state, &job) == NGX_OK);
    entry.namespace_value = ngx_http_cache_purge_text("other");
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_DECLINED);
    entry.namespace_value = ngx_http_cache_purge_text("");
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_OK);
    entry.host = ngx_http_cache_purge_text("b.test");
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
               == NGX_DECLINED);
    ngx_http_cache_purge_state_finish(&state, job.id);
    ngx_expect(ngx_http_cache_purge_state_complex(&state) == 0);
    /* Retained TAG propagation must not force full HIT identity evaluation. */
    job = ngx_http_cache_purge_job(7, NGX_HTTP_CACHE_PURGE_SELECT_PREFIX,
                                   "http://a.test/");
    job.action = NGX_HTTP_CACHE_PURGE_INVALIDATE;
    ngx_expect(ngx_http_cache_purge_state_install(&state, &job) == NGX_OK);
    entry.host = ngx_http_cache_purge_text("a.test");
    ngx_expect(ngx_http_cache_purge_state_complex(&state) == 0);
    ngx_expect(
        ngx_http_cache_purge_state_match_url(&state, &entry, 211, &match)
        == NGX_OK
        && match.invalidate_before == 200 && !match.propagate_delete);
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 211, &match)
               == NGX_OK
               && match.propagate_delete == 200);
    ngx_http_cache_purge_state_finish(&state, job.id);
    entry.host = ngx_http_cache_purge_text("b.test");
    ngx_http_cache_purge_state_collect(&state, 324);
    ngx_http_cache_purge_empty(&state);

    job = ngx_http_cache_purge_job(5, NGX_HTTP_CACHE_PURGE_SELECT_PREFIX,
                                   "http://a.test/");
    ngx_expect(ngx_http_cache_purge_state_install(&state, &job) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_match(&state, &entry, 500, &match)
               == NGX_OK
               && match.delete_before == 200 && match.propagate_delete == 0);
    ngx_expect(
        ngx_http_cache_purge_state_match_url(&state, &entry, 500, &match)
        == NGX_OK
        && match.delete_before == 200 && match.propagate_delete == 0);
    job = ngx_http_cache_purge_job(6, NGX_HTTP_CACHE_PURGE_SELECT_HOST,
                                   "b.test");
    job.action = NGX_HTTP_CACHE_PURGE_INVALIDATE;
    job.issued = 210;
    ngx_expect(ngx_http_cache_purge_state_install(&state, &job) == NGX_OK);
    /* A later host rule requires a complete retry, not partial timestamps. */
    ngx_expect(ngx_http_cache_purge_state_complex(&state) == 1);
    ngx_expect(
        ngx_http_cache_purge_state_match_url(&state, &entry, 211, &match)
        == NGX_AGAIN
        && !match.delete_before && !match.invalidate_before
        && !match.propagate_delete && !match.propagate_invalidate);
    ngx_expect(
        ngx_http_cache_purge_state_match(&state, &entry, 211, &match) == NGX_OK
        && match.delete_before == 200 && match.invalidate_before == 210);
    memset(&reloaded, 0, sizeof(reloaded));
    zone.data = &reloaded;
    ngx_expect(ngx_http_cache_purge_state_init(&zone, &state) == NGX_OK);
    ngx_expect(ngx_http_cache_purge_state_complex(&reloaded) == 1);
    ngx_expect(ngx_http_cache_purge_state_match(&reloaded, &entry, 211, &match)
               == NGX_OK
               && match.invalidate_before == 210);

    for (i = 5; i <= 6; i++) {
        job.id[15] = (u_char) i;
        ngx_http_cache_purge_state_finish(&state, job.id);
    }

    ngx_http_cache_purge_state_collect(&state, 501);
    ngx_expect(ngx_http_cache_purge_state_complex(&state) == 0);
    ngx_http_cache_purge_empty(&state);

    /* Rule limits reject before admission and release reserved queue space. */

    for (i = 1; i <= 256; i++) {
        job = ngx_http_cache_purge_job(i, NGX_HTTP_CACHE_PURGE_SELECT_URL,
                                       "http://a.test/one");
        ngx_expect(ngx_http_cache_purge_state_install(&state, &job) == NGX_OK);
    }

    job = ngx_http_cache_purge_job(257, NGX_HTTP_CACHE_PURGE_SELECT_URL,
                                   "http://a.test/one");
    ngx_expect(ngx_http_cache_purge_state_enqueue(
                   &state, NGX_HTTP_CACHE_PURGE_SUBMIT, &job, &message)
               == NGX_BUSY);
    ngx_http_cache_purge_state_stats(&state, &rules, &messages, &bytes);
    ngx_expect(rules == 256 && messages == 0 && bytes == 0);

    for (i = 1; i <= 256; i++) {
        job = ngx_http_cache_purge_job(i, NGX_HTTP_CACHE_PURGE_SELECT_URL,
                                       "http://a.test/one");
        ngx_http_cache_purge_state_finish(&state, job.id);
    }

    ngx_http_cache_purge_state_collect(&state, 502);
    ngx_http_cache_purge_empty(&state);
    ngx_expect(pool->pfree == baseline);

    /* Only populated TAGs are copied, including the last slot at capacity. */
    memset(&entry, 0, sizeof(entry));
    entry.url = ngx_http_cache_purge_text("http://a.test/tags");
    entry.tag_count = NGX_HTTP_CACHE_PURGE_TAG_MAX;

    for (i = 0; i < entry.tag_count; i++) {
        entry.tags[i] = ngx_http_cache_purge_text("tag");
    }

    entry.tags[i - 1] = ngx_http_cache_purge_text("last");
    ngx_expect(ngx_http_cache_purge_state_enqueue(
                   &state, NGX_HTTP_CACHE_PURGE_RECORD, &entry, &message)
               == NGX_OK);
    entry.tag_count++;
    ngx_expect(ngx_http_cache_purge_state_enqueue(
                   &state, NGX_HTTP_CACHE_PURGE_RECORD, &entry, &message)
               == NGX_ERROR);
    ngx_expect(ngx_http_cache_purge_state_take(&state, work, &taken, 1)
               == NGX_OK);
    ngx_expect(work->data.entry.tag_count == NGX_HTTP_CACHE_PURGE_TAG_MAX
               && work->data.entry.tags[i - 1].len == 4
               && memcmp(work->data.entry.tags[i - 1].data, "last", 4) == 0);
    ngx_http_cache_purge_state_complete(&state, taken, 0, NULL);
    ngx_http_cache_purge_empty(&state);

    /* Queue count and byte limits are independent of the object count. */

    for (i = 0; i < 256; i++) {
        ngx_expect(ngx_http_cache_purge_state_enqueue(
                       &state, NGX_HTTP_CACHE_PURGE_STATUS, &job, &pending[i])
                   == NGX_OK);
    }

    ngx_http_cache_purge_state_stats(&state, &rules, &messages, &bytes);
    ngx_expect(messages == 256 && bytes / messages < ngx_pagesize / 2);
    ngx_expect(ngx_http_cache_purge_state_enqueue(
                   &state, NGX_HTTP_CACHE_PURGE_STATUS, &job, &message)
               == NGX_BUSY);

    for (i = 0; i < 256; i++) {
        ngx_expect(ngx_http_cache_purge_state_take(&state, work, &taken, 0)
                   == NGX_OK);
        ngx_http_cache_purge_state_complete(
            &state, taken, NGX_HTTP_CACHE_ROCKSDB_NOT_FOUND, NULL);
        ngx_expect(ngx_http_cache_purge_state_poll(&state, &pending[i], &code,
                                                   &result)
                   == NGX_OK
                   && code == NGX_HTTP_CACHE_ROCKSDB_NOT_FOUND);
    }

    ngx_http_cache_purge_empty(&state);

    large = ngx_alloc(32768, &log);
    ngx_expect(large != NULL);
    memset(large, 'x', 32768);
    entry.url.data = (u_char *) large;
    entry.url.len = 32768;
    entry.host = entry.namespace_value = entry.misc = entry.root = entry.zone =
        entry.path = entry.url;
    entry.tag_count = 0;
    ngx_expect(ngx_http_cache_purge_state_enqueue(
                   &state, NGX_HTTP_CACHE_PURGE_RECORD, &entry, &message)
               == NGX_OK
               && message == NULL);

    for (i = 0; i < 3; i++) {
        ngx_expect(ngx_http_cache_purge_state_enqueue(
                       &state, NGX_HTTP_CACHE_PURGE_RECORD, &entry, &message)
                   == NGX_OK);
    }

    ngx_expect(ngx_http_cache_purge_state_enqueue(
                   &state, NGX_HTTP_CACHE_PURGE_RECORD, &entry, &message)
               == NGX_BUSY);
    ngx_free(large);

    for (i = 0; i < 4; i++) {
        ngx_expect(ngx_http_cache_purge_state_take(&state, work, &taken, 0)
                   == NGX_OK
                   && work->data.entry.url.data[100] == 'x');
        ngx_http_cache_purge_state_complete(&state, taken, 0, NULL);
    }

    ngx_http_cache_purge_empty(&state);

    /* An independent requester observes publication before its completion. */
    memset(&entry, 0, sizeof(entry));
    entry.url = ngx_http_cache_purge_text("http://a.test/one");
    job = ngx_http_cache_purge_job(7, NGX_HTTP_CACHE_PURGE_SELECT_URL,
                                   "http://a.test/one");
    ngx_expect(pipe(ready) == 0 && pipe(done) == 0);
    child = fork();
    ngx_expect(child >= 0);

    if (child == 0) {
        ngx_pid = getpid();
        ngx_expect(ngx_http_cache_purge_state_enqueue(
                       &state, NGX_HTTP_CACHE_PURGE_SUBMIT, &job, &message)
                   == NGX_OK);
        ngx_expect(write(ready[1], "r", 1) == 1);
        ngx_expect(read(done[0], &byte, 1) == 1);
        ngx_expect(
            ngx_http_cache_purge_state_match(&state, &entry, 201, &match)
            == NGX_OK);
        ngx_expect(ngx_http_cache_purge_state_filtering(&state, 199) == 1);
        ngx_expect(ngx_http_cache_purge_state_filtering(&state, 200) == 0);
        ngx_expect(
            ngx_http_cache_purge_state_poll(&state, &message, &code, &result)
            == NGX_OK
            && code == 0);
        _exit(0);
    }

    ngx_expect(read(ready[0], &byte, 1) == 1);
    ngx_expect(ngx_http_cache_purge_state_take(&state, work, &taken, 0)
               == NGX_OK);
    ngx_http_cache_purge_state_complete(&state, taken, 0, &work->data.job);
    ngx_expect(write(done[1], "d", 1) == 1);
    ngx_expect(waitpid(child, &status, 0) == child && WIFEXITED(status)
               && WEXITSTATUS(status) == 0);
    close(ready[0]);
    close(ready[1]);
    close(done[0]);
    close(done[1]);
    ngx_http_cache_purge_state_finish(&state, job.id);
    ngx_http_cache_purge_state_collect(&state, 503);
    ngx_http_cache_purge_empty(&state);

    /* A dead consumer's bounded packet is returned to the pending queue. */
    ngx_expect(ngx_http_cache_purge_state_enqueue(
                   &state, NGX_HTTP_CACHE_PURGE_SUBMIT, &job, &message)
               == NGX_OK);
    child = fork();
    ngx_expect(child >= 0);

    if (child == 0) {
        ngx_pid = getpid();
        ngx_expect(ngx_http_cache_purge_state_take(&state, work, &taken, 0)
                   == NGX_OK);
        _exit(0);
    }

    ngx_expect(waitpid(child, &status, 0) == child && WIFEXITED(status)
               && WEXITSTATUS(status) == 0);
    ngx_http_cache_purge_state_collect(&state, 504);
    ngx_expect(ngx_http_cache_purge_state_take(&state, work, &taken, 0)
               == NGX_OK);
    ngx_http_cache_purge_state_complete(&state, taken, 0, &work->data.job);
    ngx_expect(
        ngx_http_cache_purge_state_poll(&state, &message, &code, &result)
        == NGX_OK
        && code == 0);
    ngx_http_cache_purge_state_finish(&state, job.id);
    ngx_http_cache_purge_state_collect(&state, 505);
    ngx_http_cache_purge_empty(&state);

    /* A dead requester leaves the task active, but not a retained reply. */
    job = ngx_http_cache_purge_job(8, NGX_HTTP_CACHE_PURGE_SELECT_URL,
                                   "http://a.test/one");
    child = fork();
    ngx_expect(child >= 0);

    if (child == 0) {
        ngx_pid = getpid();
        ngx_expect(ngx_http_cache_purge_state_enqueue(
                       &state, NGX_HTTP_CACHE_PURGE_SUBMIT, &job, &message)
                   == NGX_OK);
        _exit(0);
    }

    ngx_expect(waitpid(child, &status, 0) == child && WIFEXITED(status)
               && WEXITSTATUS(status) == 0);
    ngx_expect(ngx_http_cache_purge_state_take(&state, work, &taken, 0)
               == NGX_OK);
    ngx_http_cache_purge_state_complete(&state, taken, 0, &work->data.job);
    ngx_http_cache_purge_state_collect(&state, 506);
    ngx_http_cache_purge_state_stats(&state, &rules, &messages, &bytes);
    ngx_expect(rules == 1 && messages == 0 && bytes == 0);
    ngx_http_cache_purge_state_finish(&state, job.id);
    ngx_http_cache_purge_state_collect(&state, 507);
    ngx_http_cache_purge_empty(&state);
    ngx_http_cache_purge_test_urls(&state);
    ngx_http_cache_purge_empty(&state);
    ngx_http_cache_purge_test_mixed(&state);
    ngx_http_cache_purge_empty(&state);
    ngx_http_cache_purge_test_tags(&state);
    ngx_http_cache_purge_empty(&state);
    ngx_http_cache_purge_test_dates(&state);
    ngx_http_cache_purge_empty(&state);
#if (NGX_EXT)
    ngx_http_cache_purge_test_restore(&zone);
#endif
    ngx_expect(pool->pfree == baseline);
    ngx_shmtx_destroy(&pool->mutex);
    ngx_expect(munmap(zone.shm.addr, zone.shm.size) == 0);
    ngx_free(work);
    printf("%u shared-state checks passed\n", ngx_http_cache_purge_checks);

    return 0;
}
