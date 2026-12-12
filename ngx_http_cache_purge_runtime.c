
/*
 * Copyright (C) Hanada
 */


#include "ngx_http_cache_purge.h"


#define NGX_HTTP_CACHE_PURGE_STATE_VERSION  2
#define NGX_HTTP_CACHE_PURGE_STATE_LIMIT    256

#define NGX_HTTP_CACHE_PURGE_PENDING        0
#define NGX_HTTP_CACHE_PURGE_RUNNING        1
#define NGX_HTTP_CACHE_PURGE_COMPLETE       2

#define NGX_HTTP_CACHE_PURGE_OFFLINE        0
#define NGX_HTTP_CACHE_PURGE_READY          1
#define NGX_HTTP_CACHE_PURGE_RESTORING      2
#define NGX_HTTP_CACHE_PURGE_RESTORE_BUSY   3


typedef struct ngx_http_cache_purge_rule_s  ngx_http_cache_purge_rule_t;

typedef struct {
    ngx_http_cache_purge_rule_t    *rule;
    ngx_http_cache_rocksdb_bytes_t  value;
    ngx_uint_t                      hash;
} ngx_http_cache_purge_tag_rule_t;


struct ngx_http_cache_purge_rule_s {
    ngx_queue_t                       queue;
    ngx_http_cache_purge_rule_t      *parent;
    u_char                            id[16];
    ngx_http_cache_purge_select_t     select;
    uint64_t                          issued;
    uint64_t                          retain_until;
    ngx_uint_t                        action;
    ngx_uint_t                        references;
    ngx_uint_t                        published;
    ngx_uint_t                        local;
    ngx_uint_t                        tag_count;
    ngx_http_cache_purge_tag_rule_t  *tags;
};


/*
 * Only the queue links and byte count survive until cold-start cleanup.
 * The live payload holds one job or an entry with just its populated tags,
 * followed by the strings owned by this message.
 */
struct ngx_http_cache_purge_message_s {
    ngx_queue_t                   all;
    ngx_queue_t                   pending;
    ngx_pid_t                     owner;
    ngx_pid_t                     executor;
    ngx_uint_t                    state;
    size_t                        bytes;
    int                           result;
    ngx_uint_t                    type;
    size_t                        payload;
    ngx_http_cache_purge_match_t  match;
};


struct ngx_http_cache_purge_shared_s {
    ngx_uint_t                        version;
    ngx_atomic_t                      published;
    ngx_atomic_t                      before;
    ngx_atomic_t                      complex;
    ngx_atomic_t                      readiness;
    ngx_pid_t                         owner;
    ngx_queue_t                       rules;
    ngx_queue_t                       messages;
    ngx_queue_t                       pending;
    ngx_uint_t                        rule_count;
    ngx_uint_t                        message_count;
    ngx_uint_t                        local_count;
    ngx_uint_t                        slots;
    ngx_uint_t                        tag_count;
    ngx_uint_t                        ends[3];
    ngx_http_cache_purge_rule_t      *index[NGX_HTTP_CACHE_PURGE_STATE_LIMIT];
    ngx_http_cache_purge_tag_rule_t  *tags[NGX_HTTP_CACHE_PURGE_STATE_LIMIT];
    size_t                            message_bytes;
    size_t                            capacity;
    uint64_t                          collected;
    uint64_t                          cleanup[3];
};


static ngx_uint_t ngx_http_cache_purge_state_fields(
    ngx_http_cache_purge_work_t *work, ngx_http_cache_rocksdb_bytes_t **fields);
static ngx_int_t ngx_http_cache_purge_state_size(
    ngx_http_cache_purge_work_t *work);
static void ngx_http_cache_purge_copy_fields(ngx_http_cache_purge_work_t *work,
    u_char *p);
static ngx_http_cache_purge_rule_t *ngx_http_cache_purge_state_find(
    ngx_http_cache_purge_state_t *state, const u_char id[16]);
static ngx_int_t ngx_http_cache_purge_state_reserve(
    ngx_http_cache_purge_state_t *state, const ngx_http_cache_purge_job_t *job,
    ngx_http_cache_purge_rule_t **out);
static ngx_inline ngx_uint_t ngx_http_cache_purge_state_group(ngx_uint_t type);
static ngx_inline ngx_int_t ngx_http_cache_purge_state_string_order(
    ngx_http_cache_rocksdb_bytes_t left, ngx_http_cache_rocksdb_bytes_t right);
static ngx_inline ngx_int_t ngx_http_cache_purge_state_order(
    const ngx_http_cache_purge_tag_rule_t *tag,
    ngx_http_cache_rocksdb_bytes_t namespace_value,
    ngx_http_cache_rocksdb_bytes_t value, ngx_uint_t hash);
static ngx_inline ngx_int_t ngx_http_cache_purge_state_identity_order(
    ngx_http_cache_rocksdb_bytes_t left_namespace,
    ngx_http_cache_rocksdb_bytes_t left,
    ngx_http_cache_rocksdb_bytes_t right_namespace,
    ngx_http_cache_rocksdb_bytes_t right);
static int ngx_http_cache_purge_pid_compare(const void *a, const void *b);
static int ngx_http_cache_purge_state_tag_compare(const void *a, const void *b);
static int ngx_http_cache_purge_state_compare(const void *a, const void *b);
static void ngx_http_cache_purge_state_index(
    ngx_http_cache_purge_state_t *state);
static void ngx_http_cache_purge_state_local(
    ngx_http_cache_purge_state_t *state, ngx_http_cache_purge_rule_t *rule,
    ngx_uint_t local);
static void ngx_http_cache_purge_state_publish(
    ngx_http_cache_purge_state_t *state, ngx_http_cache_purge_rule_t *rule,
    const ngx_http_cache_purge_job_t *job);
static void ngx_http_cache_purge_state_remove(
    ngx_http_cache_purge_state_t *state, ngx_http_cache_purge_rule_t *rule);
#if (NGX_EXT)
static void ngx_http_cache_purge_state_restore(
    ngx_http_cache_purge_state_t *state);
#endif
static void ngx_http_cache_purge_state_free(
    ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_message_t *message);
static ngx_uint_t ngx_http_cache_purge_state_matches(
    const ngx_http_cache_purge_select_t *s,
    const ngx_http_cache_purge_entry_t *entry);
static void ngx_http_cache_purge_state_apply(ngx_http_cache_purge_rule_t *rule,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_http_cache_purge_match_t *match, ngx_uint_t local_only);
static void ngx_http_cache_purge_state_lookup(
    ngx_http_cache_purge_state_t *state, ngx_uint_t group,
    ngx_http_cache_rocksdb_bytes_t value,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_http_cache_purge_match_t *match, ngx_uint_t local_only);
static void ngx_http_cache_purge_state_tag_lookup(
    ngx_http_cache_purge_state_t *state, ngx_http_cache_rocksdb_bytes_t value,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_http_cache_purge_match_t *match, ngx_uint_t local_only);
static ngx_int_t ngx_http_cache_purge_state_select(
    ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_http_cache_purge_match_t *match, ngx_uint_t url_only,
    ngx_uint_t local_only);


static ngx_uint_t
ngx_http_cache_purge_state_fields(ngx_http_cache_purge_work_t *work,
    ngx_http_cache_rocksdb_bytes_t **fields)
{
    ngx_uint_t                     i;
    ngx_http_cache_purge_job_t    *job;
    ngx_http_cache_purge_entry_t  *entry;

    if (work->type == NGX_HTTP_CACHE_PURGE_STATUS) {
        return 0;
    }

    if (work->type == NGX_HTTP_CACHE_PURGE_SUBMIT) {
        job = &work->data.job;
        fields[0] = &job->select.value;
        fields[1] = &job->select.namespace_value;
        fields[2] = &job->select.misc;
        fields[3] = &job->select.host;

        return 4;
    }

    entry = &work->data.entry;
    fields[0] = &entry->url;
    fields[1] = &entry->host;
    fields[2] = &entry->namespace_value;
    fields[3] = &entry->misc;
    fields[4] = &entry->root;
    fields[5] = &entry->zone;
    fields[6] = &entry->path;

    for (i = 0; i < entry->tag_count; i++) {
        fields[i + 7] = &entry->tags[i];
    }

    return 7 + entry->tag_count;
}


static ngx_int_t
ngx_http_cache_purge_state_size(ngx_http_cache_purge_work_t *work)
{
    size_t                           maximum;
    ngx_uint_t                       i, count;
    ngx_http_cache_purge_job_t      *job;
    ngx_http_cache_rocksdb_bytes_t  *fields[7 + NGX_HTTP_CACHE_PURGE_TAG_MAX];

    if (work->type == NGX_HTTP_CACHE_PURGE_SUBMIT) {
        job = &work->data.job;

        if (job->issued == 0 || job->select.value.len == 0
            || job->action > NGX_HTTP_CACHE_PURGE_INVALIDATE
            || job->select.type > NGX_HTTP_CACHE_PURGE_SELECT_TAG
            || job->select.host_scope > 1
            || (job->select.host_scope
                && job->select.type != NGX_HTTP_CACHE_PURGE_SELECT_TAG))
        {
            return NGX_ERROR;
        }
    }

    work->size = sizeof(*work);
    count = ngx_http_cache_purge_state_fields(work, fields);

    for (i = 0; i < count; i++) {
        maximum = NGX_HTTP_CACHE_PURGE_TEXT;

        if (work->type == NGX_HTTP_CACHE_PURGE_RECORD && i >= 7) {
            maximum = NGX_HTTP_CACHE_PURGE_TAG_LENGTH;
        }

        if (work->type == NGX_HTTP_CACHE_PURGE_SUBMIT && i == 0
            && work->data.job.select.type == NGX_HTTP_CACHE_PURGE_SELECT_TAG)
        {
            maximum = NGX_HTTP_CACHE_PURGE_TAG_LIST_MAX;
        }

        if (fields[i]->len > maximum
            || (fields[i]->len != 0 && fields[i]->data == NULL)
            || fields[i]->len > NGX_HTTP_CACHE_PURGE_MESSAGE_MAX - work->size)
        {
            return NGX_ERROR;
        }

        work->size += fields[i]->len;
    }

    return NGX_OK;
}


static void
ngx_http_cache_purge_copy_fields(ngx_http_cache_purge_work_t *work, u_char *p)
{
    ngx_uint_t                       i, count;
    ngx_http_cache_rocksdb_bytes_t  *fields[7 + NGX_HTTP_CACHE_PURGE_TAG_MAX];

    count = ngx_http_cache_purge_state_fields(work, fields);

    for (i = 0; i < count; i++) {
        if (fields[i]->len != 0) {
            ngx_memcpy(p, fields[i]->data, fields[i]->len);
        }

        fields[i]->data = p;
        p += fields[i]->len;
    }

    if (work->type == NGX_HTTP_CACHE_PURGE_SUBMIT
        || work->type == NGX_HTTP_CACHE_PURGE_STATUS)
    {
        work->data.job.bookmark.data = NULL;
        work->data.job.bookmark.len = 0;
    }
}


static ngx_http_cache_purge_rule_t *
ngx_http_cache_purge_state_find(ngx_http_cache_purge_state_t *state,
    const u_char id[16])
{
    ngx_queue_t                  *q;
    ngx_http_cache_purge_rule_t  *rule;

    for (q = ngx_queue_head(&state->shared->rules);
         q != ngx_queue_sentinel(&state->shared->rules); q = ngx_queue_next(q))
    {
        rule = ngx_queue_data(q, ngx_http_cache_purge_rule_t, queue);

        if (ngx_memcmp(rule->id, id, 16) == 0) {
            return rule;
        }
    }

    return NULL;
}


static ngx_int_t
ngx_http_cache_purge_state_reserve(ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_job_t *job, ngx_http_cache_purge_rule_t **out)
{
    size_t                          size, count, i;
    u_char                         *p;
    ngx_http_cache_purge_rule_t    *rule;
    ngx_http_cache_rocksdb_bytes_t  tags[NGX_HTTP_CACHE_PURGE_TAG_SELECT];

    rule = ngx_http_cache_purge_state_find(state, job->id);

    if (rule != NULL) {
        if (rule->issued != job->issued || rule->action != job->action
            || !ngx_http_cache_purge_select_equal(&rule->select, &job->select))
        {
            return NGX_DECLINED;
        }

        *out = rule;

        return NGX_OK;
    }

    count = 0;

    if (job->select.type == NGX_HTTP_CACHE_PURGE_SELECT_TAG
        && ngx_http_cache_purge_select_tags(job->select.value, tags, &count, 0)
           != 0)
    {
        return NGX_ERROR;
    }

    if (ngx_max(count, 1)
        > NGX_HTTP_CACHE_PURGE_STATE_LIMIT - state->shared->slots)
    {
        return NGX_BUSY;
    }

    size = sizeof(*rule) + count * sizeof(ngx_http_cache_purge_tag_rule_t)
           + job->select.value.len + job->select.namespace_value.len
           + job->select.misc.len + job->select.host.len;
    rule = ngx_slab_calloc_locked(state->pool, size);

    if (rule == NULL) {
        return NGX_BUSY;
    }

    ngx_memcpy(rule->id, job->id, 16);
    rule->issued = job->issued;
    rule->retain_until = job->retain_until;
    rule->action = job->action;
    rule->select = job->select;
    rule->tag_count = count;
    rule->tags = (ngx_http_cache_purge_tag_rule_t *) (rule + 1);
    p = (u_char *) (rule->tags + count);
    rule->select.value.data = p;

    for (i = 0; i < count; i++) {
        rule->tags[i].rule = rule;
        rule->tags[i].value.data = p + (tags[i].data - job->select.value.data);
        rule->tags[i].value.len = tags[i].len;
        rule->tags[i].hash =
            ngx_hash_key((u_char *) tags[i].data, tags[i].len);
    }

    p = ngx_cpymem(p, job->select.value.data, job->select.value.len);
    rule->select.namespace_value.data = p;

    if (job->select.namespace_value.len != 0) {
        p = ngx_cpymem(p, job->select.namespace_value.data,
                       job->select.namespace_value.len);
    }

    rule->select.misc.data = p;

    if (job->select.misc.len != 0) {
        p = ngx_cpymem(p, job->select.misc.data, job->select.misc.len);
    }

    rule->select.host.data = p;

    if (job->select.host.len != 0) {
        ngx_memcpy(p, job->select.host.data, job->select.host.len);
    }

    ngx_queue_insert_tail(&state->shared->rules, &rule->queue);
    state->shared->rule_count++;
    state->shared->slots += ngx_max(count, 1);
    *out = rule;

    return NGX_OK;
}


static ngx_inline ngx_uint_t
ngx_http_cache_purge_state_group(ngx_uint_t type)
{
    return type < NGX_HTTP_CACHE_PURGE_SELECT_HOST ?
               0 :
               type - NGX_HTTP_CACHE_PURGE_SELECT_HOST + 1;
}


static ngx_inline ngx_int_t
ngx_http_cache_purge_state_string_order(ngx_http_cache_rocksdb_bytes_t left,
    ngx_http_cache_rocksdb_bytes_t right)
{
    if (left.len == 0) {
        return right.len == 0 ? 0 : -1;
    }

    if (right.len == 0) {
        return 1;
    }

    return ngx_memn2cmp((u_char *) left.data, (u_char *) right.data,
                        left.len, right.len);
}


static ngx_inline ngx_int_t
ngx_http_cache_purge_state_identity_order(
    ngx_http_cache_rocksdb_bytes_t left_namespace,
    ngx_http_cache_rocksdb_bytes_t left,
    ngx_http_cache_rocksdb_bytes_t right_namespace,
    ngx_http_cache_rocksdb_bytes_t right)
{
    ngx_int_t  rc;

    rc = ngx_http_cache_purge_state_string_order(left_namespace,
                                                 right_namespace);

    if (rc != 0) {
        return rc;
    }

    return ngx_http_cache_purge_state_string_order(left, right);
}


static ngx_inline ngx_int_t
ngx_http_cache_purge_state_order(const ngx_http_cache_purge_tag_rule_t *tag,
    ngx_http_cache_rocksdb_bytes_t namespace_value,
    ngx_http_cache_rocksdb_bytes_t value, ngx_uint_t hash)
{
    ngx_int_t  rc;

    rc = ngx_http_cache_purge_state_string_order(
        tag->rule->select.namespace_value, namespace_value);

    if (rc != 0) {
        return rc;
    }

    if (tag->hash != hash) {
        return tag->hash < hash ? -1 : 1;
    }

    return ngx_memn2cmp((u_char *) tag->value.data, (u_char *) value.data,
                        tag->value.len, value.len);
}


static int
ngx_http_cache_purge_state_tag_compare(const void *a, const void *b)
{
    ngx_http_cache_purge_tag_rule_t  *left, *right;

    left = *(ngx_http_cache_purge_tag_rule_t *const *) a;
    right = *(ngx_http_cache_purge_tag_rule_t *const *) b;

    return ngx_http_cache_purge_state_order(
        left, right->rule->select.namespace_value, right->value, right->hash);
}


static int
ngx_http_cache_purge_state_compare(const void *a, const void *b)
{
    ngx_uint_t                    x, y;
    ngx_http_cache_purge_rule_t  *left, *right;

    left = *(ngx_http_cache_purge_rule_t *const *) a;
    right = *(ngx_http_cache_purge_rule_t *const *) b;
    x = ngx_http_cache_purge_state_group(left->select.type);
    y = ngx_http_cache_purge_state_group(right->select.type);

    if (x != y) {
        return x < y ? -1 : 1;
    }

    return ngx_http_cache_purge_state_identity_order(
        left->select.namespace_value, left->select.value,
        right->select.namespace_value, right->select.value);
}


static void
ngx_http_cache_purge_state_index(ngx_http_cache_purge_state_t *state)
{
    ngx_uint_t                    i, n, j;
    ngx_queue_t                  *q;
    ngx_http_cache_purge_rule_t  *rule, *parent, **index;

    index = state->shared->index;
    ngx_memzero(state->shared->ends, sizeof(state->shared->ends));
    n = 0;
    state->shared->tag_count = 0;

    for (q = ngx_queue_head(&state->shared->rules);
         q != ngx_queue_sentinel(&state->shared->rules); q = ngx_queue_next(q))
    {
        rule = ngx_queue_data(q, ngx_http_cache_purge_rule_t, queue);

        if (!rule->published) {
            continue;
        }

        index[n++] = rule;

        for (j = 0; j < rule->tag_count; j++) {
            state->shared->tags[state->shared->tag_count++] = &rule->tags[j];
        }

        state->shared
            ->ends[ngx_http_cache_purge_state_group(rule->select.type)]++;
    }

    state->shared->ends[1] += state->shared->ends[0];
    state->shared->ends[2] = n;
    ngx_qsort(index, n, sizeof(*index), ngx_http_cache_purge_state_compare);
    ngx_qsort(state->shared->tags, state->shared->tag_count,
              sizeof(state->shared->tags[0]),
              ngx_http_cache_purge_state_tag_compare);

    /* URL and host rules retain their prefix parent links. */
    parent = NULL;

    for (i = 0; i < state->shared->ends[1]; i++) {
        rule = index[i];

        while (parent != NULL
               && (ngx_http_cache_purge_state_group(parent->select.type)
                   != ngx_http_cache_purge_state_group(rule->select.type)
                   || !ngx_http_cache_purge_bytes_equal(
                          parent->select.namespace_value,
                          rule->select.namespace_value)
                   || parent->select.value.len > rule->select.value.len
                   || ngx_memcmp(parent->select.value.data,
                                 rule->select.value.data,
                                 parent->select.value.len)
                      != 0))
        {
            parent = parent->parent;
        }

        rule->parent = parent;
        parent = rule;
    }
}


/* Called under the shared mutex, for published rules only. */
static void
ngx_http_cache_purge_state_local(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_rule_t *rule, ngx_uint_t local)
{
    ngx_atomic_uint_t  before;

    if (rule->local == local) {
        return;
    }

    rule->local = local;

    if (local) {
        state->shared->local_count++;
        before = (ngx_atomic_uint_t) rule->issued;

        if ((uint64_t) before != rule->issued) {
            before = (ngx_atomic_uint_t) -1;
        }

        before = ngx_max(before, state->shared->before);
    } else {
        state->shared->local_count--;
        /* Keep a conservative bound until the last local rule finishes. */
        before = state->shared->local_count ? state->shared->before : 0;
    }

    if (rule->select.type != NGX_HTTP_CACHE_PURGE_SELECT_URL
        && rule->select.type != NGX_HTTP_CACHE_PURGE_SELECT_PREFIX)
    {
        (void) ngx_atomic_fetch_add(&state->shared->complex, local ? 1 : -1);
    }

    ngx_memory_barrier();
    state->shared->before = before;
}


static void
ngx_http_cache_purge_state_publish(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_rule_t *rule, const ngx_http_cache_purge_job_t *job)
{
#if (NGX_HTTP_CACHE_EARLY_GUARD_REQUIRED)
    u_char  id[NGX_HTTP_CACHE_KEY_LEN];
#endif

    rule->retain_until = job->retain_until;

    if (!rule->published) {
        rule->published = 1;
        ngx_http_cache_purge_state_index(state);
        ngx_memory_barrier();
        (void) ngx_atomic_fetch_add(&state->shared->published, 1);

#if (NGX_HTTP_CACHE_EARLY_GUARD_REQUIRED)
        if (state->early_zone) {
            if (rule->select.type == NGX_HTTP_CACHE_PURGE_SELECT_URL
                || rule->select.type == NGX_HTTP_CACHE_PURGE_SELECT_KEY)
            {
                ngx_http_cache_purge_early_id(rule->select.namespace_value.data,
                                              rule->select.namespace_value.len,
                                              rule->select.value.data,
                                              rule->select.value.len, id);

                ngx_http_cache_early_invalidate(state->early_zone, id);

            } else {
                ngx_http_cache_early_invalidate(state->early_zone, NULL);
            }
        }
#endif
    }

    ngx_http_cache_purge_state_local(state, rule, !job->done);
}


static void
ngx_http_cache_purge_state_remove(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_rule_t *rule)
{
    ngx_queue_remove(&rule->queue);
    state->shared->rule_count--;
    state->shared->slots -= ngx_max(rule->tag_count, 1);

    if (rule->published) {
        (void) ngx_atomic_fetch_add(&state->shared->published, -1);
        ngx_http_cache_purge_state_local(state, rule, 0);
    }

    ngx_slab_free_locked(state->pool, rule);
}


#if (NGX_EXT)

ngx_int_t
ngx_http_cache_purge_state_signature(ngx_conf_t *cf, ngx_str_t *signature)
{
    size_t  size;

    size = sizeof("cache-purge:") + sizeof(NGX_MODULE_SIGNATURE)
           + 5 * (NGX_SIZE_T_LEN + 1);
    signature->data = ngx_pnalloc(cf->pool, size);

    if (signature->data == NULL) {
        return NGX_ERROR;
    }

    /* The version 2 signature covers the largest fixed message layout. */
    signature->len =
        ngx_sprintf(signature->data,
                    "cache-purge:%ui:%s:%uz:%uz:%uz:%uz",
                    (ngx_uint_t) NGX_HTTP_CACHE_PURGE_STATE_VERSION,
                    NGX_MODULE_SIGNATURE,
                    sizeof(ngx_http_cache_purge_shared_t),
                    sizeof(ngx_http_cache_purge_rule_t),
                    sizeof(ngx_http_cache_purge_tag_rule_t),
                    sizeof(ngx_http_cache_purge_message_t)
                    + sizeof(ngx_http_cache_purge_data_t))
        - signature->data;

    return NGX_OK;
}


/* A restored zone has no live owners, waiters, or notification channels. */
static void
ngx_http_cache_purge_state_restore(ngx_http_cache_purge_state_t *state)
{
    uint64_t                         now;
    ngx_queue_t                     *q, *next;
    ngx_http_cache_purge_rule_t     *rule;
    ngx_http_cache_purge_message_t  *message;

    now = (uint64_t) ngx_time();
    ngx_shmtx_lock(&state->pool->mutex);

    for (q = ngx_queue_head(&state->shared->messages);
         q != ngx_queue_sentinel(&state->shared->messages); q = next)
    {
        next = ngx_queue_next(q);
        message = ngx_queue_data(q, ngx_http_cache_purge_message_t, all);
        ngx_http_cache_purge_state_free(state, message);
    }

    ngx_queue_init(&state->shared->pending);

    for (q = ngx_queue_head(&state->shared->rules);
         q != ngx_queue_sentinel(&state->shared->rules); q = next)
    {
        next = ngx_queue_next(q);
        rule = ngx_queue_data(q, ngx_http_cache_purge_rule_t, queue);
        rule->references = 0;

        if (!rule->published || (!rule->local && rule->retain_until <= now)) {
            ngx_http_cache_purge_state_remove(state, rule);
        }
    }

    state->shared->readiness = NGX_HTTP_CACHE_PURGE_OFFLINE;
    state->shared->owner = 0;
    state->shared->collected = 0;
    ngx_http_cache_purge_state_index(state);
    ngx_shmtx_unlock(&state->pool->mutex);
}


ngx_int_t
ngx_http_cache_purge_state_import(ngx_shm_zone_t *zone,
    ngx_slab_snapshot_t *snap, uintptr_t root)
{
    u_char                          *p;
    uintptr_t                        head, q, prev;
    uint64_t                         now;
    ngx_uint_t                       i, n;
    ngx_http_cache_purge_job_t       job;
    ngx_http_cache_purge_rule_t      rule, *out;
    ngx_http_cache_purge_state_t    *state;
    ngx_http_cache_purge_shared_t    sh;
    ngx_http_cache_rocksdb_bytes_t  *fields[4];

    p = ngx_slab_snapshot_at(snap, root, sizeof(sh));
    if (p == NULL) {
        return NGX_ERROR;
    }

    ngx_memcpy(&sh, p, sizeof(sh));
    if (sh.version != NGX_HTTP_CACHE_PURGE_STATE_VERSION
        || sh.capacity != zone->shm.size / 2
        || sh.rule_count > NGX_HTTP_CACHE_PURGE_STATE_LIMIT)
    {
        return NGX_ERROR;
    }

    state = zone->data;
    now = (uint64_t) ngx_time();
    head = root + offsetof(ngx_http_cache_purge_shared_t, rules);
    prev = head;
    q = (uintptr_t) sh.rules.next;

    /* No old process owns a message.  Pending durable jobs are replayed. */
    for (i = 0; i < sh.rule_count; i++) {
        if (q == head) {
            return NGX_ERROR;
        }

        /* queue is the first member of a rule */
        p = ngx_slab_snapshot_at(snap, q, sizeof(rule));
        if (p == NULL) {
            return NGX_ERROR;
        }

        ngx_memcpy(&rule, p, sizeof(rule));
        if ((uintptr_t) rule.queue.prev != prev) {
            return NGX_ERROR;
        }

        prev = q;
        q = (uintptr_t) rule.queue.next;

        if (!rule.published || (!rule.local && rule.retain_until <= now)) {
            continue;
        }

        if ((ngx_uint_t) rule.select.type > NGX_HTTP_CACHE_PURGE_SELECT_TAG
            || rule.action > NGX_HTTP_CACHE_PURGE_INVALIDATE)
        {
            return NGX_ERROR;
        }

        ngx_memzero(&job, sizeof(job));
        ngx_memcpy(job.id, rule.id, sizeof(job.id));
        job.action = rule.action;
        job.issued = rule.issued;
        job.retain_until = rule.retain_until;
        job.select = rule.select;

        fields[0] = &job.select.value;
        fields[1] = &job.select.namespace_value;
        fields[2] = &job.select.misc;
        fields[3] = &job.select.host;

        for (n = 0; n < 4; n++) {
            p = ngx_slab_snapshot_at(snap, (uintptr_t) fields[n]->data,
                                     fields[n]->len);
            if (p == NULL) {
                return NGX_ERROR;
            }

            fields[n]->data = p;
        }

        /* The zone is private to master startup until all imports finish. */
        if (ngx_http_cache_purge_state_reserve(state, &job, &out) != NGX_OK
            || out->published)
        {
            return NGX_ERROR;
        }

        out->published = 1;
        state->shared->published++;
        ngx_http_cache_purge_state_local(state, out, rule.local);
    }

    if (q != head || (uintptr_t) sh.rules.prev != prev) {
        return NGX_ERROR;
    }

    ngx_memcpy(state->shared->cleanup, sh.cleanup, sizeof(sh.cleanup));
    ngx_http_cache_purge_state_index(state);

    return NGX_OK;
}

#endif


ngx_int_t
ngx_http_cache_purge_state_init(ngx_shm_zone_t *zone, void *old)
{
    ngx_http_cache_purge_state_t   *state;
    ngx_http_cache_purge_shared_t  *shared;

    state = zone->data;
    state->channel[0] = state->channel[1] = -1;
    state->pool = (ngx_slab_pool_t *) zone->shm.addr;

    if (zone->shm.size < 1024 * 1024) {
        return NGX_ERROR;
    }

    if (old != NULL || zone->shm.exists) {
        shared = state->pool->data;

        if (shared == NULL
            || shared->version != NGX_HTTP_CACHE_PURGE_STATE_VERSION
            || shared->capacity != zone->shm.size / 2)
        {
            return NGX_ERROR;
        }

    } else {
        shared = ngx_slab_calloc(state->pool, sizeof(*shared));

        if (shared == NULL) {
            return NGX_ERROR;
        }

        shared->version = NGX_HTTP_CACHE_PURGE_STATE_VERSION;
        shared->capacity = zone->shm.size / 2;
        ngx_queue_init(&shared->rules);
        ngx_queue_init(&shared->messages);
        ngx_queue_init(&shared->pending);
        state->pool->data = shared;
    }

    state->shared = shared;

#if (NGX_EXT)
    if (old == NULL && zone->shm.exists && zone->restore) {
        ngx_http_cache_purge_state_restore(state);
    }
#endif

    return NGX_OK;
}


ngx_int_t
ngx_http_cache_purge_state_enqueue(ngx_http_cache_purge_state_t *state,
    ngx_uint_t type, const void *input, ngx_http_cache_purge_message_t **out)
{
    size_t                               size, payload;
    ngx_int_t                            rc;
    ngx_http_cache_purge_rule_t         *rule;
    ngx_http_cache_purge_work_t          work;
    ngx_http_cache_purge_shared_t       *shared;
    ngx_http_cache_purge_message_t      *message;
    const ngx_http_cache_purge_entry_t  *entry;

    *out = NULL;

    if (type > NGX_HTTP_CACHE_PURGE_LOOKUP || input == NULL) {
        return NGX_ERROR;
    }

    work.type = type;
    payload = sizeof(ngx_http_cache_purge_job_t);

    if (type == NGX_HTTP_CACHE_PURGE_RECORD
        || type == NGX_HTTP_CACHE_PURGE_LOOKUP)
    {
        entry = input;
        if (entry->tag_count > NGX_HTTP_CACHE_PURGE_TAG_MAX) {
            return NGX_ERROR;
        }

        payload = offsetof(ngx_http_cache_purge_entry_t, tags)
                  + entry->tag_count * sizeof(entry->tags[0]);
        ngx_memcpy(&work.data.entry, entry, payload);

    } else if (type == NGX_HTTP_CACHE_PURGE_SUBMIT) {
        work.data.job = *(const ngx_http_cache_purge_job_t *) input;

    } else {
        ngx_memzero(&work.data.job, sizeof(work.data.job));
        ngx_memcpy(work.data.job.id,
                   ((const ngx_http_cache_purge_job_t *) input)->id, 16);
    }

    if (ngx_http_cache_purge_state_size(&work) != NGX_OK) {
        return NGX_ERROR;
    }

    size = sizeof(*message) + payload + (work.size - sizeof(work));
    shared = state->shared;
    ngx_shmtx_lock(&state->pool->mutex);

    if (type == NGX_HTTP_CACHE_PURGE_SUBMIT
        && shared->readiness == NGX_HTTP_CACHE_PURGE_RESTORE_BUSY
        && ngx_http_cache_purge_state_find(state, work.data.job.id) == NULL)
    {
        ngx_shmtx_unlock(&state->pool->mutex);
        return NGX_AGAIN;
    }

    if (shared->message_count == NGX_HTTP_CACHE_PURGE_STATE_LIMIT
        || size > shared->capacity - shared->message_bytes)
    {
        ngx_shmtx_unlock(&state->pool->mutex);

        return NGX_BUSY;
    }

    message = ngx_slab_alloc_locked(state->pool, size);

    if (message == NULL) {
        ngx_shmtx_unlock(&state->pool->mutex);

        return NGX_BUSY;
    }

    if (type == NGX_HTTP_CACHE_PURGE_SUBMIT) {
        rc = ngx_http_cache_purge_state_reserve(state, &work.data.job, &rule);

        if (rc != NGX_OK) {
            ngx_slab_free_locked(state->pool, message);
            ngx_shmtx_unlock(&state->pool->mutex);

            return rc;
        }

        rule->references++;
    }

    shared->message_count++;
    shared->message_bytes += size;
    ngx_shmtx_unlock(&state->pool->mutex);

    /* This allocation is private until it is linked; copy outside the lock. */
    message->owner = type == NGX_HTTP_CACHE_PURGE_RECORD ? 0 : ngx_pid;
    message->executor = 0;
    message->state = NGX_HTTP_CACHE_PURGE_PENDING;
    message->bytes = size;
    message->result = 0;
    message->type = type;
    message->payload = payload;
    ngx_memzero(&message->match, sizeof(message->match));
    ngx_http_cache_purge_copy_fields(&work, (u_char *) (message + 1) + payload);
    ngx_memcpy(message + 1, &work.data, payload);

    ngx_shmtx_lock(&state->pool->mutex);
    ngx_queue_insert_tail(&shared->messages, &message->all);
    ngx_queue_insert_tail(&shared->pending, &message->pending);
    ngx_shmtx_unlock(&state->pool->mutex);

    if (type != NGX_HTTP_CACHE_PURGE_RECORD) {
        *out = message;
    }

    if (state->channel[1] != -1) {
        if (ngx_write_fd(state->channel[1], "q", 1) == NGX_ERROR
            && ngx_errno != NGX_EAGAIN)
        {
            ngx_log_error(NGX_LOG_WARN, ngx_cycle->log, ngx_errno,
                          "cache purge queue notification failed");
        }
    }

    return NGX_OK;
}


ngx_int_t
ngx_http_cache_purge_state_take(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_work_t *work, ngx_http_cache_purge_message_t **out,
    ngx_uint_t records_only)
{
    ngx_queue_t                     *q;
    ngx_http_cache_purge_message_t  *message;

    *out = NULL;
    ngx_shmtx_lock(&state->pool->mutex);

    q = ngx_queue_head(&state->shared->pending);

    /* TAG lookups depend on the complete rule set, catalog writes do not. */
    if (!records_only
        && (state->shared->readiness == NGX_HTTP_CACHE_PURGE_RESTORING
            || state->shared->readiness == NGX_HTTP_CACHE_PURGE_RESTORE_BUSY))
    {
        while (q != ngx_queue_sentinel(&state->shared->pending)) {
            message = ngx_queue_data(q, ngx_http_cache_purge_message_t,
                                     pending);
            if (message->type != NGX_HTTP_CACHE_PURGE_LOOKUP) {
                break;
            }

            q = ngx_queue_next(q);
        }
    }

    if (q == ngx_queue_sentinel(&state->shared->pending)) {
        ngx_shmtx_unlock(&state->pool->mutex);
        return NGX_DECLINED;
    }

    message = ngx_queue_data(q, ngx_http_cache_purge_message_t, pending);

    if (records_only && message->type != NGX_HTTP_CACHE_PURGE_RECORD) {
        ngx_shmtx_unlock(&state->pool->mutex);
        return NGX_DECLINED;
    }

    ngx_queue_remove(q);
    message->state = NGX_HTTP_CACHE_PURGE_RUNNING;
    message->executor = ngx_pid;
    ngx_shmtx_unlock(&state->pool->mutex);

    work->type = message->type;
    work->size = sizeof(*work) + message->bytes - sizeof(*message)
                 - message->payload;
    work->match = message->match;
    ngx_memcpy(&work->data, message + 1, message->payload);
    ngx_http_cache_purge_copy_fields(work, (u_char *) (work + 1));
    *out = message;

    return NGX_OK;
}


static void
ngx_http_cache_purge_state_free(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_message_t *message)
{
    ngx_queue_remove(&message->all);
    state->shared->message_count--;
    state->shared->message_bytes -= message->bytes;
    ngx_slab_free_locked(state->pool, message);
}


void
ngx_http_cache_purge_state_result(ngx_http_cache_purge_job_t *dst,
    const ngx_http_cache_purge_job_t *src)
{
    *dst = *src;
    ngx_memzero(&dst->select, sizeof(dst->select));
    ngx_memzero(&dst->bookmark, sizeof(dst->bookmark));
}


void
ngx_http_cache_purge_state_complete(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_message_t *message, int result, const void *output)
{
    ngx_http_cache_purge_job_t        *stored;
    const ngx_http_cache_purge_job_t  *job;
    ngx_http_cache_purge_rule_t       *rule;

    stored = NULL;
    job = NULL;

    if (message->type == NGX_HTTP_CACHE_PURGE_SUBMIT
        || message->type == NGX_HTTP_CACHE_PURGE_STATUS)
    {
        stored = (ngx_http_cache_purge_job_t *) (message + 1);
        job = output;

        if (result == 0
            && (job == NULL || ngx_memcmp(job->id, stored->id, 16) != 0))
        {
            result = NGX_HTTP_CACHE_ROCKSDB_CORRUPT;
            job = NULL;
        }
    }

    ngx_shmtx_lock(&state->pool->mutex);

    if (message->type == NGX_HTTP_CACHE_PURGE_SUBMIT) {
        rule = ngx_http_cache_purge_state_find(state, stored->id);

        if (rule != NULL) {
            rule->references--;

            if (result == 0 && job != NULL) {
                ngx_http_cache_purge_state_publish(state, rule, job);
            } else if (!rule->published && rule->references == 0) {
                ngx_http_cache_purge_state_remove(state, rule);
            }
        }
    }

    message->result = result;

    if (message->type == NGX_HTTP_CACHE_PURGE_LOOKUP && output != NULL) {
        message->match = *(const ngx_http_cache_purge_match_t *) output;
    }

    if (job != NULL) {
        ngx_http_cache_purge_state_result(stored, job);
    }

    message->state = NGX_HTTP_CACHE_PURGE_COMPLETE;

    if (message->owner == 0) {
        ngx_http_cache_purge_state_free(state, message);
    }

    ngx_shmtx_unlock(&state->pool->mutex);
}


ngx_int_t
ngx_http_cache_purge_state_poll(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_message_t **message, int *result, void *output)
{
    ngx_http_cache_purge_message_t  *m;

    m = *message;

    if (m == NULL) {
        return NGX_DECLINED;
    }

    ngx_shmtx_lock(&state->pool->mutex);

    if (m->state != NGX_HTTP_CACHE_PURGE_COMPLETE) {
        ngx_shmtx_unlock(&state->pool->mutex);

        return NGX_AGAIN;
    }

    *result = m->result;

    if (m->type == NGX_HTTP_CACHE_PURGE_LOOKUP) {
        *(ngx_http_cache_purge_match_t *) output = m->match;
    } else {
        ngx_http_cache_purge_state_result(output, (void *) (m + 1));
    }

    ngx_http_cache_purge_state_free(state, m);
    *message = NULL;
    ngx_shmtx_unlock(&state->pool->mutex);

    return NGX_OK;
}


void
ngx_http_cache_purge_state_detach(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_purge_message_t **message)
{
    ngx_http_cache_purge_message_t  *m;

    m = *message;

    if (m == NULL) {
        return;
    }

    ngx_shmtx_lock(&state->pool->mutex);
    m->owner = 0;

    if (m->state == NGX_HTTP_CACHE_PURGE_COMPLETE) {
        ngx_http_cache_purge_state_free(state, m);
    }

    *message = NULL;
    ngx_shmtx_unlock(&state->pool->mutex);
}


ngx_int_t
ngx_http_cache_purge_copy_job(ngx_http_cache_purge_work_t *work,
    const ngx_http_cache_purge_job_t *job)
{
    work->type = NGX_HTTP_CACHE_PURGE_SUBMIT;
    work->data.job = *job;

    if (ngx_http_cache_purge_state_size(work) != NGX_OK) {
        return NGX_ERROR;
    }

    ngx_http_cache_purge_copy_fields(work, (u_char *) (work + 1));

    return NGX_OK;
}


ngx_int_t
ngx_http_cache_purge_state_install(ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_job_t *job)
{
    ngx_int_t                     rc;
    ngx_http_cache_purge_rule_t  *rule;
    ngx_http_cache_purge_work_t   work;

    work.type = NGX_HTTP_CACHE_PURGE_SUBMIT;
    work.data.job = *job;

    if (ngx_http_cache_purge_state_size(&work) != NGX_OK) {
        return NGX_ERROR;
    }

    ngx_shmtx_lock(&state->pool->mutex);
    rc = ngx_http_cache_purge_state_reserve(state, job, &rule);

    if (rc == NGX_OK) {
        ngx_http_cache_purge_state_publish(state, rule, job);
    }

    ngx_shmtx_unlock(&state->pool->mutex);

    return rc;
}


void
ngx_http_cache_purge_state_finish(ngx_http_cache_purge_state_t *state,
    const u_char id[16])
{
    ngx_http_cache_purge_rule_t  *rule;

    ngx_shmtx_lock(&state->pool->mutex);
    rule = ngx_http_cache_purge_state_find(state, id);

    if (rule != NULL && rule->published) {
        ngx_http_cache_purge_state_local(state, rule, 0);
    }

    ngx_shmtx_unlock(&state->pool->mutex);
}


static ngx_uint_t
ngx_http_cache_purge_state_matches(const ngx_http_cache_purge_select_t *s,
    const ngx_http_cache_purge_entry_t *entry)
{
    if (!ngx_http_cache_purge_bytes_equal(s->namespace_value,
                                          entry->namespace_value))
    {
        return 0;
    }

    switch (s->type) {
    case NGX_HTTP_CACHE_PURGE_SELECT_URL:
        return ngx_http_cache_purge_bytes_equal(s->value, entry->url);

    case NGX_HTTP_CACHE_PURGE_SELECT_KEY:
        return ngx_http_cache_purge_bytes_equal(s->value, entry->url)
               && ngx_http_cache_purge_bytes_equal(s->misc, entry->misc);

    case NGX_HTTP_CACHE_PURGE_SELECT_PREFIX:
        return s->value.len <= entry->url.len
               && ngx_memcmp(s->value.data, entry->url.data, s->value.len)
                  == 0;

    case NGX_HTTP_CACHE_PURGE_SELECT_HOST:
        return ngx_http_cache_purge_bytes_equal(s->value, entry->host);

    case NGX_HTTP_CACHE_PURGE_SELECT_TAG:
        /* The indexed lookup has already matched the TAG bytes. */
        return !s->host_scope
               || ngx_http_cache_purge_bytes_equal(s->host, entry->host);
    }

    return 0;
}


static void
ngx_http_cache_purge_state_apply(ngx_http_cache_purge_rule_t *rule,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_http_cache_purge_match_t *match, ngx_uint_t local_only)
{
    uint64_t  *local, *propagate;

    if (!rule->published
        || (!rule->local && (local_only || rule->retain_until <= now))
        || !ngx_http_cache_purge_state_matches(&rule->select, entry))
    {
        return;
    }

    if (rule->action == NGX_HTTP_CACHE_PURGE_DELETE) {
        local = &match->delete_before;
        propagate = &match->propagate_delete;
    } else {
        local = &match->invalidate_before;
        propagate = &match->propagate_invalidate;
    }

    if (rule->local) {
        *local = ngx_max(*local, rule->issued);
    }

    if (rule->retain_until > now) {
        *propagate = ngx_max(*propagate, rule->issued);
    }
}


static void
ngx_http_cache_purge_state_lookup(ngx_http_cache_purge_state_t *state,
    ngx_uint_t group, ngx_http_cache_rocksdb_bytes_t value,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_http_cache_purge_match_t *match, ngx_uint_t local_only)
{
    ngx_uint_t                    start, low, high, middle;
    ngx_http_cache_purge_rule_t  *rule, **index;

    index = state->shared->index;
    start = group == 0 ? 0 : state->shared->ends[group - 1];
    low = start;
    high = state->shared->ends[group];

    if (low == high) {
        return;
    }

    while (low < high) {
        middle = (low + high) / 2;
        rule = index[middle];

        if (ngx_http_cache_purge_state_identity_order(
                rule->select.namespace_value, rule->select.value,
                entry->namespace_value, value)
            <= 0)
        {
            low = middle + 1;
        } else {
            high = middle;
        }
    }

    rule = low == start ? NULL : index[low - 1];

    if (rule != NULL
        && !ngx_http_cache_purge_bytes_equal(rule->select.namespace_value,
                                             entry->namespace_value))
    {
        return;
    }

    for (/* void */; rule != NULL; rule = rule->parent) {
        if (group != 0
            && !ngx_http_cache_purge_bytes_equal(rule->select.value, value))
        {
            break;
        }

        ngx_http_cache_purge_state_apply(rule, entry, now, match, local_only);
    }
}


/* The caller holds the lock and has more than four TAG rules. */
static void
ngx_http_cache_purge_state_tag_lookup(ngx_http_cache_purge_state_t *state,
    ngx_http_cache_rocksdb_bytes_t value,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_http_cache_purge_match_t *match, ngx_uint_t local_only)
{
    ngx_uint_t                        start, low, high, middle, hash;
    ngx_http_cache_purge_tag_rule_t  *tag, **index;

    index = state->shared->tags;
    start = 0;
    low = start;
    high = state->shared->tag_count;
    hash = ngx_hash_key((u_char *) value.data, value.len);

    if (ngx_http_cache_purge_state_order(index[low], entry->namespace_value,
                                         value, hash) > 0
        || ngx_http_cache_purge_state_order(index[high - 1],
                                            entry->namespace_value,
                                            value, hash) < 0)
    {
        return;
    }

    while (low < high) {
        middle = (low + high) / 2;
        tag = index[middle];

        if (ngx_http_cache_purge_state_order(tag, entry->namespace_value,
                                             value, hash) <= 0)
        {
            low = middle + 1;
        } else {
            high = middle;
        }
    }

    while (low > start) {
        tag = index[--low];

        if (ngx_http_cache_purge_state_order(tag, entry->namespace_value,
                                             value, hash) != 0)
        {
            break;
        }

        ngx_http_cache_purge_state_apply(tag->rule, entry, now, match,
                                         local_only);
    }
}


static ngx_int_t
ngx_http_cache_purge_state_select(ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_http_cache_purge_match_t *match, ngx_uint_t url_only,
    ngx_uint_t local_only)
{
    ngx_uint_t                        i, j;
    ngx_http_cache_purge_rule_t      *rule;
    ngx_http_cache_purge_tag_rule_t  *tag;

    ngx_memzero(match, sizeof(*match));

    if (state->shared->published == 0) {
        return NGX_DECLINED;
    }

    if (entry->tag_count > NGX_HTTP_CACHE_PURGE_TAG_MAX) {
        return NGX_ERROR;
    }

    ngx_shmtx_lock(&state->pool->mutex);

    if (url_only && state->shared->complex != 0) {
        ngx_shmtx_unlock(&state->pool->mutex);

        return NGX_AGAIN;
    }

    ngx_http_cache_purge_state_lookup(state, 0, entry->url, entry, now, match,
                                      local_only);

    if (!url_only) {
        ngx_http_cache_purge_state_lookup(state, 1, entry->host, entry, now,
                                          match, local_only);

        if (state->shared->tag_count <= 4) {
            /* A small TAG group is cheaper to compare directly. */

            for (i = 0; i < state->shared->tag_count; i++) {
                tag = state->shared->tags[i];
                rule = tag->rule;

                if ((!rule->local && (local_only || rule->retain_until <= now))
                    || !ngx_http_cache_purge_state_matches(&rule->select,
                                                           entry))
                {
                    continue;
                }

                for (j = 0; j < entry->tag_count; j++) {
                    if (ngx_http_cache_purge_bytes_equal(tag->value,
                                                         entry->tags[j]))
                    {
                        ngx_http_cache_purge_state_apply(rule, entry, now,
                                                         match, local_only);
                        break;
                    }
                }
            }
        } else {
            for (i = 0; i < entry->tag_count; i++) {
                ngx_http_cache_purge_state_tag_lookup(
                    state, entry->tags[i], entry, now, match, local_only);
            }
        }
    }

    ngx_shmtx_unlock(&state->pool->mutex);

    return match->delete_before || match->invalidate_before
           || match->propagate_delete || match->propagate_invalidate ?
               NGX_OK :
               NGX_DECLINED;
}


ngx_int_t
ngx_http_cache_purge_state_match(ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_http_cache_purge_match_t *match)
{
    return ngx_http_cache_purge_state_select(state, entry, now, match, 0, 0);
}


ngx_int_t
ngx_http_cache_purge_state_match_local(ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_http_cache_purge_match_t *match)
{
    return ngx_http_cache_purge_state_select(state, entry, now, match, 0, 1);
}


/* NGX_AGAIN requires the caller to supply the remaining identity fields. */
ngx_int_t
ngx_http_cache_purge_state_match_url(ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now,
    ngx_http_cache_purge_match_t *match)
{
    return ngx_http_cache_purge_state_select(state, entry, now, match, 1, 1);
}


ngx_uint_t
ngx_http_cache_purge_state_tagged(ngx_http_cache_purge_state_t *state,
    const ngx_http_cache_purge_entry_t *entry, uint64_t now)
{
    ngx_uint_t                    i, found;
    ngx_http_cache_purge_rule_t  *rule;

    if (state->shared->published == 0) {
        return 0;
    }

    found = 0;
    ngx_shmtx_lock(&state->pool->mutex);

    for (i = state->shared->ends[1]; i < state->shared->ends[2]; i++) {
        rule = state->shared->index[i];

        if (rule->retain_until > now
            && ngx_http_cache_purge_bytes_equal(rule->select.namespace_value,
                                                entry->namespace_value)
            && (!rule->select.host_scope
                || ngx_http_cache_purge_bytes_equal(rule->select.host,
                                                    entry->host)))
        {
            found = 1;
            break;
        }
    }

    ngx_shmtx_unlock(&state->pool->mutex);

    return found;
}


static int
ngx_http_cache_purge_pid_compare(const void *a, const void *b)
{
    ngx_pid_t  left, right;

    left = *(const ngx_pid_t *) a;
    right = *(const ngx_pid_t *) b;

    return (left > right) - (left < right);
}


void
ngx_http_cache_purge_state_collect(ngx_http_cache_purge_state_t *state,
    uint64_t now)
{
    ngx_uint_t                       i, count, dead;
    ngx_queue_t                     *q, *next;
    ngx_http_cache_purge_rule_t     *rule;
    ngx_http_cache_purge_message_t  *message;
    ngx_pid_t                        pids[2 * NGX_HTTP_CACHE_PURGE_STATE_LIMIT];

    ngx_shmtx_lock(&state->pool->mutex);

    if (state->shared->collected == now) {
        ngx_shmtx_unlock(&state->pool->mutex);

        return;
    }

    state->shared->collected = now;

    for (q = ngx_queue_head(&state->shared->rules);
         q != ngx_queue_sentinel(&state->shared->rules); q = next)
    {
        next = ngx_queue_next(q);
        rule = ngx_queue_data(q, ngx_http_cache_purge_rule_t, queue);

        if (!rule->local && rule->references == 0 && rule->retain_until <= now)
        {
            ngx_http_cache_purge_state_remove(state, rule);
        }
    }

    if (state->shared->ends[2] != state->shared->published) {
        ngx_http_cache_purge_state_index(state);
    }

    count = 0;

    for (q = ngx_queue_head(&state->shared->messages);
         q != ngx_queue_sentinel(&state->shared->messages);
         q = ngx_queue_next(q))
    {
        message = ngx_queue_data(q, ngx_http_cache_purge_message_t, all);

        if (message->owner != 0) {
            pids[count++] = message->owner;
        }

        if (message->state == NGX_HTTP_CACHE_PURGE_RUNNING) {
            pids[count++] = message->executor;
        }
    }

    ngx_shmtx_unlock(&state->pool->mutex);

    /* Process probes must not hold the lock used by request rule matching. */
    if (count > 1) {
        ngx_qsort(pids, count, sizeof(ngx_pid_t),
                  ngx_http_cache_purge_pid_compare);
    }

    dead = 0;

    for (i = 0; i < count; i++) {
        if (i != 0 && pids[i] == pids[i - 1]) {
            continue;
        }

        if (kill(pids[i], 0) == -1 && ngx_errno == NGX_ESRCH) {
            pids[dead++] = pids[i];
        }
    }

    if (dead == 0) {
        return;
    }

    ngx_shmtx_lock(&state->pool->mutex);

    for (q = ngx_queue_head(&state->shared->messages);
         q != ngx_queue_sentinel(&state->shared->messages); q = next)
    {
        next = ngx_queue_next(q);
        message = ngx_queue_data(q, ngx_http_cache_purge_message_t, all);

        for (i = 0; i < dead; i++) {
            if (message->owner == pids[i]) {
                message->owner = 0;
            }

            if (message->state == NGX_HTTP_CACHE_PURGE_RUNNING
                && message->executor == pids[i])
            {
                message->state = NGX_HTTP_CACHE_PURGE_PENDING;
                message->executor = 0;
                ngx_queue_insert_tail(&state->shared->pending,
                                      &message->pending);
            }
        }

        if (message->state == NGX_HTTP_CACHE_PURGE_COMPLETE
            && message->owner == 0)
        {
            ngx_http_cache_purge_state_free(state, message);
        }
    }

    ngx_shmtx_unlock(&state->pool->mutex);
}


void
ngx_http_cache_purge_state_stats(ngx_http_cache_purge_state_t *state,
    ngx_uint_t *rules, ngx_uint_t *messages, size_t *bytes)
{
    ngx_shmtx_lock(&state->pool->mutex);
    *rules = state->shared->rule_count;
    *messages = state->shared->message_count;
    *bytes = state->shared->message_bytes;
    ngx_shmtx_unlock(&state->pool->mutex);
}


void
ngx_http_cache_purge_state_cleanup_stats(ngx_http_cache_purge_state_t *state,
    uint64_t stats[3])
{
    ngx_memzero(stats, 3 * sizeof(*stats));

    if (state->shared != NULL) {
        ngx_shmtx_lock(&state->pool->mutex);
        ngx_memcpy(stats, state->shared->cleanup, 3 * sizeof(*stats));
        ngx_shmtx_unlock(&state->pool->mutex);
    }
}


ngx_uint_t
ngx_http_cache_purge_state_ready(ngx_http_cache_purge_state_t *state)
{
    return state->shared->readiness == NGX_HTTP_CACHE_PURGE_READY;
}


ngx_uint_t
ngx_http_cache_purge_store_ready(ngx_http_cache_purge_state_t *state)
{
    return state->shared->readiness != NGX_HTTP_CACHE_PURGE_OFFLINE;
}


ngx_uint_t
ngx_http_cache_purge_state_active(ngx_http_cache_purge_state_t *state)
{
    return state->shared->published;
}


ngx_uint_t
ngx_http_cache_purge_state_filtering(ngx_http_cache_purge_state_t *state,
    uint64_t date)
{
    ngx_atomic_uint_t  before;

    before = state->shared->before;

    return before != 0 && (before == (ngx_atomic_uint_t) -1 || date < before);
}


/* Local rules that require fields other than the URL. */
ngx_uint_t
ngx_http_cache_purge_state_complex(ngx_http_cache_purge_state_t *state)
{
    return state->shared->complex;
}


/* Make room for a durable rule before admitting more new selectors. */
ngx_uint_t
ngx_http_cache_purge_state_drain(ngx_http_cache_purge_state_t *state,
    u_char id[16])
{
    ngx_queue_t                  *q, *rules;
    ngx_http_cache_purge_rule_t  *rule;

    ngx_shmtx_lock(&state->pool->mutex);
    state->shared->readiness = NGX_HTTP_CACHE_PURGE_RESTORE_BUSY;
    rules = &state->shared->rules;

    for (q = ngx_queue_head(rules); q != ngx_queue_sentinel(rules);
         q = ngx_queue_next(q))
    {
        rule = ngx_queue_data(q, ngx_http_cache_purge_rule_t, queue);

        if (rule->local) {
            ngx_memcpy(id, rule->id, 16);
            ngx_shmtx_unlock(&state->pool->mutex);
            return 1;
        }
    }

    ngx_shmtx_unlock(&state->pool->mutex);

    return 0;
}


ngx_uint_t
ngx_http_cache_purge_state_pending(ngx_http_cache_purge_state_t *state)
{
    ngx_uint_t  pending;

    ngx_shmtx_lock(&state->pool->mutex);
    pending = !ngx_queue_empty(&state->shared->pending);
    ngx_shmtx_unlock(&state->pool->mutex);

    return pending;
}


void
ngx_http_cache_purge_state_account(ngx_http_cache_purge_state_t *state,
    ngx_uint_t retained, ngx_uint_t failed)
{
    ngx_shmtx_lock(&state->pool->mutex);
    state->shared->cleanup[0]++;
    state->shared->cleanup[1] += retained;
    state->shared->cleanup[2] += failed;
    ngx_shmtx_unlock(&state->pool->mutex);
}


void
ngx_http_cache_purge_state_open(ngx_http_cache_purge_state_t *state)
{
    ngx_shmtx_lock(&state->pool->mutex);
    state->shared->owner = ngx_pid;
    state->shared->readiness = NGX_HTTP_CACHE_PURGE_RESTORING;
    ngx_shmtx_unlock(&state->pool->mutex);
}


void
ngx_http_cache_purge_state_loaded(ngx_http_cache_purge_state_t *state)
{
    ngx_memory_barrier();
    state->shared->readiness = NGX_HTTP_CACHE_PURGE_READY;
}


void
ngx_http_cache_purge_state_close(ngx_http_cache_purge_state_t *state)
{
    ngx_shmtx_lock(&state->pool->mutex);

    if (state->shared->owner == ngx_pid) {
        state->shared->readiness = NGX_HTTP_CACHE_PURGE_OFFLINE;
        state->shared->owner = 0;
    }

    ngx_shmtx_unlock(&state->pool->mutex);
}
