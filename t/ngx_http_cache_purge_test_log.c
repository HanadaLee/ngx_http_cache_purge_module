
/*
 * Copyright (C) Hanada
 */


#include <ngx_config.h>
#include <ngx_core.h>


/* Use nginx file, slab and mutex operations with a standalone test log. */
void
ngx_debug_point(void)
{
    abort();
}


void
ngx_log_error_core(ngx_uint_t level, ngx_log_t *log, ngx_err_t err,
    const char *fmt, ...)
{
    if (level <= NGX_LOG_ALERT) {
        fprintf(stderr, "unexpected nginx error: %s\n", fmt);
        abort();
    }
}
