# Changelog

See the [repository tags](https://github.com/HanadaLee/ngx_http_cache_purge_module/tags) for the full release history.

## 5.1.1

`cache_purge_operation_headers` now takes literal request header names for `id` and `issued_at`; `$http_*` expressions are no longer accepted.

```nginx
cache_purge_operation_headers id=X-Cache-Purge-Operation-Id issued_at=X-Cache-Purge-Issued-At;
```

## 5.1.0

- Cache lookup, indexing, and purge selection share the `cache_key_*` components. `cache_purge_key_*` was removed. `$cache_key_base` selects the cache zone; `$cache_key_full` is the native cache key. All purge selectors and operation-status lookups are namespace-scoped. An empty namespace matches only the empty namespace.
- `cache_purge_tag` was renamed to `cache_purge_tags`. Locations or `when` blocks can select different tag inputs for cached responses and PURGE requests.
- Management selectors take value expressions. Operation inputs and propagation headers are configured separately with `cache_purge_operation_headers` and `cache_purge_propagation_headers`.
- The key, RocksDB, and purge modules must be rebuilt together. Existing cache contents, the persistent index, and saved state are incompatible. This release requires a full stop and start with empty cache and index directories and no saved state file; a reload is insufficient.

## 5.0.0

Purge handling is enabled per protocol with `*_cache_purge on;`. Delete and Invalidate are submitted as `PURGE` requests and can select entries across cache zones. Management locations use nginx access controls.
