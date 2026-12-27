#!/usr/bin/env bash
# Download immutable inputs into a new test-source directory.
set -euo pipefail
: "${NGINX_VERSION:?Set an exact nginx version}"
: "${TEST_SOURCE_DIR:?Set a new directory for test inputs}"
[[ "$NGINX_VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]
repo=$(cd "$(dirname "$0")/.." && pwd)
if [[ -e "$TEST_SOURCE_DIR" ]]; then
    echo 'TEST_SOURCE_DIR must not already exist' >&2
    exit 1
fi
mkdir -p "$TEST_SOURCE_DIR/nginx"
case "${NGINX_VARIANT:-nginx}" in
    nginx|nginx-patched)
        source="https://nginx.org/download/nginx-$NGINX_VERSION.tar.gz"
        ;;
    nginx-ext)
        [[ "$NGINX_VERSION" == 1.31.11 ]]
        revision=bfd778b4974409deca0a980589c6325bab7162a0
        source="https://git.hanada.info/hanada/nginx-ext/-/archive/$revision/nginx-ext-$revision.tar.gz"
        for dependency in \
            ngx_expr_module:0152e4eefcc668ea45bf31e826b35a9e81aca017 \
            ngx_http_proxy_filter_module:22f664aef6937d01f78c6aa81208ce875850f10d
        do
            name="${dependency%%:*}"
            commit="${dependency#*:}"
            mkdir "$TEST_SOURCE_DIR/$name"
            sh "$repo/t/download.sh" \
                "https://git.hanada.info/hanada/$name/-/archive/$commit/$name-$commit.tar.gz" \
                "$TEST_SOURCE_DIR/$name.tar.gz"
            tar --no-same-owner -xzf "$TEST_SOURCE_DIR/$name.tar.gz" \
                --strip-components=1 -C "$TEST_SOURCE_DIR/$name"
        done
        ;;
    *)
        echo 'NGINX_VARIANT must be nginx, nginx-patched or nginx-ext' >&2
        exit 1
        ;;
esac
sh "$repo/t/download.sh" "$source" "$TEST_SOURCE_DIR/nginx.tar.gz"
tar --no-same-owner -xzf "$TEST_SOURCE_DIR/nginx.tar.gz" --strip-components=1 -C "$TEST_SOURCE_DIR/nginx"
if [[ "${NGINX_VARIANT:-nginx}" != nginx ]]; then
    if [[ "$NGINX_VARIANT" == nginx-ext ]]; then
        patch_file="$TEST_SOURCE_DIR/ngx_http_proxy_filter_module/patches/nginx-ext-1.31.9+.patch"
        if [[ ! -f "$patch_file" ]]; then
            patch_file="$TEST_SOURCE_DIR/ngx_http_proxy_filter_module/patches/nginx-request-builder-1.31.9+.patch"
        fi
        patch --batch --forward --fuzz=0 -d "$TEST_SOURCE_DIR/nginx" -p1 \
            < "$patch_file"
    else
        [[ "$NGINX_VERSION" == 1.31.8 ]]
    fi
    bash "$repo/util/apply-nginx-patches.sh" "$TEST_SOURCE_DIR/nginx"
fi

git -C "$TEST_SOURCE_DIR/nginx" init -q
git -C "$TEST_SOURCE_DIR/nginx" add .
git -C "$TEST_SOURCE_DIR/nginx" -c user.name='Test source snapshot' -c user.email='test@localhost' \
    commit -qm "${NGINX_VARIANT:-nginx} $NGINX_VERSION source archive: $source"
sha256sum "$TEST_SOURCE_DIR"/*.tar.gz
