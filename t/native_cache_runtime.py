#!/usr/bin/env python3
"""Verify native expiry, in-memory purged, and restart degradation."""
import argparse
import fcntl
import hashlib
import http.client
import http.server
import io
import json
import os
import re
import signal
import socket
import socketserver
import struct
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlsplit

parser = argparse.ArgumentParser()
parser.add_argument('--nginx', type=Path, required=True)
parser.add_argument('--nginx-ref', default='HEAD')
parser.add_argument('--extension', type=int, choices=(0, 1), required=True)
parser.add_argument('--output', type=Path, required=True)
parser.add_argument('--reuse-build', type=Path)
parser.add_argument('--backend', type=Path,
                    help='Directory containing the RocksDB backend archive')
parser.add_argument('--sanitize', action='store_true')
parser.add_argument('--public-module', action='store_true')
parser.add_argument('--no-thread-pool', action='store_true')
parser.add_argument('--expr', type=Path)
parser.add_argument('--proxy-filter', type=Path)
parser.add_argument('--slice', action='store_true')
parser.add_argument('--protocols', action='store_true')
parser.add_argument('--ssl', action='store_true')
parser.add_argument('--state', action='store_true',
                    help='Persist native cache zones and the purge state zone')
parser.add_argument('--cache-io', action='store_true',
                    help='Exercise sendfile and cached native file descriptors')
args = parser.parse_args()
cache_io = '''sendfile on;
    open_file_cache max=10000 inactive=20s;
    open_file_cache_valid 10s;
    open_file_cache_min_uses 2;
    open_file_cache_errors on;''' if args.cache_io else '''
    open_file_cache max=128 inactive=30s;
    open_file_cache_valid 30s;
    open_file_cache_min_uses 1;'''
if args.public_module:
    assert args.backend, '--public-module requires --backend'
if args.slice or args.protocols:
    assert args.public_module, 'extended HTTP checks require --public-module'
if args.state:
    assert args.public_module and args.extension, '--state requires the public module and --extension 1'
repo = Path(__file__).resolve().parent.parent
root = args.reuse_build or Path(tempfile.mkdtemp(prefix='cache-native-runtime-'))
build, addon, run = root / 'nginx', root / 'addon', root / 'run'
if args.reuse_build and run.exists():
    run = Path(tempfile.mkdtemp(prefix='run-', dir=root))
for directory in (build, addon, run, run / 'cache', run / 'logs'):
    directory.mkdir(exist_ok=bool(args.reuse_build))
if args.backend:
    (run / 'store').mkdir()
    (run / 'cache2').mkdir()
git = ['git', '-c', 'safe.directory=' + str(args.nginx), '-C', str(args.nginx)]
revision = subprocess.check_output(git + ['rev-parse', args.nginx_ref], text=True).strip()
archive = subprocess.check_output(git + ['archive', revision])
if not args.reuse_build:
    subprocess.run(['tar', '-xf', '-', '-C', str(build)], input=archive, check=True)
with tarfile.open(fileobj=io.BytesIO(archive)) as source:
    core_files = [entry for entry in source if entry.isfile() and entry.name.startswith('src/')]
    for entry in core_files:
        assert (build / entry.name).read_bytes() == source.extractfile(entry).read(), entry.name
inputs = ('ngx_http_cache_purge_files.c', 'ngx_http_cache_purge.h',
          'ngx_http_cache_purge_internal.h', 'rocksdb/ngx_http_cache_rocksdb.h',
          't/ngx_http_cache_purge_native_probe.c')
if args.backend:
    inputs += ('ngx_http_cache_purge_runtime.c', 'ngx_http_cache_purge_owner.c',
               'ngx_http_cache_purge_index.c', 'ngx_http_cache_purge_jobs.c')
if args.public_module:
    inputs += ('ngx_http_cache_purge_module.c', 'ngx_http_cache_purge_request.c',
               'rocksdb/ngx_http_cache_rocksdb_module.c',
               'key/ngx_http_cache_key_module.c', 'config')
hashes = {}
for name in inputs:
    target = addon / name
    target.parent.mkdir(parents=True, exist_ok=True)
    data = (repo / name).read_bytes().replace(b'\r\n', b'\n')
    target.write_bytes(data)
    hashes[name] = hashlib.sha256(data).hexdigest()
backend_sources = ''
backend_libraries = ''
if args.backend:
    backend_sources = (' $ngx_addon_dir/ngx_http_cache_purge_runtime.c'
                       ' $ngx_addon_dir/ngx_http_cache_purge_owner.c'
                       ' $ngx_addon_dir/ngx_http_cache_purge_index.c'
                       ' $ngx_addon_dir/ngx_http_cache_purge_jobs.c')
    backend_libraries = ('ngx_module_libs="' +
        str(args.backend / 'libngx_http_cache_rocksdb.a') + ' ' +
        subprocess.check_output(['pkg-config', '--libs', '--static', 'rocksdb'],
                                text=True).strip() + ' -lstdc++ -pthread"\n')
probe_config = ('''ngx_addon_name=ngx_http_cache_purge_native_probe_module
ngx_module_type=HTTP
ngx_module_name=$ngx_addon_name
ngx_module_incs="$ngx_addon_dir"
ngx_module_srcs="$ngx_addon_dir/ngx_http_cache_purge_files.c $ngx_addon_dir/t/ngx_http_cache_purge_native_probe.c'''
    + backend_sources + '"\n' + backend_libraries + '. auto/module\n')
if not args.public_module:
    (addon / 'config').write_text(probe_config)
else:
    os.environ['CACHE_PURGE_ROCKSDB_LIB_DIR'] = str(args.backend)
configure = 'auto/configure' if (build / 'auto/configure').exists() else 'configure'
command = ['sh', configure, '--prefix=' + str(run), '--with-threads',
           '--with-cc-opt=-O2 -DNGX_EXT=' + str(args.extension)
           + (' -DNGX_HTTP_CACHE_PURGE_OWNER_TEST=1'
              if args.backend and not args.public_module else ''),
           '--add-module=' + str(addon)]
if not args.extension and '--without-ext)' in (build / 'auto/options').read_text():
    command.append('--without-ext')
if args.no_thread_pool:
    command.remove('--with-threads')
if args.slice:
    command.append('--with-http_slice_module')
if args.ssl:
    command.append('--with-http_ssl_module')
for dependency in (args.expr, args.proxy_filter):
    if dependency:
        command.insert(-1, '--add-module=' + str(dependency))
if args.sanitize:
    cc = next(i for i, value in enumerate(command) if value.startswith('--with-cc-opt='))
    command[cc] += ' -g -fsanitize=address,undefined -fno-omit-frame-pointer'
    command.append('--with-ld-opt=-fsanitize=address,undefined')
    os.environ['ASAN_OPTIONS'] = 'detect_leaks=0:abort_on_error=1'
    os.environ['UBSAN_OPTIONS'] = 'halt_on_error=1:print_stacktrace=1'
print('BUILD', root, flush=True)
backend_hashes = {name: hashlib.sha256((args.backend / name).read_bytes()).hexdigest()
                  for name in ('libngx_http_cache_rocksdb.a',)} if args.backend else {}
try:
    with (root / 'build.log').open('a' if args.reuse_build else 'w') as log:
        if args.reuse_build:
            assert '-DNGX_EXT=' + str(args.extension) in (build / 'objs/Makefile').read_text()
            assert ('-DNGX_HTTP_CACHE_PURGE_OWNER_TEST=1' in
                    (build / 'objs/Makefile').read_text()) == bool(args.backend and not args.public_module)
            assert ('-fsanitize=address,undefined' in
                    (build / 'objs/Makefile').read_text()) == args.sanitize
            assert ('ngx_http_slice_filter_module' in
                    (build / 'objs/ngx_modules.c').read_text()) == args.slice
            assert ('ngx_http_ssl_module' in
                    (build / 'objs/ngx_modules.c').read_text()) == args.ssl
            assert ('ngx_http_cache_key_module' in
                    (build / 'objs/ngx_modules.c').read_text()) == args.public_module
        reconfigure = not args.reuse_build or (args.backend and any(
            str(args.backend / name) not in (build / 'objs/Makefile').read_text()
            for name in backend_hashes))
        if reconfigure:
            if args.public_module:
                dynamic = [value.replace('--add-module=' + str(addon),
                                         '--add-dynamic-module=' + str(addon))
                           for value in command]
                rejected = subprocess.run(dynamic, cwd=build, capture_output=True, text=True)
                message = rejected.stdout + rejected.stderr
                (root / 'dynamic-rejected.log').write_text(message)
                assert rejected.returncode != 0, 'configure accepted a dynamic module'
                assert 'ngx_http_cache_purge_module must be built with --add-module' in message, message
            subprocess.run(command, cwd=build, stdout=log, stderr=subprocess.STDOUT, check=True)
        subprocess.run(['make', '-j2'], cwd=build, stdout=log, stderr=subprocess.STDOUT, check=True)
except subprocess.CalledProcessError:
    print((root / 'build.log').read_text()[-16000:], file=sys.stderr)
    raise


auto_config = (build / 'objs/ngx_auto_config.h').read_text().splitlines()
strict_invalidation = '#define NGX_HTTP_CACHE_PURGE_CORE  1' in auto_config
cache_source = (build / 'src/http/ngx_http_file_cache.c').read_text().splitlines()
assert strict_invalidation == (args.public_module
                               and '#if (NGX_HTTP_CACHE_PURGE_CORE)' in cache_source)
early_guard = '#define NGX_HTTP_CACHE_EARLY_GUARD_REQUIRED  1' in auto_config
assert early_guard == (args.public_module and args.extension
                       and '#if (NGX_HTTP_CACHE_EARLY_GUARD_REQUIRED)' in cache_source)

state = {'fail': False, 'version': 1, 'calls': [], 'ranges': [], 'protocol_calls': []}
slow_started = threading.Event()
slow_release = threading.Event()

def slice_body():
    return (f'slice-v{state["version"]}-'.encode() * 384)[:3072]

class Origin(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        state['calls'].append(self.headers.get('If-None-Match'))
        version = state['version']
        if self.path == '/bulk/zz-slow' and not slow_release.is_set():
            slow_started.set()
            assert slow_release.wait(5), 'in-flight request was not released'
        if self.path.startswith('/slice/'):
            body = slice_body()
            match = re.fullmatch(r'bytes=(\d+)-(\d+)', self.headers.get('Range', ''))
            assert match, dict(self.headers)
            start, end = map(int, match.groups())
            end = min(end, len(body) - 1)
            state['ranges'].append((self.path, start, end))
            self.send_response(206)
            self.send_header('Content-Range', f'bytes {start}-{end}/{len(body)}')
            self.send_header('Cache-Control', 'max-age=3600')
            self.send_header('ETag', f'"slice-v{state["version"]}"')
            body = body[start:end + 1]
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if state['fail']:
            self.send_response(500)
            body = b'failure'
        else:
            etag = '"v' + str(version) + '"'
            status = 304 if self.headers.get('If-None-Match') == etag else 200
            self.send_response(status)
            self.send_header('ETag', etag)
            self.send_header('Cache-Control', 'max-age=3600')
            self.send_header('Cache-Tag', self.headers.get('Accept-Language', 'native')
                             if self.path == '/variants/vary' else self.headers.get('X-Test-Tags', 'native'))
            body = b'' if status == 304 else ('body-v' + str(version)).encode()
            if self.path == '/variants/vary':
                self.send_header('Vary', 'Accept-Language')
                body += self.headers.get('Accept-Language', 'default').encode()
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *arguments):
        pass

origin = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Origin)
threading.Thread(target=origin.serve_forever, daemon=True).start()
protocol_servers = {}


class ProtocolOrigin(socketserver.StreamRequestHandler):
    def handle(self):
        protocol = self.server.protocol
        if protocol == 'fastcgi':
            data = b''
            while True:
                header = self.rfile.read(8)
                if not header:
                    return
                version, kind, identifier, length, padding, _ = struct.unpack('!BBHHBB', header)
                assert version == 1
                content = self.rfile.read(length)
                self.rfile.read(padding)
                if kind == 4:
                    data += content
                if kind == 5 and length == 0:
                    break
            params, offset = {}, 0
            while offset < len(data):
                lengths = []
                for _ in range(2):
                    length = data[offset]
                    size = 4 if length & 128 else 1
                    lengths.append(int.from_bytes(data[offset:offset + size], 'big') & 0x7fffffff)
                    offset += size
                key, value = lengths
                params[data[offset:offset + key].decode()] = data[offset + key:offset + key + value].decode()
                offset += key + value
        elif protocol == 'uwsgi':
            _, length, _ = struct.unpack('<BHB', self.rfile.read(4))
            data, offset, params = self.rfile.read(length), 0, {}
            while offset < len(data):
                key = struct.unpack_from('<H', data, offset)[0]
                offset += 2
                name = data[offset:offset + key].decode()
                offset += key
                length = struct.unpack_from('<H', data, offset)[0]
                offset += 2
                params[name] = data[offset:offset + length].decode()
                offset += length
        else:
            size = b''
            while (byte := self.rfile.read(1)) != b':':
                assert byte
                size += byte
            data = self.rfile.read(int(size)).split(b'\0')
            assert self.rfile.read(1) == b','
            params = {key.decode(): value.decode() for key, value in zip(data[::2], data[1::2])}
        state['protocol_calls'].append((protocol, params))
        etag = f'"v{state["version"]}"'
        status = 500 if state['fail'] else 304 if params.get('HTTP_IF_NONE_MATCH') == etag else 200
        body = b'' if status == 304 else b'failure' if status == 500 else f'body-v{state["version"]}'.encode()
        first = f'Status: {status}\r\n' if protocol == 'fastcgi' else f'HTTP/1.1 {status} Test\r\n'
        policy = '' if status == 500 else f'Cache-Control: max-age=3600\r\nETag: {etag}\r\nCache-Tag: protocol\r\n'
        response = (first + f'Content-Type: text/plain\r\nContent-Length: {len(body)}\r\n'
                    + policy + '\r\n').encode() + body
        if protocol == 'fastcgi':
            response = (struct.pack('!BBHHBB', 1, 6, identifier, len(response), 0, 0) + response
                        + struct.pack('!BBHHBB', 1, 6, identifier, 0, 0, 0)
                        + struct.pack('!BBHHBB', 1, 3, identifier, 8, 0, 0) + bytes(8))
        self.wfile.write(response)


if args.protocols:
    for protocol in ('fastcgi', 'uwsgi', 'scgi'):
        server = socketserver.ThreadingTCPServer(('127.0.0.1', 0), ProtocolOrigin)
        server.daemon_threads = True
        server.protocol = protocol
        threading.Thread(target=server.serve_forever, daemon=True).start()
        protocol_servers[protocol] = server
with socket.socket() as available:
    available.bind(('127.0.0.1', 0))
    port = available.getsockname()[1]
owner_config = f'native_cache_test_store {run}/store;' if args.backend else ''
control_config = 'native_cache_test;'
business_config = 'proxy_cache_bypass $native_cache_test_guard;'
api_config = ''
refused = None
if args.public_module:
    refused = socket.socket()
    refused.bind(('127.0.0.1', 0))
    state_parameter = f' state={run}/purge.zone' if args.state else ''
    owner_config = f'''cache_purge_index_store {run}/store;
    cache_purge_state_zone zone=purge:1m{state_parameter};
    map $http_x_test_identity $test_namespace {{
        default "";
        invalid "bad namespace";
    }}
    cache_key_namespace $test_namespace;
    cache_key_host cache.test;
    cache_key_uri $uri;
    cache_purge_tags $upstream_http_cache_tag inherited;'''
    control_config = 'proxy_cache_purge on; cache_key_uri $http_x_target_uri;'
    business_config = '''proxy_cache_purge on;
            proxy_set_header X-Cache-Purge-Time $cache_purge_propagation_time;
            proxy_set_header X-Cache-Purge-Action $cache_purge_propagation_action;'''
    api_config = 'location /management/ { cache_purge_api; cache_key_namespace $http_x_test_namespace; }'
    api_config += f'''
        location = /unmanaged {{
            proxy_cache_purge off;
            proxy_cache test;
            proxy_cache_key $uri;
            proxy_cache_valid 200 1h;
            proxy_pass http://127.0.0.1:{origin.server_port};
            add_header X-Cache $upstream_cache_status always;
        }}
        location = /unmanaged-shared {{
            proxy_cache_purge off;
            proxy_cache test;
            proxy_cache_key /item;
            proxy_cache_use_stale error http_500;
            proxy_pass http://127.0.0.1:{origin.server_port};
            add_header X-Cache $upstream_cache_status always;
        }}
        location = /memory-error {{
            proxy_cache_purge on;
            proxy_cache test;
            proxy_cache_key $uri;
            proxy_cache_valid 502 504 1h;
            proxy_next_upstream off;
            proxy_pass http://127.0.0.1:{refused.getsockname()[1]};
            add_header X-Cache $upstream_cache_status always;
        }}
        location = /intercepted {{
            proxy_cache_purge on;
            proxy_cache test;
            proxy_cache_key $uri;
            proxy_cache_valid 500 1h;
            proxy_intercept_errors on;
            error_page 500 = @fallback;
            proxy_pass http://127.0.0.1:{origin.server_port};
        }}
        location = /disk-error {{
            proxy_cache_purge on;
            proxy_cache test;
            proxy_cache_key $uri;
            proxy_cache_valid 500 1h;
            proxy_pass http://127.0.0.1:{origin.server_port};
            add_header X-Cache $upstream_cache_status always;
        }}
        location @fallback {{ return 200 "fallback"; }}'''
    if args.expr:
        owner_config += '''
    expr is_purge str_eq $request_method PURGE;
    expr is_get str_eq $request_method GET;
    expr custom_operation str_eq $http_x_pair 1;'''
        control_config = '''
            when is_purge {
                proxy_cache_purge on;
                cache_key_uri $http_x_target_uri;
                cache_purge_type $http_x_test_purge_type;
                cache_purge_action $http_x_test_purge_action;
            }
            proxy_cache_purge off;
            cache_key_uri /unused;'''
        business_config = business_config.replace('proxy_cache_purge on;', '''
            when is_get { proxy_cache_purge on; }
            proxy_cache_purge off;''')
    control_config += '''
        cache_purge_tags $http_x_cache_purge_tags;
        cache_key_misc $http_x_test_misc;
        cache_key_scheme $http_x_target_scheme;
        cache_key_host $http_x_target_host;
        cache_key_namespace $http_x_test_namespace;'''
    if args.expr:
        control_config += '''
        when custom_operation {
            cache_purge_operation_headers issued_at=X-Pair-Time id=X-Pair-Id;
        }'''
    api_config += '''
        location /operation-headers/ {
            proxy_cache_purge on;
            cache_key_scheme http;
            cache_key_host cache.test;
            cache_key_uri /operation-target;
            cache_purge_operation_headers id=X-Operation-Id issued_at=X-Operation-Time;
            location /operation-headers/inherited { }
            location /operation-headers/override {
                cache_purge_operation_headers id=X-Override-Id issued_at=X-Override-Time;
            }
        }'''
    variant_identity = '''cache_key_host variants.test;
            cache_key_uri $uri;
            cache_key_misc $http_x_test_misc;
            cache_key_namespace $http_x_test_namespace;'''
    tag_config = 'cache_purge_tags $upstream_http_cache_tag $http_x_extra_tag extra-a extra-b;'
    if args.expr:
        tag_config = 'when is_get { ' + tag_config + ' } cache_purge_tags fallback;'
    api_config += f'''
        location /opaque/ {{
            proxy_cache_purge on;
            cache_key_scheme custom;
            cache_key_host opaque.test;
            proxy_cache test;
            proxy_cache_key $uri;
            proxy_cache_valid 200 1h;
            proxy_pass http://127.0.0.1:{origin.server_port};
            add_header X-Cache $upstream_cache_status always;
        }}
        location /tag-input/ {{
            proxy_cache_purge on;
            cache_key_host tags.test;
            cache_key_namespace tag-input;
            {tag_config}
            proxy_cache test;
            proxy_cache_key $uri;
            proxy_cache_valid 200 1h;
            proxy_pass http://127.0.0.1:{origin.server_port};
            add_header X-Cache $upstream_cache_status always;
        }}
        location /variants/ {{
            proxy_cache_purge on;
            {variant_identity}
            proxy_cache test;
            proxy_cache_key $cache_key_full;
            proxy_cache_valid 200 1h;
            proxy_cache_use_stale error http_500;
            proxy_pass http://127.0.0.1:{origin.server_port};
            add_header X-Cache $upstream_cache_status always;
        }}'''
    if args.slice:
        slice_identity = 'cache_key_uri $uri; cache_key_range $slice_range;'
        api_config += f'''
        location /slice/ {{
            {'slice on; slice_size 1k;' if args.extension else 'slice 1k;'}
            log_subrequest off;
            proxy_cache_purge on;
            {slice_identity}
            proxy_cache test;
            proxy_cache_key $cache_key_full;
            proxy_set_header Range $slice_range;
            proxy_cache_valid 200 206 1h;
            proxy_pass http://127.0.0.1:{origin.server_port};
            add_header X-Cache $upstream_cache_status always;
        }}'''
    for protocol, server in protocol_servers.items():
        (run / (protocol + '-cache')).mkdir()
        owner_config += f'''
    {protocol}_cache_path {run}/{protocol}-cache levels=1:2 keys_zone={protocol}:1m;'''
        api_config += f'''
        location /{protocol}/ {{
            {protocol}_cache_purge on;
            {protocol}_cache {protocol};
            {protocol}_cache_key $uri;
            {protocol}_cache_valid 200 1h;
            {protocol}_cache_revalidate on;
            {protocol}_cache_use_stale error http_500;
            {protocol}_param REQUEST_URI $uri;
            {protocol}_param HTTP_IF_NONE_MATCH $upstream_cache_etag;
            {protocol}_pass 127.0.0.1:{server.server_address[1]};
            add_header X-Cache $upstream_cache_status always;
        }}'''
cache_state = f' keys_state={run}/cache.zone' if args.state else ''
cache2_state = f' keys_state={run}/cache2.zone' if args.state else ''
second_cache = (f'proxy_cache_path {run}/cache2 levels=1:2 keys_zone=test2:1m{cache2_state};\n'
                'map $http_x_zone $native_cache_zone { default test; second test2; }'
                if args.backend else '')
config = f'''daemon off;
master_process {'on' if args.backend else 'off'};
worker_processes {2 if args.backend else 1};
pid {run}/nginx.pid;
error_log {run}/error.log notice;
events {{ worker_connections 128; }}
http {{
    access_log off;
    {owner_config}
    proxy_cache_path {run}/cache levels=1:2 keys_zone=test:1m{cache_state};
    {second_cache}
    {cache_io}
    server {{
        listen 127.0.0.1:{port};
        location = /control {{ {control_config} }}
        {api_config}
        location / {{
            proxy_pass http://127.0.0.1:{origin.server_port};
            proxy_cache {'$native_cache_zone' if args.backend else 'test'};
            proxy_cache_key $uri;
            {business_config}
            proxy_cache_revalidate on;
            proxy_cache_valid 200 1h;
            proxy_cache_use_stale error timeout http_500 updating;
            proxy_next_upstream off;
            add_header X-Cache $upstream_cache_status always;
        }}
    }}
}}
'''
(run / 'nginx.conf').write_text(config)
binary = build / 'objs/nginx'
process = None
output = (root / 'runtime.log').open('w')
checks, responses = [], []
if args.public_module and not args.reuse_build:
    checks.append('configure rejects dynamic module builds')
expected_manager_exits = []

if args.public_module:
    store_directive = f'cache_purge_index_store {run}/store;'
    assert config.count(store_directive) == 1
    for value, valid in (('0', True), ('1k', True), ('16m', True),
                         ('64m', True), ('1', False), ('1023', False),
                         ('-1', False), ('bad', False),
                         ('16m io_rate=32m', False)):
        candidate = config.replace(store_directive,
            f'cache_purge_index_store {run}/store io_rate={value};')
        candidate = candidate.replace(str(run / 'error.log'), str(run / 'config-check.log'))
        (run / 'config-check.conf').write_text(candidate)
        result = subprocess.run([str(binary), '-t', '-p', str(run),
            '-c', str(run / 'config-check.conf')], capture_output=True, text=True)
        assert (result.returncode == 0) == valid, (value, result.stderr)
    checks.append('store I/O rate accepts disabled and sized limits, rejects invalid and duplicate values')

    zone_directive = f'cache_purge_state_zone zone=purge:1m{state_parameter};'
    assert config.count(zone_directive) == 1
    for value, valid in (('zone=purge:1m', True), ('zone=purge:1024k', True),
                         ('purge 1m', False), ('purge:1m', False),
                         ('zone=', False), ('zone=:1m', False),
                         ('zone=purge', False), ('zone=purge:', False),
                         ('zone=purge:bad', False), ('zone=purge:512k', False),
                         ('zone=purge:1m unknown=1', False),
                         ('zone=purge:1m state=', False),
                         ('zone=purge:1m state=one state=two', False),
                         (f'zone=purge:1m state={run}/parse.zone', bool(args.extension)),
                         (f'state={run}/parse.zone zone=purge:1m', bool(args.extension)),
                         ('zone=purge:1m zone=other:1m', False),
                         ('zone=purge:1m; cache_purge_state_zone zone=other:1m', False)):
        candidate = config.replace(zone_directive, f'cache_purge_state_zone {value};')
        candidate = candidate.replace(str(run / 'error.log'), str(run / 'config-check.log'))
        (run / 'config-check.conf').write_text(candidate)
        result = subprocess.run([str(binary), '-t', '-p', str(run),
            '-c', str(run / 'config-check.conf')], capture_output=True, text=True)
        assert (result.returncode == 0) == valid, (value, result.stderr)
    checks.append('state zone uses zone=name:size and rejects malformed, undersized and duplicate definitions')

    for directive, values in (
        ('cache_purge_operation_headers', (
            ('id=X-Id issued_at=X-Time', True),
            ('issued_at=X-Time id=X-Id', True),
            ('id=' + 'a' * 255 + ' issued_at=' + 'b' * 255, True),
            ('id= issued_at=', False),
            ('id=X-Id issued_at=', False),
            ('id= issued_at=X-Time', False),
            ('issued_at=$http_x_pair_time id=$http_x_pair_id', False),
            ('id=X-Id issued_at=x-id', False),
            ('id=X:Id issued_at=X-Time', False),
            ('id=X-Id issued_at=X:Time', False),
            ('id=' + 'a' * 256 + ' issued_at=X-Time', False),
            ('id=X-Id issued_at=' + 'b' * 256, False),
            ('id=one', False), ('id=one id=two', False),
            ('id=one unknown=two', False))),
        ('cache_purge_propagation_headers', (
            ('action=X-Action time=X-Time', True),
            ('time=X-Time', False), ('time= action=X-Action', False),
            ('time=X-Time time=X-Other', False),
            ('time=X-Time unknown=X-Action', False),
            ('time=X-Time action=x-time', False),
            ('time=$http_x_time action=X-Action', False),
            ('time=X:Time action=X-Action', False))),
        ('cache_key_scheme', (('arbitrary-value', True), ('custom', True))),
        ('cache_purge_propagation_time', (('$http_x_cache_purge_time', False),)),
        ('cache_purge_key_url', (('$cache_key_url', False),))):
        for value, valid in values:
            candidate = config.replace('location = /control {',
                f'location = /config-test {{ {directive} {value}; }}\n'
                '        location = /control {')
            candidate = candidate.replace(str(run / 'error.log'), str(run / 'config-check.log'))
            (run / 'config-check.conf').write_text(candidate)
            result = subprocess.run([str(binary), '-t', '-p', str(run),
                '-c', str(run / 'config-check.conf')], capture_output=True, text=True)
            assert (result.returncode == 0) == valid, (directive, value, result.returncode, result.stderr)
    checks.append('paired directives reject incomplete, duplicate and invalid parameters; purge identities use only cache_key directives')

def start():
    proc = subprocess.Popen([str(binary), '-p', str(run), '-c', str(run / 'nginx.conf')],
                            stdout=output, stderr=subprocess.STDOUT)
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            error = run / 'error.log'
            raise AssertionError((error if error.exists() else root / 'runtime.log').read_text())
        try:
            with socket.create_connection(('127.0.0.1', port), timeout=.1):
                return proc
        except OSError:
            time.sleep(.02)
    proc.terminate()
    proc.wait(5)
    raise AssertionError('nginx did not start')

def request(path='/item', headers=None, method='GET'):
    connection = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
    connection.request(method, path, headers={'Host': 'cache.test', **(headers or {})})
    response = connection.getresponse()
    result = {'path': path, 'status': response.status,
              'cache': response.getheader('X-Cache'), 'body': response.read().decode()}
    connection.close()
    responses.append(result)
    return result

def files():
    return [p for p in (run / 'cache').rglob('*') if p.is_file()]

def hit(path='/item', headers=None):
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline:
        response = request(path, headers)
        assert response['status'] == 200, response
        if response['cache'] == 'HIT':
            return response
        time.sleep(.01)
    raise AssertionError(('cache fill did not settle to HIT', responses[-5:]))

def ready():
    if args.backend:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            response = request('/management/capabilities' if args.public_module
                               else '/control?action=ready')
            if (response['status'] == 200 and json.loads(response['body'])['ready']
                if args.public_module else response['status'] == 204):
                return
            time.sleep(.02)
        raise AssertionError('cache index owner did not become ready')


def owner_placement():
    children = Path(f'/proc/{process.pid}/task/{process.pid}/children').read_text().split()
    owners = []
    for pid in children:
        directory = Path('/proc') / pid
        try:
            name = (directory / 'cmdline').read_bytes()
            files = [str(path.resolve()) for path in (directory / 'fd').iterdir()]
            owns_store = any(path.startswith(str(run / 'store') + '/') for path in files)
            if name.startswith(b'nginx: worker process'):
                assert not owns_store, (pid, files)
                if args.no_thread_pool:
                    assert len(list((directory / 'task').iterdir())) == 1, pid
            if owns_store:
                assert name.startswith(b'nginx: cache manager process'), (pid, name)
                owners.append(pid)
        except FileNotFoundError:
            pass
    assert len(owners) == 1, owners
    return owners[0]

def purge(action, target, identifier):
    if not args.backend:
        assert request(f'/control?action={action}&target={target}')['status'] == 204
        return None
    # Native timestamps deliberately retain the accepted one-second boundary.
    time.sleep(1.05)
    response = accepted(action, target, identifier)
    assert response['status'] == 202, response
    return finished(identifier)

def finished(identifier, expected=True):
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        response = progress(identifier)
        assert response['status'] == 200, response
        status = json.loads(response['body'])
        if args.public_module:
            status = status['cleanup']
            status['done'] = status['state'] == 'done'
        if status['done']:
            if expected:
                assert status['affected'] > 0, status
            return status
        time.sleep(.02)
    raise AssertionError('background operation did not finish')

operation_namespaces = {}

def accepted(action, target, identifier, kind='url', headers=None):
    operation_namespaces[identifier] = (headers or {}).get("X-Test-Namespace", "")
    if args.public_module:
        identity = urlsplit(target if '://' in target else 'http://cache.test' + target)
        return request('/control', {
            'X-Target-Scheme': identity.scheme,
            'X-Target-Host': identity.netloc,
            'X-Target-Uri': identity.path + ('?' + identity.query if identity.query else ''),
            ('X-Test-Purge-Action' if args.expr else 'X-Cache-Purge-Action'): action,
            ('X-Test-Purge-Type' if args.expr else 'X-Cache-Purge-Type'): kind,
            'X-Cache-Purge-Operation-Id': f'test-{identifier}',
            'X-Cache-Purge-Issued-At': str(int(time.time() * 1000)),
            **(headers or {})}, method='PURGE')
    return request(f'/control?action={action}&target={target}&id={identifier}')

def progress(identifier, namespace=None):
    return request(f'/management/operations/test-{identifier}' if args.public_module
                   else f'/control?action=status&id={identifier}',
                   headers={'X-Test-Namespace': operation_namespaces.get(identifier, '')
                            if namespace is None else namespace})

try:
    if args.public_module:
        with (run / 'store/index.lock').open('a+b') as lease:
            fcntl.flock(lease, fcntl.LOCK_EX)
            process = start()
            time.sleep(1.1)
            response = request('/management/capabilities')
            assert response['status'] == 200 and not json.loads(response['body'])['ready'], response
        checks.append('initial database lease conflict is retried and does not break manager cleanup at exit')
    else:
        process = start()
    ready()
    if args.public_module:
        owner_placement()
        checks.append('only the native cache manager owns database descriptors; HTTP workers remain single-threaded without nginx thread pools')
    assert request()['body'] == 'body-v1'
    hit()
    paths = files()
    assert len(paths) == 1
    cached = paths[0]
    inode = cached.stat().st_ino
    original = cached.read_bytes()
    assert not os.listxattr(cached)
    checks.append('native fill/HIT with open_file_cache and no module attributes')

    purge('invalidate', '/item', 1)
    expired = cached.read_bytes()
    assert expired != original and cached.stat().st_ino == inode
    state['fail'] = True
    response = request()
    if strict_invalidation:
        assert response['status'] == 500 and response['body'] == 'failure', response
    else:
        assert response['status'] == 200 and response['cache'] == 'STALE', response
        assert response['body'] == 'body-v1'
    checks.append('strict invalidation blocks failed-origin stale; unpatched cores retain native fallback')

    if args.public_module:
        unmanaged = request('/unmanaged-shared')
        assert unmanaged['cache'] == 'STALE' and unmanaged['body'] == 'body-v1', unmanaged
        checks.append('a disabled location sharing the same cache key keeps its own stale settings')

    state['fail'] = False
    response = request()
    assert response['cache'] == 'REVALIDATED' and response['body'] == 'body-v1', response
    assert state['calls'][-1] == '"v1"'
    assert cached.stat().st_ino == inode
    hit()
    checks.append('304 reuses the same inode and clears in-memory purged')

    if args.public_module:
        warm = ['/owner-ready'] + [f'/{proto}/owner-ready' for proto in protocol_servers]
        for path in warm + ['/unmanaged']:
            assert hit(path)['body'] == 'body-v1'

    purge('invalidate', '/item', 2)
    state['fail'] = True
    expired = cached.read_bytes()
    if args.public_module:
        # Leave unfinished, durable jobs for the next manager to recover.
        with ThreadPoolExecutor(6) as pool:
            queued = list(pool.map(lambda i: accepted('delete', f'/recovery/{i}', i),
                                   range(9200, 9296)))
        assert all(response['status'] == 202 for response in queued)
    process.send_signal(signal.SIGQUIT)
    assert process.wait(10) == 0
    if args.state:
        assert all((run / name).stat().st_size > 0 for name in ('purge.zone', 'cache.zone', 'cache2.zone'))
    if args.public_module:
        with ThreadPoolExecutor(1) as pool:
            with (run / 'store/index.lock').open('a+b') as lease:
                fcntl.flock(lease, fcntl.LOCK_EX)
                process = start()
                cap = json.loads(request('/management/capabilities')['body'])
                assert not cap['management_ready'] and not cap['ready'], cap
                failed = request('/item')
                assert (failed['status'], failed['cache']) == (500, 'MISS'), failed
                assert cached.read_bytes() == expired
                state.update(fail=False, version=9)
                unmanaged = request('/unmanaged')
                assert (unmanaged['cache'], unmanaged['body']) == ('HIT', 'body-v1'), unmanaged
                calls = len(state['calls']) + len(state['protocol_calls'])
                for path in warm:
                    for _ in range(2):
                        response = request(path)
                        assert (response['cache'], response['body']) == ('MISS', 'body-v9'), response
                assert len(state['calls']) + len(state['protocol_calls']) == calls + 2 * len(warm)
                pending = pool.submit(accepted, 'delete', '/unrelated-owner-test', 9100)
                time.sleep(.15)
                assert not pending.done(), 'purge acknowledged while the index store was locked'
            response = pending.result(5)
            task = json.loads(response['body'])
            assert response['status'] == 202 and task['durable'] and not task['ready'], response
            response = progress(9100)
            assert response['status'] == 200 and not json.loads(response['body'])['ready'], response
            cap = json.loads(request('/management/capabilities')['body'])
            assert cap['management_ready'] and not cap['ready'], cap
            response = request(warm[0])
            assert (response['cache'], response['body']) == ('MISS', 'body-v9'), response
        ready()
        for path in warm:
            response = request(path)
            assert (response['cache'], response['body']) == ('HIT', 'body-v1'), response
        state.update(fail=True, version=1)
        checks.append('unready index forces managed MISS without stale or storage; purge and status complete during recovery before cache HITs resume')
    else:
        process = start()
        ready()
    response = request()
    if args.state:
        assert response['status'] == 500 and response['body'] == 'failure', response
        assert cached.read_bytes() == expired
        state['fail'] = False
        response = request()
        assert response['cache'] == 'REVALIDATED' and response['body'] == 'body-v1', response
        assert cached.stat().st_ino == inode
        hit()
        checks.append('saved native zones preserve purged on the first request after restart and permit 304 reuse')
    else:
        assert response['status'] == 200 and response['cache'] == 'STALE', response
        assert response['body'] == 'body-v1' and cached.read_bytes() == expired
        checks.append('restart loses purged and permits ordinary expired-cache stale without restoring metadata')

    purge('delete', '/item', 3)
    assert not cached.exists()
    state['fail'] = False
    state['version'] = 2
    response = request()
    assert response['cache'] == 'MISS' and response['body'] == 'body-v2', response
    hit()
    assert all(not os.listxattr(p) for p in files())
    checks.append('Delete clears the native node and refills despite open_file_cache')
    if args.backend:
        for headers in ({}, {'X-Zone': 'second'}):
            assert request('/multi', headers)['cache'] == 'MISS'
            hit('/multi', headers)
        status = purge('delete', '/multi', 4)
        assert status['affected'] == 2, status
        for headers in ({}, {'X-Zone': 'second'}):
            assert request('/multi', headers)['cache'] == 'MISS'
            hit('/multi', headers)
        checks.append('background owner drains two-worker queues and deletes one URL across two cache zones')
        assert os.geteuid() != 0, 'permission-failure check requires an unprivileged worker'
        assert request('/hold')['cache'] == 'MISS'
        hit('/hold')
        digest = hashlib.md5(b'/hold').hexdigest()
        held = next(p for p in files() if p.name == digest)
        mode = held.stat().st_mode & 0o7777
        time.sleep(1.05)
        held.chmod(0)
        try:
            response = accepted('delete', '/hold', 5)
            assert response['status'] == 202, response
            deadline = time.monotonic() + 5
            while time.monotonic() < deadline:
                response = progress(5)
                assert response['status'] == 200, response
                current = json.loads(response['body'])
                if args.public_module:
                    current = current['cleanup']
                    current['done'] = current['state'] == 'done'
                assert not current['done'], current
                if current['error']:
                    break
                time.sleep(.02)
            assert current['error'] == 12 and held.exists(), current
            for _ in range(10):
                assert request()['cache'] == 'HIT'
        finally:
            held.chmod(mode)
        assert finished(5)['affected'] == 1
        assert not held.exists()
        checks.append('202 is returned while file processing fails; unrelated HITs continue and the background retry finishes')

        previous = re.findall(r'start worker process (\d+)',
                              (run / 'error.log').read_text())
        before = len(previous)
        old_workers = previous[-2:]
        previous_owner = owner_placement() if args.public_module else None
        process.send_signal(signal.SIGHUP)
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            assert process.poll() is None
            if (run / 'error.log').read_text().count('start worker process ') >= before + 2:
                break
            time.sleep(.02)
        else:
            raise AssertionError('reload did not start replacement workers')
        while time.monotonic() < deadline:
            messages = (run / 'error.log').read_text()
            workers_done = all(f'worker process {pid} exited with code 0' in messages
                               for pid in old_workers)
            manager_done = (not previous_owner or
                            f'cache manager process {previous_owner} exited with code 0' in messages)
            if workers_done and manager_done:
                break
            time.sleep(.02)
        else:
            raise AssertionError('old workers or cache manager did not finish reload handoff')
        ready()
        if args.public_module:
            assert finished(5)['affected'] == 1
            owner = owner_placement()
            assert owner != previous_owner
            before = (run / 'error.log').read_text().count('start cache manager process ')
            os.kill(int(owner), signal.SIGKILL)
            expected_manager_exits.append(owner)
            deadline = time.monotonic() + 10
            while (run / 'error.log').read_text().count('start cache manager process ') <= before:
                assert time.monotonic() < deadline, 'master did not respawn cache manager'
                time.sleep(.02)
            # SIGKILL leaves the old readiness flag set. A completed query
            # proves the replacement manager owns the durable store.
            assert finished(5)['affected'] == 1
            ready()
            assert owner_placement() != owner
            checks.append('nginx master respawns a killed cache manager without restarting HTTP workers')
        assert purge('delete', '/multi', 6)['affected'] == 2
        checks.append('reload transfers the single RocksDB owner and retains cross-zone index data')
        if args.public_module:
            targets = [f'/bulk/{i:04d}' for i in range(510)] + ['/bulk/zz-head', '/bulk/zz-last']
            for target in targets:
                response = request(target)
                assert response['status'] == 200, response
            hit(targets[-1])
            last_digest = hashlib.md5(targets[-1].encode()).hexdigest()
            last_file = next(p for p in files() if p.name == last_digest)
            last_inode = last_file.stat().st_ino
            time.sleep(1.05)
            response = accepted('invalidate', '/bulk/', 7, 'prefix')
            assert response['status'] == 202, response
            pending = json.loads(progress(7)['body'])['cleanup']
            assert pending['state'] == 'pending' and pending['visited'] < 256, pending
            if not args.expr:
                response = request('/bulk/zz-head', method='HEAD')
                assert response['status'] == 200 and response['cache'] == 'REVALIDATED' and not response['body'], response
            response = request(targets[-1])
            assert response['cache'] == 'REVALIDATED' and response['body'] == 'body-v2', response
            assert last_file.stat().st_ino == last_inode
            assert hit(targets[-1])['body'] == 'body-v2'
            response = request(targets[-1], {'X-Test-Identity': 'invalid'})
            assert response['status'] == 200 and response['cache'] == 'HIT', response
            assert json.loads(progress(7)['body'])['cleanup']['state'] == 'pending'
            finished(7)
            assert request(targets[-1])['cache'] == 'HIT'
            checks.append('pending prefix Invalidate revalidates the last cached object before background processing reaches it')

            inflight = []
            slow = threading.Thread(target=lambda: inflight.append(request('/bulk/zz-slow')))
            slow.start()
            assert slow_started.wait(2)
            time.sleep(1.05)
            state['version'] = 3
            response = accepted('delete', '/bulk/', 8, 'prefix')
            assert response['status'] == 202, response
            pending = json.loads(progress(8)['body'])['cleanup']
            assert pending['state'] == 'pending' and pending['visited'] < 256, pending
            slow_release.set()
            slow.join(5)
            assert not slow.is_alive() and inflight[0]['body'] == 'body-v2', inflight
            response = request('/bulk/zz-slow')
            assert response['cache'] == 'MISS' and response['body'] == 'body-v3', response
            response = request(targets[-1])
            assert response['cache'] == 'MISS' and response['body'] == 'body-v3', response
            # Receiving the response does not imply cache publication is done.
            assert hit(targets[-1])['body'] == 'body-v3'
            response = request(targets[-1], {'X-Test-Identity': 'invalid'})
            assert response['status'] == 200 and response['cache'] == 'HIT', response
            assert json.loads(progress(8)['body'])['cleanup']['state'] == 'pending'
            finished(8)
            assert request(targets[-1])['cache'] == 'HIT'
            checks.append('pending prefix Delete fetches a new entity and background work preserves the refreshed object')
            checks.append('fresh HITs skip cache identity evaluation while older prefix tasks remain pending')
            checks.append('a pre-purge in-flight response completes without becoming a cache HIT while its rule is pending')
            for _ in range(2):
                response = request('/memory-error')
                assert response['status'] == 502 and response['cache'] == 'MISS', response
            state['fail'] = True
            calls = len(state['calls'])
            for _ in range(2):
                response = request('/intercepted')
                assert response['status'] == 200 and response['body'] == 'fallback', response
            assert len(state['calls']) == calls + 2, state['calls'][calls:]
            response = request('/disk-error')
            assert response['status'] == 500, response
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                response = request('/disk-error')
                assert response['status'] == 500, response
                if response['cache'] == 'HIT':
                    break
                time.sleep(.01)
            assert response['cache'] == 'HIT', response
            state['fail'] = False
            checks.append('memory-only connection and intercepted errors are not cached; ordinary disk-cached errors remain cacheable')
            if args.slice:
                target = '/slice/item'
                before = set(files())
                response = hit(target)
                assert response['body'].encode() == slice_body(), response
                slices = set(files()) - before
                assert len(slices) == 3, slices
                assert {x[1:] for x in state['ranges']} == {(0, 1023), (1024, 2047), (2048, 3071)}, state['ranges']
                assert purge('delete', target, 9)['affected'] == 3
                assert all(not p.exists() for p in slices), slices
                state['version'] += 1
                response = request(target)
                assert response['cache'] == 'MISS' and response['body'].encode() == slice_body(), response
                hit(target)
                assert purge('invalidate', target, 10)['affected'] == 3
                state['version'] += 1
                response = request(target)
                assert response['cache'] == 'EXPIRED' and response['body'].encode() == slice_body(), response
                hit(target)
                checks.append('URL Delete and Invalidate cover all three native slices with log_subrequest off')
            variants = [{'X-Test-Namespace': ns, 'X-Test-Misc': misc}
                        for ns, misc in [('', 'a'), ('a', 'a'), ('a', 'b'), ('b', 'a')]]
            target = '/variants/item'
            url = 'http://variants.test' + target
            for headers in variants:
                hit(target, headers)
            time.sleep(1.05)
            issued = str(int(time.time() * 1000))
            selected = {**variants[1], 'X-Cache-Purge-Issued-At': issued}
            assert accepted('delete', url, 20, 'key', selected)['status'] == 202
            assert finished(20)['affected'] == 1
            assert accepted('delete', url, 20, 'key', selected)['status'] == 202
            assert finished(20)['affected'] == 1
            assert accepted('invalidate', url, 20, 'key', selected)['status'] == 409
            for i, headers in enumerate(variants):
                assert request(target, headers)['cache'] == ('MISS' if i == 1 else 'HIT')
                hit(target, headers)
            checks.append('key uses configured URL plus exact misc and namespace; operation replay is idempotent and conflicting reuse returns 409')

            time.sleep(1.05)
            assert accepted('delete', 'unused', 21, 'tag', {
                'X-Test-Namespace': 'a', 'X-Cache-Purge-Tags': 'native'})['status'] == 202
            assert finished(21)['affected'] == 2
            for i, headers in enumerate(variants):
                assert request(target, headers)['cache'] == ('MISS' if i in (1, 2) else 'HIT')
                hit(target, headers)
            checks.append('namespace TAG purge matches only that namespace and does not require a target URL')

            for identifier, kind in [(22, 'host-tag'), (23, 'url'), (24, 'host'), (25, 'prefix')]:
                time.sleep(1.05)
                hit('/item')
                assert accepted('delete', url, identifier, kind, {
                    'X-Test-Namespace': 'a',
                    'X-Cache-Purge-Tags': 'native'})['status'] == 202
                assert finished(identifier)['affected'] == 2
                assert request('/item')['cache'] == 'HIT'
                for headers in variants:
                    assert request(target, headers)['cache'] == ('MISS' if headers['X-Test-Namespace'] == 'a' else 'HIT')
                    hit(target, headers)
            checks.append('URL, prefix, host and host-TAG purge stay within the selected namespace while covering its misc variants')

            assert progress(20, 'b')['status'] == 404
            assert progress(20, '')['status'] == 404
            time.sleep(1.05)
            assert accepted('invalidate', url, 20, 'key', variants[3])['status'] == 202
            assert finished(20)['affected'] == 1
            assert progress(20, 'a')['status'] == 200
            assert request(target, variants[3])['cache'] == 'EXPIRED'
            assert request(target, variants[1])['cache'] == 'HIT'
            checks.append('operation identifiers and status lookups are isolated by namespace')

            for identifier, kind in enumerate(('key', 'url', 'prefix', 'host', 'tag', 'host-tag'), 60):
                for headers in variants:
                    hit(target, headers)
                time.sleep(1.05)
                assert accepted('invalidate', url, identifier, kind, {
                    **variants[1], 'X-Cache-Purge-Tags': 'native'})['status'] == 202
                assert finished(identifier)['affected'] == (1 if kind == 'key' else 2)
                for i, headers in enumerate(variants):
                    selected = i == 1 or (kind != 'key' and i == 2)
                    assert request(target, headers)['cache'] == ('EXPIRED' if selected else 'HIT')
            checks.append('all six Invalidate selectors preserve other namespaces including the empty namespace')

            for headers in ({'X-Cache-Purge-Operation-Id': ''},
                            {'X-Cache-Purge-Issued-At': ''}):
                assert accepted('delete', url, 70, headers=headers)['status'] == 400
            response = accepted('delete', url, 70, headers={
                'X-Cache-Purge-Operation-Id': '', 'X-Cache-Purge-Issued-At': ''})
            assert response['status'] == 202
            automatic_id = json.loads(response['body'])['operation_id']
            assert re.fullmatch('[0-9a-f]{32}', automatic_id), response
            if args.expr:
                response = accepted('delete', url, 71, headers={
                    'X-Pair': '1', 'X-Pair-Id': 'test-72',
                    'X-Pair-Time': str(int(time.time() * 1000)),
                    'X-Cache-Purge-Issued-At': 'invalid'})
                assert response['status'] == 202, response
                assert json.loads(response['body'])['operation_id'] == 'test-72'
                assert progress(71)['status'] == 404
                assert progress(72)['status'] == 200
            checks.append('operation headers support automatic generation, reject partial values and select a complete when candidate')

            issued = str(int(time.time() * 1000))
            for path, prefix in (('inherited', 'Operation'), ('override', 'Override')):
                identifier = 'header-' + path
                headers = {
                    'X-Cache-Purge-Operation-Id': 'unused',
                    'X-Cache-Purge-Issued-At': 'invalid',
                    'x-' + prefix.lower() + '-id': identifier,
                    'X-' + prefix.upper() + '-TIME': issued}
                if path == 'override':
                    headers.update({'X-Operation-Id': 'unused', 'X-Operation-Time': 'invalid'})
                response = request('/operation-headers/' + path, headers, method='PURGE')
                assert response['status'] == 202, response
                assert json.loads(response['body'])['operation_id'] == identifier
            checks.append('custom operation header names match case-insensitively and inherit or override as a complete pair')

            for headers in (
                    {'X-Operation-Id': 'partial'},
                    {'X-Operation-Time': issued},
                    {'X-Operation-Id': 'duplicate', 'x-operation-id': 'other',
                     'X-Operation-Time': issued},
                    {'X-Operation-Id': 'duplicate', 'X-Operation-Time': issued,
                     'x-operation-time': issued},
                    {'X-Operation-Id': 'invalid-time', 'X-Operation-Time': 'invalid'}):
                response = request('/operation-headers/inherited', headers, method='PURGE')
                assert response['status'] == 400, response
            generated = {automatic_id}
            for _ in range(4):
                response = request('/operation-headers/inherited', method='PURGE')
                assert response['status'] == 202, response
                operation_id = json.loads(response['body'])['operation_id']
                assert re.fullmatch('[0-9a-f]{32}', operation_id), response
                assert operation_id not in generated, response
                generated.add(operation_id)
                assert request('/management/operations/' + operation_id)['status'] == 200
            checks.append('custom operation headers reject partial, repeated and invalid values; automatic IDs are distinct and queryable')

            for identifier, kind in enumerate(('url', 'key', 'prefix', 'host', 'host-tag'), 80):
                hit('/opaque/item')
                time.sleep(1.05)
                assert accepted('delete', 'custom://opaque.test/opaque/item', identifier, kind,
                    {'X-Cache-Purge-Tags': 'native'})['status'] == 202
                assert finished(identifier)['affected'] == 1
                assert request('/opaque/item')['cache'] == 'MISS'
            checks.append('non-HTTP key components support URL, key, prefix and independent host selection')

            target = '/variants/vary'
            before = set(files())
            for language in ('en', 'zh'):
                response = hit(target, {'Accept-Language': language})
                assert response['body'].endswith(language), response
            varying = set(files()) - before
            assert len(varying) == 2, varying
            time.sleep(1.05)
            assert accepted('invalidate', '', 26, 'tag', {
                'X-Cache-Purge-Tags': 'zh'})['status'] == 202
            assert finished(26)['affected'] == 1
            state['fail'] = True
            response = request(target, {'Accept-Language': 'zh'})
            assert response['status'] == (500 if strict_invalidation else 200), response
            if not strict_invalidation:
                assert response['cache'] == 'STALE', response
            assert request(target, {'Accept-Language': 'en'})['cache'] == 'HIT'
            state['fail'] = False
            hit(target, {'Accept-Language': 'zh'})
            checks.append('TAG Invalidate of a secondary Vary file enforces strict stale policy without invalidating the primary variant')
            time.sleep(1.05)
            assert accepted('delete', 'http://variants.test' + target, 25, 'key')['status'] == 202
            assert finished(25)['affected'] == 2
            assert all(not p.exists() for p in varying)
            checks.append('one configured key purge removes both native Vary files')

            scoped = {'X-Test-Namespace': 'tag-input'}
            limit_tags = ','.join(f'limit-{i}' for i in range(125))
            hit('/tag-input/limit', {'X-Test-Tags': limit_tags, 'X-Extra-Tag': 'source-extra'})
            time.sleep(1.05)
            assert accepted('delete', '', 40, 'tag', {
                **scoped, 'X-Cache-Purge-Tags': 'limit-124,source-extra,extra-b'})['status'] == 202
            assert finished(40)['affected'] == 1
            assert request('/tag-input/limit')['cache'] == 'MISS'
            checks.append('128 response TAGs combine upstream, variable and literal arguments and overlapping selectors affect a file once')

            before_log = (run / 'error.log').read_text()
            capped = ','.join(f'cap-{i}' for i in range(129))
            assert request('/tag-input/capped', {'X-Test-Tags': capped})['status'] == 200
            deadline = time.monotonic() + 2
            while True:
                new_log = (run / 'error.log').read_text()[len(before_log):]
                if 'TAG list truncated to 128 items' in new_log:
                    break
                assert time.monotonic() < deadline, new_log
                time.sleep(.01)
            assert new_log.count('TAG list truncated to 128 items') == 1, new_log
            assert '[notice]' in new_log
            hit('/tag-input/capped', {'X-Test-Tags': capped})
            time.sleep(1.05)
            assert accepted('delete', '', 90, 'tag', {
                **scoped, 'X-Cache-Purge-Tags': 'cap-128'})['status'] == 202
            assert finished(90, expected=False)['affected'] == 0
            assert request('/tag-input/capped')['cache'] == 'HIT'
            assert accepted('delete', '', 91, 'tag', {
                **scoped, 'X-Cache-Purge-Tags': 'cap-127'})['status'] == 202
            assert finished(91)['affected'] == 1
            checks.append('cache registration keeps the first 128 TAGs, ignores later parameters and logs notice without interrupting the response')

            for path, tag in (('keep', 'truncate-keep'), ('tail', 'truncate-tail')):
                hit('/tag-input/' + path, {'X-Test-Tags': tag})
            time.sleep(1.05)
            before_log = (run / 'error.log').read_text()
            assert accepted('delete', '', 92, 'tag', {
                **scoped, 'X-Cache-Purge-Tags': ','.join(['truncate-keep'] * 32
                    + ['truncate-tail', 'x' * 1025])})['status'] == 202
            assert finished(92)['affected'] == 1
            assert request('/tag-input/tail')['cache'] == 'HIT'
            new_log = (run / 'error.log').read_text()[len(before_log):]
            assert new_log.count('TAG list truncated to 32 items') == 1, new_log
            assert '[notice]' in new_log
            checks.append('TAG purge truncates before deduplication at 32 items and does not validate discarded tail items')

            for path, tags in [('a', 'batch-0,batch-1'), ('b', 'batch-31'), ('c', 'unselected')]:
                hit('/tag-input/' + path, {'X-Test-Tags': tags})
            time.sleep(1.05)
            issued = str(int(time.time() * 1000))
            batch = [f'batch-{i}' for i in range(32)]
            headers = {**scoped, 'X-Cache-Purge-Issued-At': issued,
                       'X-Cache-Purge-Tags': ', '.join(batch)}
            assert accepted('invalidate', '', 41, 'tag', headers)['status'] == 202
            assert finished(41)['affected'] == 2
            headers['X-Cache-Purge-Tags'] = ','.join(reversed(batch))
            assert accepted('invalidate', '', 41, 'tag', headers)['status'] == 202
            assert finished(41)['affected'] == 2
            assert request('/tag-input/a')['cache'] == 'EXPIRED'
            assert request('/tag-input/b')['cache'] == 'EXPIRED'
            assert request('/tag-input/c')['cache'] == 'HIT'
            checks.append('32-TAG Invalidate uses OR semantics, preserves unrelated files and replays reordered selectors idempotently')
            for value in (' , , ', 'x' * 1025):
                assert accepted('delete', '', 42, 'tag', {
                    **scoped, 'X-Cache-Purge-Tags': value})['status'] == 400
            time.sleep(1.05)
            assert accepted('delete', '', 42, 'tag', {
                **scoped, 'X-Cache-Purge-Tags': ' extra-b, extra-b, , '})['status'] == 202
            assert finished(42)['affected'] == 5
            checks.append('TAG submission rejects malformed retained items, while duplicates and empty comma fields are canonicalized')
            for number, protocol in enumerate(protocol_servers):
                target = '/' + protocol + '/item'
                hit(target)
                assert purge('invalidate', target, 30 + number * 3)['affected'] == 1
                state['fail'] = True
                response = request(target)
                assert response['status'] == (500 if strict_invalidation else 200), response
                if not strict_invalidation:
                    assert response['cache'] == 'STALE', response
                state['fail'] = False
                response = request(target)
                assert response['cache'] == 'REVALIDATED' and response['status'] == 200, response
                hit(target)
                assert purge('delete', target, 31 + number * 3)['affected'] == 1
                state['version'] += 1
                response = request(target)
                assert response['cache'] == 'MISS' and response['body'] == f'body-v{state["version"]}', response
                calls = [params for name, params in state['protocol_calls'] if name == protocol]
                assert not calls[-1].get('HTTP_IF_NONE_MATCH'), calls[-1]
                assert all(not params.get('HTTP_X_CACHE_PURGE_TIME') and not params.get('HTTP_X_CACHE_PURGE_ACTION') for params in calls)
                checks.append(protocol + ' independently supports HIT, Invalidate, stale policy, 304 and Delete without propagation headers')
except BaseException as exc:
    (run / 'failure.json').write_text(json.dumps({
        'error': repr(exc), 'responses': responses, 'origin_calls': state['calls'],
        'protocol_calls': state['protocol_calls']},
        indent=2) + '\n')
    if (run / 'error.log').exists():
        print((run / 'error.log').read_text()[-16000:], file=sys.stderr)
    raise
finally:
    if process is not None and process.poll() is None:
        process.send_signal(signal.SIGQUIT)
        assert process.wait(10) == 0
    origin.shutdown()
    origin.server_close()
    for server in protocol_servers.values():
        server.shutdown()
        server.server_close()
    if refused is not None:
        refused.close()
    output.close()

errors = (run / 'error.log').read_text()
for pid in expected_manager_exits:
    errors = re.sub(r'^.*\[alert\].*cache manager process ' + pid + r' exited on signal 9\n', '', errors, flags=re.M)
assert '[alert]' not in errors and '[crit]' not in errors and '[emerg]' not in errors, errors
for name, expected in backend_hashes.items():
    assert hashlib.sha256((args.backend / name).read_bytes()).hexdigest() == expected, name
report = {'status': 'passed', 'root': str(root), 'run': str(run),
          'backend': str(args.backend) if args.backend else None,
          'backend_sha256': backend_hashes,
          'executor': 'cache-manager' if args.public_module else 'worker-thread' if args.backend else None,
          'public_module': args.public_module,
          'expr': str(args.expr) if args.expr else None,
          'proxy_filter': str(args.proxy_filter) if args.proxy_filter else None,
          'key_module': str(repo / 'key') if args.public_module else None,
          'slice': args.slice,
          'state': args.state,
          'protocols': list(protocol_servers),
          'nginx_thread_pool': not args.no_thread_pool,
          'sanitize': args.sanitize,
          'cache_io': args.cache_io,
          'extension': args.extension,
          'strict_invalidation': strict_invalidation,
          'core_revision': revision, 'core_files_unchanged': len(core_files),
          'checks': checks, 'responses': responses,
          'sources': hashes, 'binary_sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
          'scope': ('Public PURGE, task status, native operations, shared request rules and the native cache manager; this is not full feature or performance acceptance.'
                    if args.public_module else
                    'Native operations and optional worker-0 owner through a test HTTP adapter; public HTTP integration is outside this run.')}
args.output.write_text(json.dumps(report, indent=2) + '\n')
print(json.dumps(report, indent=2))
