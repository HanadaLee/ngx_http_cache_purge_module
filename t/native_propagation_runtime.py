#!/usr/bin/env python3
"""Exercise one-way propagation between two real nginx cache instances."""
import argparse
import hashlib
import http.client
import http.server
import json
import os
import pwd
import grp
from pathlib import Path
import signal
import socket
import subprocess
import tempfile
import threading
import time

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--binary', type=Path, required=True)
parser.add_argument('--output', type=Path, required=True)
parser.add_argument('--root', type=Path)
parser.add_argument('--framework', action='store_true')
parser.add_argument('--expr', action='store_true')
parser.add_argument('--custom-headers', action='store_true')
parser.add_argument('--tls', action='store_true', help='Verify the L2 TLS certificate and hostname')
parser.add_argument('--streaming', action='store_true', help='Disable request buffering in both proxy tiers')
parser.add_argument('--state', action='store_true', help='Verify propagation rules survive an orderly restart')
args = parser.parse_args()
root = args.root.resolve() if args.root else Path(tempfile.mkdtemp(prefix='cache-propagation-'))
if args.root:
    root.mkdir()
os.environ['ASAN_OPTIONS'] = 'detect_leaks=0:abort_on_error=1'
os.environ['UBSAN_OPTIONS'] = 'halt_on_error=1:print_stacktrace=1'
state = {'version': 1, 'calls': []}
processes, checks, responses = [], [], []
masters = {}
propagation_seconds = 10 if args.state else 3
time_header = 'X-Test-Purge-Time' if args.custom_headers else 'X-Cache-Purge-Time'
action_header = 'X-Test-Purge-Action' if args.custom_headers else 'X-Cache-Purge-Action'


class Origin(http.server.BaseHTTPRequestHandler):
    def do_GET(self):
        if self.headers.get('Transfer-Encoding', '').lower() == 'chunked':
            chunks = []
            while True:
                length = int(self.rfile.readline().split(b';', 1)[0], 16)
                if length == 0:
                    assert self.rfile.readline() == b'\r\n'
                    break
                chunks.append(self.rfile.read(length))
                assert self.rfile.read(2) == b'\r\n'
            payload = b''.join(chunks)
        else:
            payload = self.rfile.read(int(self.headers.get('Content-Length', '0')))
        state['calls'].append({**dict(self.headers),
                               'body_sha256': hashlib.sha256(payload).hexdigest()})
        etag = f'"v{state["version"]}"'
        status = 304 if self.headers.get('If-None-Match') == etag else 200
        body = b'' if status == 304 else f'body-v{state["version"]}'.encode()
        self.send_response(status)
        self.send_header('ETag', etag)
        self.send_header('Cache-Control', 'max-age=3600')
        if self.path == '/tag-union':
            self.send_header('Vary', 'X-Variant')
            variant = self.headers['X-Variant']
            self.send_header('Cache-Tag', ','.join(f'{variant}-{i}' for i in range(73)))
        else:
            self.send_header('Cache-Tag', 'known')
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *unused):
        pass


origin = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Origin)
threading.Thread(target=origin.serve_forever, daemon=True).start()


def reserve_port():
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        return sock.getsockname()[1]


ports = {'l1': reserve_port(), 'l2': reserve_port()}
tls_port = reserve_port() if args.tls else None
if args.tls:
    subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes',
        '-keyout', str(root / 'server.key'), '-out', str(root / 'server.crt'),
        '-subj', '/CN=cache.test', '-addext', 'subjectAltName=DNS:cache.test',
        '-days', '1'], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
header_config = f'''proxy_set_header {time_header} $cache_purge_propagation_time;
            proxy_set_header {action_header} $cache_purge_propagation_action;'''
if args.framework:
    header_config = ''


def request(tier, path, method='GET', headers=None, body=None, chunked=False):
    identifier = str(len(responses) + 1)
    connection = http.client.HTTPConnection('127.0.0.1', ports[tier], timeout=10)
    connection.request(method, path, body=body,
                       headers={'Host': 'cache.test', **(headers or {}),
                                'X-Test-Request': identifier},
                       encode_chunked=chunked)
    response = connection.getresponse()
    result = {'tier': tier, 'path': path, 'request_id': identifier,
              'status': response.status,
              'cache': response.getheader('X-Test-Cache'),
              'headers': dict(response.getheaders()), 'body': response.read().decode()}
    connection.close()
    assert not any(name.lower().startswith('x-cache-purge-') for name in result['headers']), result
    assert time_header not in result['headers'] and action_header not in result['headers'], result
    responses.append(result)
    return result


def hit(tier, path, headers=None):
    deadline = time.monotonic() + 3
    while True:
        result = request(tier, path, headers=headers)
        assert result['status'] == 200, result
        if result['cache'] == 'HIT':
            return result
        assert time.monotonic() < deadline, result
        time.sleep(.01)


def submit(path, action, kind='url', namespace='', local=False, tags='aaa-absent, known'):
    time.sleep(1.05)
    endpoint = '/local' if local and not args.expr else '/control'
    result = request('l1', endpoint, 'PURGE', {
        **({'X-Local': '1'} if local else {}),
        'X-Target': path,
        'X-Test-Namespace': namespace,
        'X-Cache-Purge-Action': action, 'X-Cache-Purge-Type': kind,
        'X-Cache-Purge-Tags': tags})
    assert result['status'] == 202, result
    operation = json.loads(result['body'])
    deadline = time.monotonic() + 5
    while True:
        result = request('l1', '/management/operations/' + operation['operation_id'],
                         headers={'X-Test-Namespace': namespace})
        cleanup = json.loads(result['body'])['cleanup']
        if cleanup['state'] == 'done':
            assert cleanup['affected'] >= 1, cleanup
            return operation
        assert time.monotonic() < deadline, cleanup
        time.sleep(.01)


def parent_log(path):
    identifier = next(response['request_id'] for response in reversed(responses)
                      if response['tier'] == 'l1' and response['path'] == path)
    deadline = time.monotonic() + 1
    while True:
        entries = [json.loads(line) for line in (root / 'l2/access.log').read_text().splitlines()]
        entries = [entry for entry in entries if entry['uri'] == path
                   and entry['request_id'] == identifier]
        if entries:
            return entries[-1]
        assert time.monotonic() < deadline
        time.sleep(.01)


try:
    for tier in ('l2', 'l1'):
        run = root / tier
        for name in ('cache', 'store', 'logs'):
            (run / name).mkdir(parents=True, exist_ok=True)
        target = ports['l2'] if tier == 'l1' else origin.server_port
        scheme, tls_server, tls_client = 'http', '', ''
        if args.tls and tier == 'l2':
            tls_server = f'''listen 127.0.0.1:{tls_port} ssl;
        ssl_certificate {root}/server.crt;
        ssl_certificate_key {root}/server.key;'''
        if args.tls and tier == 'l1':
            scheme, target = 'https', tls_port
            tls_client = f'''proxy_ssl_verify on;
            proxy_ssl_trusted_certificate {root}/server.crt;
            proxy_ssl_server_name on;
            proxy_ssl_name cache.test;'''
        propagation = 'on' if tier == 'l1' else 'off'
        conditions = ''
        local_control = '''location = /local {
            proxy_cache_purge on;
            proxy_cache_purge_propagation off;
            cache_key_uri $http_x_target;
            cache_purge_action $http_x_cache_purge_action;
        }'''
        local_flag = ''
        header_names = (f'cache_purge_propagation_headers time={time_header} action={action_header};'
                        if args.custom_headers else '')
        flags = f'proxy_cache_purge_propagation {propagation};'
        if args.expr:
            local_control = ''
            local_flag = 'when local_purge { proxy_cache_purge_propagation off; }'
            conditions = '''expr local_purge str_eq $http_x_local 1;
    expr allow_propagation str_eq $http_x_origin "";
    expr ignore_propagation str_eq $http_x_ignore 1;'''
            flags = ('''when allow_propagation { proxy_cache_purge_propagation on; }
            proxy_cache_purge_propagation off;''' if tier == 'l1' else flags)
            flags += '''
            when ignore_propagation { cache_purge_ignore_propagation on; }
            cache_purge_ignore_propagation off;'''
            if args.custom_headers:
                conditions += '\n    expr custom_headers str_eq $request_method GET;'
                header_names = ('when custom_headers { ' + header_names + ' }\n'
                    '    cache_purge_propagation_headers time=X-Unselected-Time action=X-Unselected-Action;')
        user = ('user ' + pwd.getpwuid(0).pw_name + ' ' + grp.getgrgid(os.getegid()).gr_name + ';') if os.geteuid() == 0 else ''
        config = f'''{user}
daemon off;
master_process on;
worker_processes 1;
pid {run}/nginx.pid;
error_log {run}/error.log notice;
events {{ worker_connections 128; }}
http {{
    log_format trace escape=json '{{"uri":"$uri","request_id":"$http_x_test_request","time":"$http_{time_header.lower().replace('-', '_')}","action":"$http_{action_header.lower().replace('-', '_')}","tag":"$http_x_cache_purge_tags","cache":"$upstream_cache_status"}}';
    access_log {run}/access.log trace;
    map $upstream_cache_status $test_no_cache {{
        volatile;
        BYPASS $http_x_no_store;
        default 0;
    }}
    cache_purge_index_store {run}/store;
    cache_purge_state_zone zone=purge:1m{' state=' + str(run / 'purge.zone') if args.state else ''};
    {header_names}
    cache_purge_action unused-management-action;
    {f'cache_purge_propagation_timeout {propagation_seconds}s;' if tier == 'l1' else ''}
    cache_key_host cache.test;
    cache_key_uri $uri;
    cache_key_namespace $http_x_test_namespace;
    cache_purge_tags $upstream_http_cache_tag;
    proxy_cache_path {run}/cache levels=1:2 keys_zone=cache:1m;
    {f'proxy_cache_path {run}/cleanup levels=1:2 keys_zone=cleanup:1m inactive=1s;' if tier == 'l1' else ''}
    {'map $uri $test_cache_zone { default cache; ~^/cleanup/ cleanup; }' if tier == 'l1' else ''}
    {conditions}
    server {{
        listen 127.0.0.1:{ports[tier]};
        {tls_server}
        location /management/ {{ cache_purge_api; }}
        {local_control}
        location = /control {{
            {local_flag}
            proxy_cache_purge on;
            cache_key_uri $http_x_target;
            cache_purge_tags $http_x_cache_purge_tags;
            cache_purge_action $http_x_cache_purge_action;
        }}
        location / {{
            proxy_cache_purge on;
            {flags}
            {header_config}
            proxy_cache {'$test_cache_zone' if tier == 'l1' else 'cache'};
            proxy_cache_key "$http_x_test_namespace$uri";
            proxy_cache_bypass $http_x_bypass;
            proxy_no_cache $test_no_cache;
            proxy_cache_revalidate on;
            proxy_hide_header X-Test-Cache;
            proxy_http_version 1.1;
            {'proxy_request_buffering off;' if args.streaming else ''}
            {tls_client}
            proxy_pass {scheme}://127.0.0.1:{target};
            add_header X-Test-Cache $upstream_cache_status always;
        }}
    }}
}}
'''
        (run / 'nginx.conf').write_text(config)
        with (run / 'stdout.log').open('w') as log:
            process = subprocess.Popen([str(args.binary), '-p', str(run), '-c', str(run / 'nginx.conf')],
                                       stdout=log, stderr=subprocess.STDOUT)
        processes.append(process)
        masters[tier] = process
        deadline = time.monotonic() + 10
        while True:
            assert process.poll() is None, (run / 'stdout.log').read_text()
            try:
                result = request(tier, '/management/capabilities')
                capability = json.loads(result['body'])
                if capability['ready']:
                    assert capability['propagation_timeout_ms'] == (propagation_seconds * 1000 if tier == 'l1' else 120000)
                    break
            except OSError:
                pass
            assert time.monotonic() < deadline
            time.sleep(.02)

    for action in ('delete', 'invalidate'):
        for no_store in (False, True):
            path = f'/bypass-{action}-{int(no_store)}'
            result = request('l2', path, headers={
                'X-Bypass': '1', 'X-No-Store': str(int(no_store)),
                time_header: str(int(time.time() - 1) * 1000),
                action_header: action})
            assert result['status'] == 200 and result['cache'] == 'BYPASS', result
            assert result['body'] == 'body-v1', result
            if no_store:
                assert request('l2', path)['cache'] == 'MISS'
            assert hit('l2', path)['body'] == 'body-v1'
    checks.append('incoming Delete and Invalidate preserve BYPASS, cache publication, and status-based no-cache rules without worker crashes')

    path = '/header-input'
    hit('l2', path)
    time.sleep(1.05)
    stamp = str(int(time.time() * 1000))
    previous = len(state['calls'])
    result = request('l2', path, headers={time_header.lower(): stamp,
                                         action_header.upper(): 'invalidate'})
    assert result['cache'] == 'REVALIDATED' and result['body'] == 'body-v1', result
    assert len(state['calls']) == previous + 1
    previous = len(state['calls'])
    assert request('l2', path, headers={action_header: 'invalid'})['cache'] == 'HIT'
    assert len(state['calls']) == previous
    future = str(int(stamp) + 2000)
    for headers in ({time_header: future},
                    {time_header: future, action_header: 'invalid'},
                    {time_header: future, time_header.lower(): future,
                     action_header: 'delete'}):
        result = request('l2', path, headers=headers)
        assert result['cache'] == 'HIT' and result['body'] == 'body-v1', result
    assert len(state['calls']) == previous
    if args.custom_headers:
        result = request('l2', path, headers={
            'X-Cache-Purge-Time': str(int(time.time() * 1000) + 3600000),
            'X-Cache-Purge-Action': 'delete'})
        assert result['cache'] == 'HIT' and len(state['calls']) == previous, result
    checks.append('the configured header pair controls case-insensitive input and output independently of management action; malformed requirements do not invalidate a HIT')

    path = '/local-purge'
    hit('l2', path)
    hit('l1', path)
    operation = submit(path, 'delete', 'key', local=True)
    assert operation['propagation_until'] == 0, operation
    previous = len(state['calls'])
    result = request('l1', path)
    assert result['cache'] == 'MISS' and result['body'] == 'body-v1', result
    seen = parent_log(path)
    assert seen['time'] == '' and seen['action'] == '', seen
    assert len(state['calls']) == previous and request('l1', path)['cache'] == 'HIT'
    assert seen['cache'] == 'HIT', seen
    operation = submit(path, 'delete', 'key')
    assert operation['propagation_until'] > 0, operation
    assert request('l1', path)['cache'] == 'MISS'
    seen = parent_log(path)
    assert seen['time'] == str(operation['effective_at']) and seen['action'] == 'delete', seen
    assert seen['cache'] == 'MISS' and len(state['calls']) == previous + 1, seen
    checks.append('local PURGE preserves the L2 HIT and a normal PURGE of the same key reaches L2')

    path = '/invalidate'
    hit('l2', path)
    hit('l1', path)
    operation = submit(path, 'invalidate')
    previous = len(state['calls'])
    result = request('l1', path)
    assert result['body'] == 'body-v1' and result['cache'] == 'REVALIDATED', result
    assert len(state['calls']) == previous + 1 and state['calls'][-1]['If-None-Match'] == '"v1"'
    seen = parent_log(path)
    assert seen['time'] == str(operation['effective_at']) and seen['action'] == 'invalidate', seen
    assert seen['tag'] == '', seen
    previous = len(state['calls'])
    assert request('l2', path, headers={time_header: seen['time'],
                                     action_header: 'invalidate'})['cache'] == 'HIT'
    assert len(state['calls']) == previous
    checks.append('L1 Invalidate makes L2 revalidate; 304 is reused and the same timestamp then permits HIT')

    path = '/delete'
    hit('l2', path)
    hit('l1', path)
    operation = submit(path, 'delete')
    if args.state:
        run = root / 'l1'
        cleanup = json.loads(request('l1', '/management/capabilities')['body'])['index_cleanup']
        masters['l1'].send_signal(signal.SIGQUIT)
        assert masters['l1'].wait(10) == 0
        assert (run / 'purge.zone').stat().st_size > 0
        with (run / 'stdout.log').open('a') as log:
            process = subprocess.Popen([str(args.binary), '-p', str(run), '-c', str(run / 'nginx.conf')],
                                       stdout=log, stderr=subprocess.STDOUT)
        processes.append(process)
        masters['l1'] = process
        deadline = time.monotonic() + 10
        while True:
            assert process.poll() is None, (run / 'stdout.log').read_text()
            try:
                capability = json.loads(request('l1', '/management/capabilities')['body'])
                if capability['ready']:
                    assert all(capability['index_cleanup'][key] >= value for key, value in cleanup.items())
                    break
            except OSError:
                pass
            assert time.monotonic() < deadline
            time.sleep(.02)
    state['version'] = 2
    result = request('l1', path, headers={'X-Bypass': '1', 'X-No-Store': '1'})
    assert result['cache'] == 'BYPASS' and result['body'] == 'body-v2', result
    seen = parent_log(path)
    assert seen['cache'] == 'BYPASS' and seen['time'] == str(operation['effective_at']), seen
    assert seen['action'] == 'delete', seen
    checks.append('local URL Delete preserves BYPASS and no-cache through both cache tiers')
    result = request('l1', path)
    assert result['body'] == 'body-v2' and result['cache'] == 'MISS', result
    seen = parent_log(path)
    assert seen['time'] == str(operation['effective_at']) and seen['action'] == 'delete', seen
    assert 'If-None-Match' not in state['calls'][-1], state['calls'][-1]
    checks.append('L1 Delete makes an unpurged L2 replace its old cache without conditional reuse')
    if args.state:
        checks.append('completed propagation rules and cleanup counters survive a graceful L1 restart')

    time.sleep(propagation_seconds + .1)
    assert request('l1', path, headers={'X-Bypass': '1'})['status'] == 200
    seen = parent_log(path)
    assert seen['time'] == '' and seen['action'] == '', seen
    checks.append('outgoing timeout stops propagation; parent has no sender-window requirement')

    path = '/tag-miss'
    hit('l2', path)
    hit('l1', path)
    operation = submit(path, 'delete', 'tag')
    state['version'] = 3
    payload = b'body must survive the asynchronous lookup' * 1024
    result = request('l1', path, body=payload,
                     headers={'X-Bypass': '1', 'X-No-Store': '1'})
    assert result['cache'] == 'BYPASS' and result['body'] == 'body-v3', result
    assert state['calls'][-1]['body_sha256'] == hashlib.sha256(payload).hexdigest()
    seen = parent_log(path)
    assert seen['cache'] == 'BYPASS' and seen['time'] == str(operation['effective_at']), seen
    assert seen['action'] == 'delete', seen
    checks.append('asynchronous TAG Delete lookup preserves BYPASS, no-cache, propagation headers, and the request body')
    result = request('l1', path, body=payload)
    assert result['body'] == 'body-v3' and result['cache'] == 'MISS', result
    assert state['calls'][-1]['body_sha256'] == hashlib.sha256(payload).hexdigest()
    seen = parent_log(path)
    assert seen['time'] == str(operation['effective_at']) and seen['action'] == 'delete', seen
    assert seen['tag'] == '', seen
    checks.append('a batched TAG selector uses a known association after deletion to propagate on MISS without sending TAG names')

    result = request('l1', '/unknown-body', body=payload)
    assert result['body'] == 'body-v3', result
    assert state['calls'][-1]['body_sha256'] == hashlib.sha256(payload).hexdigest()
    seen = parent_log('/unknown-body')
    assert seen['time'] == '' and seen['action'] == '', seen
    checks.append('known and unknown TAG MISS preserve a Content-Length request body while lookup is pending')

    if args.streaming:
        def chunks():
            for offset in range(0, len(payload), 2048):
                yield payload[offset:offset + 2048]
                time.sleep(.005)

        result = request('l1', '/chunked-body', body=chunks(), chunked=True)
        assert result['body'] == 'body-v3', result
        assert state['calls'][-1]['body_sha256'] == hashlib.sha256(payload).hexdigest()
        assert state['calls'][-1]['Transfer-Encoding'] == 'chunked'
        checks.append('unbuffered chunked request body survives asynchronous lookup and both proxy tiers')

    # The union exceeds one response's TAG limit and ends in a partial batch.
    path = '/tag-union'
    for variant in ('first', 'second'):
        hit('l1', path, {'X-Variant': variant})
    operation = submit(path, 'delete', 'tag', tags='second-72')
    result = request('l1', path, headers={'X-Variant': 'third'})
    assert result['cache'] == 'MISS', result
    seen = parent_log(path)
    assert seen['time'] == str(operation['effective_at']) and seen['action'] == 'delete', seen
    checks.append('TAG lookup covers the final partial batch across more than 128 Vary associations')

    for number in range(32):
        with socket.create_connection(('127.0.0.1', ports['l1']), timeout=2) as connection:
            connection.sendall(f'GET /cancel-{number} HTTP/1.1\r\nHost: cache.test\r\n\r\n'.encode())
    assert request('l1', '/management/capabilities')['status'] == 200
    checks.append('client disconnects during scoped TAG MISS requests leave both nginx instances healthy')

    if args.expr:
        path = '/ignore'
        hit('l2', path)
        time.sleep(1.05)
        result = request('l2', path, headers={'X-Ignore': '1',
            time_header: str(int(time.time() * 1000)), action_header: 'delete'})
        assert result['cache'] == 'HIT', result
        assert not any(call.get('X-Test-Request') == result['request_id']
                       for call in state['calls']), result
        hit('l1', path)
        submit(path, 'delete')
        request('l1', path, headers={'X-Origin': '1'})
        seen = parent_log(path)
        assert seen['time'] == '' and seen['action'] == '', seen
        checks.append('expr when independently disables incoming trust and outgoing propagation')
    before = json.loads(request('l1', '/management/capabilities')['body'])['index_cleanup']
    path = '/cleanup/entry'
    hit('l2', path)
    hit('l1', path)
    digest = hashlib.md5(path.encode()).hexdigest()
    cached = list((root / 'l1/cleanup').rglob(digest))
    assert len(cached) == 1
    deadline = time.monotonic() + 15
    while True:
        cleanup = json.loads(request('l1', '/management/capabilities')['body'])['index_cleanup']
        if not cached[0].exists() and cleanup['retained'] > before['retained']:
            break
        assert time.monotonic() < deadline, cleanup
        time.sleep(.02)
    assert cleanup['errors'] == before['errors'], cleanup
    operation = submit(path, 'delete', 'tag')
    state['version'] += 1
    result = request('l1', path)
    assert result['cache'] == 'MISS' and result['body'] == f'body-v{state["version"]}', result
    seen = parent_log(path)
    assert seen['time'] == str(operation['effective_at']) and seen['action'] == 'delete', seen
    assert seen['tag'] == '', seen
    checks.append('native inactive eviction is swept in the cache manager while its known TAG association still propagates the next purge')

    if os.geteuid() != 0:
        path = '/permission'
        hit('l1', path)
        digest = hashlib.md5(path.encode()).hexdigest()
        cached = list((root / 'l1/cache').rglob(digest))
        assert len(cached) == 1
        directory = cached[0].parent
        permissions = directory.stat().st_mode
        before = json.loads(request('l1', '/management/capabilities')['body'])['index_cleanup']
        try:
            directory.chmod(0)
            deadline = time.monotonic() + 15
            while True:
                cleanup = json.loads(request('l1', '/management/capabilities')['body'])['index_cleanup']
                if cleanup['errors'] > before['errors']:
                    break
                assert time.monotonic() < deadline, cleanup
                time.sleep(.05)
        finally:
            directory.chmod(permissions)
        assert cached[0].exists()
        assert request('l1', path)['cache'] == 'HIT'
        submit(path, 'delete')
        assert not cached[0].exists()
        checks.append('filesystem permission errors preserve the cache file and its index entry for a later explicit purge')

    for kind in ('url', 'tag'):
        path = '/namespace/' + kind
        original = state['version']
        for namespace in ('a', 'b'):
            assert hit('l1', path, {'X-Test-Namespace': namespace})['body'] == f'body-v{original}'
        operation = submit(path, 'delete', kind, namespace='a')
        state['version'] += 1
        result = request('l1', path, headers={'X-Test-Namespace': 'b'})
        assert result['cache'] == 'HIT' and result['body'] == f'body-v{original}', result
        result = request('l1', path, headers={'X-Test-Namespace': 'b', 'X-Bypass': '1'})
        seen = parent_log(path)
        assert result['status'] == 200 and seen['time'] == '' and seen['action'] == '', (result, seen)
        result = request('l1', path, headers={'X-Test-Namespace': 'a'})
        seen = parent_log(path)
        assert result['body'] == f'body-v{state["version"]}' and seen['time'] == str(operation['effective_at']), (result, seen)
    checks.append('URL and retained TAG propagation respect the request namespace while other namespaces keep HITs and send no purge headers')

    assert all(time_header not in call and action_header not in call for call in state['calls']), state['calls']
    checks.append('parent with propagation off sends no control headers to origin; business responses contain no purge receipt')
    if args.tls:
        checks.append('all parent requests use TLS with certificate and hostname verification enabled')
finally:
    for process in reversed(processes):
        if process.poll() is None:
            process.send_signal(signal.SIGQUIT)
        assert process.wait(10) == 0
    origin.shutdown()
    origin.server_close()
    (root / 'responses.json').write_text(json.dumps(responses, indent=2) + '\n')

for tier in ports:
    errors = (root / tier / 'error.log').read_text()
    assert not any(marker in errors for marker in ('[alert]', '[crit]', '[emerg]', 'AddressSanitizer', 'runtime error:')), errors
args.output.write_text(json.dumps({'status': 'passed', 'root': str(root),
    'binary_sha256': hashlib.sha256(args.binary.read_bytes()).hexdigest(),
    'framework': args.framework, 'expr': args.expr, 'tls': args.tls, 'streaming': args.streaming,
    'state': args.state,
    'permission_check': os.geteuid() != 0,
    'time_header': time_header, 'action_header': action_header, 'checks': checks,
    'responses': responses, 'origin_calls': state['calls']}, indent=2) + '\n')
print(json.dumps({'root': str(root), 'checks': checks}))
