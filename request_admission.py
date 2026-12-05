"""Keep bounded request capacity available for authentication and readiness."""
import json
import threading
import weakref
import time
import re
import sys

_instances = weakref.WeakSet()


def configure_worker_capacity(threads):
    # Called before Gunicorn admits requests; never swap a semaphore in use.
    capacity = max(1, int(threads) - 2)
    for instance in list(_instances):
        instance.configure_capacity(capacity)
    return capacity


class RequestAdmissionMiddleware:
    PRIORITY_PATHS = frozenset({'/staff_login', '/login_trader', '/healthz/http', '/admin/auth_check'})
    # This small public installer performs no database work. Deliver it even
    # when ordinary business lanes are occupied, so recovery stays reachable.
    RECOVERY_DOWNLOAD_PATHS = frozenset({'/downloads/dd-timing-audit.ps1', '/downloads/dd-login-retry.ps1', '/downloads/dd-daily-history.ps1', '/downloads/dd-daily-audit.ps1', '/downloads/dd-history-session.ps1'})
    STATIC_COMMUNITY_PATHS = frozenset({'/public/community-workspace.js','/public/community-client.js','/public/trader-catalogue.js'})
    ALLOWED_ORIGINS = frozenset({'https://nairapips.com', 'https://www.nairapips.com'})

    def __init__(self, application, capacity=6, reserved_paths=(), io_idle_timeout=15, community_capacity=0):
        self.application = application
        self.io_idle_timeout = io_idle_timeout
        self._state_lock = threading.Lock()
        self._active = {}
        self._executions = {}
        self.reserved_paths = tuple(dict.fromkeys(reserved_paths))
        self.requested_community_capacity = max(0, int(community_capacity))
        self.configure_capacity(capacity)
        _instances.add(self)

    def configure_capacity(self, capacity):
        self.capacity = max(1, int(capacity))
        # One separate lane for each essential read. Operations traffic cannot
        # take the bootstrap lane. No new auth authority is introduced.
        reserved = self.reserved_paths[:max(0, self.capacity - 1)]
        self.reserved_slots = {path: threading.BoundedSemaphore(1) for path in reserved}
        # Reserve chat within the existing budget, never at the expense of login threads.
        self.community_capacity = min(self.requested_community_capacity, max(0, self.capacity-len(reserved)-1))
        self.community_slots = threading.BoundedSemaphore(self.community_capacity) if self.community_capacity else None
        self.ordinary_capacity = self.capacity-len(reserved)-self.community_capacity
        self.slots = threading.BoundedSemaphore(self.ordinary_capacity)

    def capacity_snapshot(self):
        """Operational counts only; exclude URLs, identities and request bodies."""
        now = time.monotonic()
        with self._state_lock:
            lanes = {name: {'active': len(started),
                'oldest_seconds': round(max((now - t for t in started.values()), default=0), 1)}
                for name, started in self._active.items() if started}
            executions = list(self._executions.values())
        frames = sys._current_frames()
        stuck = []
        for route, started, thread in executions:
            if now - started < 30:
                continue
            frame = frames.get(thread)
            stack = []
            while frame is not None and len(stack) < 12:
                stack.append(frame.f_code.co_name)
                frame = frame.f_back
            stuck.append({'route': route, 'seconds': round(now-started, 1), 'waiting_stack': stack})
        return {'business_slots': self.capacity,
            'ordinary_slots': self.ordinary_capacity, 'community_slots': self.community_capacity,
            'reserved_paths': list(self.reserved_slots), 'active_lanes': lanes,
            'long_requests': stuck,
            'active_requests': [{'route': route, 'seconds': round(now-started, 1)}
                for route, started, _ in executions]}

    def __call__(self, environ, start_response):
        # Gthread changes the accepted socket back to blocking mode. Without an
        # idle timeout a client that stops reading holds this iterator, its
        # admission slot, and its HTTP thread indefinitely after the handler ends.
        connection = environ.get('gunicorn.socket')
        if connection is not None:
            connection.settimeout(self.io_idle_timeout)
        path = str(environ.get('PATH_INFO') or '')
        method = environ.get('REQUEST_METHOD', 'GET')
        recovery_download = path in self.RECOVERY_DOWNLOAD_PATHS and method in {'GET', 'HEAD'}
        static_community = path in self.STATIC_COMMUNITY_PATHS and method in {'GET','HEAD'}
        if path in self.PRIORITY_PATHS or method == 'OPTIONS' or recovery_download or static_community:
            response = self.application(environ, start_response)
            try:
                yield from response
            finally:
                close = getattr(response, 'close', None)
                if close:
                    close()
            return
        # The exact-account reset quote is a protected, read-only operation.
        # Share the short handoff lane so slow polling cannot starve checkout.
        reserved_path = '/admin_view_trader_token' if path == '/trader/reset_price_v153' and method in {'GET','HEAD'} else path
        slots = self.reserved_slots.get(reserved_path, self.slots)
        lane = reserved_path if reserved_path in self.reserved_slots else 'ordinary'
        # Uploads keep ordinary capacity; a slow file must not block short chat calls.
        if self.community_slots is not None and path.startswith('/community/') and path!='/community/upload':
            slots, lane = self.community_slots, 'community'
        if not slots.acquire(blocking=False):
            body = json.dumps({'success': False, 'code': 'NP_REQUEST_CAPACITY_BUSY',
                'operation_started': False,
                'error': 'The server is handling other requests. This request has not started. Please try again shortly.'}).encode()
            headers = [('Content-Type', 'application/json; charset=utf-8'),
                ('Content-Length', str(len(body))), ('Cache-Control', 'no-store'),
                ('Retry-After', '2'), ('Vary', 'Origin')]
            origin = str(environ.get('HTTP_ORIGIN') or '')
            if origin in self.ALLOWED_ORIGINS:
                headers.append(('Access-Control-Allow-Origin', origin))
            start_response('503 Service Unavailable', headers)
            yield body
            return
        token = object()
        # Static first route segment only; never include account IDs or queries.
        segment = path.strip('/').split('/')[0]
        route = '/'+segment if re.fullmatch(r'[A-Za-z][A-Za-z0-9_]{0,79}', segment) else '/dynamic'
        with self._state_lock:
            self._active.setdefault(lane, {})[token] = time.monotonic()
            self._executions[token] = (route, time.monotonic(), threading.get_ident())
        try:
            response = self.application(environ, start_response)
            try:
                # Bound each write rather than timing out a healthy slow download
                # of one large JSON body. The wire content/length stays identical.
                for chunk in response:
                    if len(chunk) <= 65536:
                        yield chunk
                    else:
                        for offset in range(0, len(chunk), 65536):
                            yield chunk[offset:offset + 65536]
            finally:
                close = getattr(response, 'close', None)
                if close:
                    close()
        finally:
            with self._state_lock:
                self._active[lane].pop(token, None)
                self._executions.pop(token, None)
            slots.release()
