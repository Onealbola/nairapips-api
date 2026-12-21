"""Keep preserved incident evidence out of normal business reads, before limits."""
from urllib.parse import parse_qsl, urlsplit, urlunsplit

TABLES = frozenset({'traders', 'trader_accounts', 'challenge_purchases', 'mt5_pool'})
EXCLUSION = 'or(archive_reason.is.null,archive_reason.neq.security_incident_20261221)'


def read_arguments(project_url, method, url, params=None):
    target, actual = urlsplit(project_url), urlsplit(str(url))
    if str(method).upper() not in {'GET', 'HEAD'} or actual.netloc != target.netloc:
        return url, params
    if actual.path not in {'/rest/v1/' + table for table in TABLES}:
        return url, params
    entries = list(parse_qsl(actual.query, keep_blank_values=True))
    source = params.items() if hasattr(params, 'items') else (params or [])
    for key, value in source:
        if isinstance(value, (list, tuple)):
            entries.extend((key, item) for item in value)
        else:
            entries.append((key, value))
    old = [str(value) for key, value in entries if key == 'and' and value is not None]
    entries = [(key, value) for key, value in entries if key != 'and']
    clauses = ['and' + value for value in old]
    clauses.append(EXCLUSION)
    entries.append(('and', '(' + ','.join(clauses) + ')'))
    clean_url = urlunsplit((actual.scheme, actual.netloc, actual.path, '', actual.fragment))
    return clean_url, entries


def sdk_read_hook(project_url):
    def apply(request):
        import httpx
        url, params = read_arguments(project_url, request.method, request.url)
        if params is not None:
            request.url = httpx.URL(str(url), params=params)
    return apply


class BusinessHttp:
    """Requests-compatible facade; other hosts, writes and existing filters survive."""
    def __init__(self, module, project_url):
        self.module, self.project_url = module, project_url

    def __getattr__(self, name):
        return getattr(self.module, name)

    def request(self, method, url, **kwargs):
        original = kwargs.pop('params', None)
        url, params = read_arguments(self.project_url, method, url, original)
        if params is not None:
            kwargs['params'] = params
        return self.module.request(method, url, **kwargs)

    def get(self, url, **kwargs):
        return self.request('GET', url, **kwargs)

    def head(self, url, **kwargs):
        return self.request('HEAD', url, **kwargs)

    def Session(self):
        root = self.project_url
        parent = self.module.Session
        class BusinessSession(parent):
            def request(self, method, url, **kwargs):
                original = kwargs.pop('params', None)
                url, params = read_arguments(root, method, url, original)
                if params is not None:
                    kwargs['params'] = params
                return super().request(method, url, **kwargs)
        return BusinessSession()

    session = Session
