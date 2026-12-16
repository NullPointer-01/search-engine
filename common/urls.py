import hashlib
from urllib.parse import urlparse, urlunparse, urlencode, parse_qs

_STRIPPED_PARAMS = frozenset(
    {
        "utm_source",
        "utm_medium",
        "utm_campaign",
        "utm_term",
        "utm_content",
        "fbclid",
    }
)

_DEFAULT_PORTS = {"http": ":80", "https": ":443"}


def normalize_url(url: str) -> str:
    # (RFC 3986 scheme-based normalization).
    parsed = urlparse(url.strip())
    scheme = parsed.scheme.lower() or "https"

    netloc = parsed.netloc.lower()
    default_port = _DEFAULT_PORTS.get(scheme)
    if default_port and netloc.endswith(default_port):
        netloc = netloc[: -len(default_port)]

    # Keep a non-root trailing slash, it may be a distinct resource
    path = "" if parsed.path == "/" else parsed.path

    # Keep valueless params
    params_dict = parse_qs(parsed.query, keep_blank_values=True)
    filtered = {k: v for k, v in params_dict.items() if k not in _STRIPPED_PARAMS}
    clean_query = urlencode(sorted(filtered.items()), doseq=True)

    return urlunparse((scheme, netloc, path, "", clean_query, ""))


def get_url_hash(url: str) -> str:
    return hashlib.sha256(url.encode()).hexdigest()
