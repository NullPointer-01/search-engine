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
        "ref",
    }
)


def normalize_url(url: str) -> str:
    parsed = urlparse(url.strip())
    scheme = parsed.scheme.lower() or "https"
    netloc = parsed.netloc.lower()
    path = parsed.path.rstrip("/") or ""
    params_dict = parse_qs(parsed.query, keep_blank_values=False)
    filtered = {k: v for k, v in params_dict.items() if k not in _STRIPPED_PARAMS}
    clean_query = urlencode(sorted(filtered.items()), doseq=True)

    return urlunparse((scheme, netloc, path, "", clean_query, ""))


def get_url_hash(url: str) -> str:
    return hashlib.sha256(url.encode()).hexdigest()
