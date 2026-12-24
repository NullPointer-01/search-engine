import hashlib


def content_hash(body: str) -> str | None:
    text = body.strip()
    if not text:
        return None
    return hashlib.sha256(text.encode("utf-8")).hexdigest()
