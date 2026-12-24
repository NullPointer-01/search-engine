class IndexTransient(Exception):
    pass


class IndexRejected(Exception):
    pass


class BlobMissing(Exception):
    pass


class BlobReadError(Exception):
    pass


class RetriesExhausted(Exception):
    pass
