import hashlib

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

from common.config import (
    S3_ACCESS_KEY,
    S3_ENDPOINT_URL,
    S3_REGION,
    S3_SECRET_KEY,
    RAW_HTML_BUCKET,
)

_ERRORS = {"NoSuchKey", "404"}


class BlobStore:
    def __init__(self, bucket: str = RAW_HTML_BUCKET):
        self._bucket = bucket
        self._client = boto3.client(
            "s3",
            aws_access_key_id=S3_ACCESS_KEY,
            aws_secret_access_key=S3_SECRET_KEY,
            region_name=S3_REGION,
            endpoint_url=S3_ENDPOINT_URL,
            config=Config(
                signature_version="s3v4",
                s3={"addressing_style": "path"},
            ),
        )

    def put(self, key: str, content: str) -> str:
        body = content.encode("utf-8")

        self._client.put_object(
            Bucket=self._bucket,
            Key=key,
            Body=body,
            ContentType="text/html; charset=utf-8",
        )

        return hashlib.sha256(body).hexdigest()

    def get(self, key: str) -> str | None:
        try:
            response = self._client.get_object(
                Bucket=self._bucket,
                Key=key,
            )
        except ClientError as e:
            if e.response.get("Error", {}).get("Code") in _ERRORS:
                return None
            raise

        return response["Body"].read().decode(
            "utf-8", errors="ignore",
        )
