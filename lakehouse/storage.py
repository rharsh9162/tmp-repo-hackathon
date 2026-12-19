"""S3 operations shared by intake, workflow gates and Glue. All writes are create-only."""
import json
from hashlib import sha256

from .bronze import manifest, sources


def serialize(value):
    return json.dumps(value, default=str, sort_keys=True, allow_nan=False).encode()


class Storage:
    def __init__(self, bucket):
        import boto3
        self.bucket = bucket
        self.client = boto3.client("s3")

    def read(self, path):
        try:
            return self.client.get_object(Bucket=self.bucket, Key=path)["Body"].read()
        except self.client.exceptions.NoSuchKey as error:
            raise FileNotFoundError(path) from error

    def write(self, path, data):
        self.client.put_object(Bucket=self.bucket, Key=path, Body=data, IfNoneMatch="*")

    def document(self, path):
        return json.loads(self.read(path))

    def committed(self, batch):
        try:
            return self.document(f"control/{batch}/verified.json")
        except FileNotFoundError:
            return None

    def inputs(self, batch, digest):
        prefix = f"bronze/{batch}/"
        body = self.read(prefix+"manifest.json")
        if sha256(body).hexdigest() != digest:
            raise ValueError("Manifest changed")
        files = {name:self.read(prefix+name) for name in sources(batch).values()}
        if manifest(batch, files) != json.loads(body):
            raise ValueError("Source manifest mismatch")
        return files
