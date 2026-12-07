# blob storage: minio / s3, or a plain local folder. same methods on both, so callers don't care.
#   land       -> raw copies    ({dataset}/{provider}/{delivery}/{sha256}{ext})
#   datastore  -> parquet files of each step (see src/datastore.py)

import os
import shutil

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError

from src.config import ROOT


class S3Store:
    def __init__(self, s3cfg, bucket=None):
        self.bucket = bucket or s3cfg["bucket"]
        self.client = boto3.client(
            "s3", endpoint_url=s3cfg["endpoint"], aws_access_key_id=s3cfg["access_key"],
            aws_secret_access_key=s3cfg["secret_key"], region_name="us-east-1",
            config=Config(connect_timeout=3, retries={"max_attempts": 2}))
        try:
            try:
                self.client.head_bucket(Bucket=self.bucket)
            except ClientError:
                self.client.create_bucket(Bucket=self.bucket)  # first run
        except EndpointConnectionError:
            raise SystemExit(f"can't reach s3/minio at {s3cfg['endpoint']}\n"
                             "  -> docker compose up -d minio   (or switch to local storage in config.toml)")

    def where(self):
        return f"s3://{self.bucket}"

    def put(self, key, path):
        self.client.upload_file(str(path), self.bucket, key)  # same key twice = replaced, harmless
        return f"s3://{self.bucket}/{key}"

    def put_bytes(self, key, data):
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data)  # all or nothing

    def get_bytes(self, key):
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def exists(self, key):
        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError:
            return False

    def list(self, prefix=""):
        keys = []
        for page in self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            keys += [o["Key"] for o in page.get("Contents", [])]
        return keys

    def delete(self, keys):
        keys = list(keys)
        for i in range(0, len(keys), 1000):          # s3 deletes at most 1000 keys per request
            self.client.delete_objects(Bucket=self.bucket, Delete={
                "Objects": [{"Key": k} for k in keys[i:i + 1000]], "Quiet": True})


class LocalStore:
    def __init__(self, folder):
        self.folder = ROOT / folder

    def where(self):
        return str(self.folder)

    def put(self, key, path):
        dest = self.folder / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy2(path, dest)
        return str(dest)

    def put_bytes(self, key, data):
        dest = self.folder / key
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(dest.name + ".tmp")
        tmp.write_bytes(data)
        os.replace(tmp, dest)  # rename is atomic: readers never see half a file

    def get_bytes(self, key):
        return (self.folder / key).read_bytes()

    def exists(self, key):
        return (self.folder / key).is_file()

    def list(self, prefix=""):
        base = self.folder / prefix
        if not base.exists():
            return []
        return [p.relative_to(self.folder).as_posix() for p in base.rglob("*")
                if p.is_file() and not p.name.endswith(".tmp")]

    def delete(self, keys):
        """the files, then the folders they leave empty (never above the store's own folder)"""
        for key in keys:
            path = self.folder / key
            path.unlink(missing_ok=True)
            for parent in path.parents:
                if parent == self.folder or not parent.is_relative_to(self.folder):
                    break
                try:
                    parent.rmdir()                   # only if empty
                except OSError:
                    break


def open_store(cfg, kind, local_dir, bucket=None):
    """kind 's3' -> bucket in minio, 'local' -> local_dir under the project folder"""
    if kind == "local":
        return LocalStore(local_dir)
    if kind == "s3":
        return S3Store(cfg["s3"], bucket)
    raise SystemExit(f"unknown storage '{kind}' - use 's3' or 'local'")


def read_stored(cfg, stored_at):
    """bytes of a file land stored: 's3://bucket/key' or a local path"""
    if stored_at.startswith("s3://"):
        bucket, key = stored_at[len("s3://"):].split("/", 1)
        return S3Store(cfg["s3"], bucket).get_bytes(key)
    return open(stored_at, "rb").read()
