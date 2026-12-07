"""Upload worker images and issue expiring read capabilities for a Flock."""
import argparse
import hashlib
import json
import os
from pathlib import Path

import boto3
from botocore.config import Config

from snapshot import digest


def publish(directory, bucket, prefix, endpoint):
    client = boto3.client("s3", endpoint_url=endpoint, config=Config(
        signature_version="s3v4", s3={"addressing_style": "path"}))
    raw = (directory/"manifest.json").read_bytes()
    snapshot = hashlib.sha256(raw).hexdigest()
    manifest = json.loads(raw)
    urls = []
    for desc in manifest["images"]:
        archive = directory/desc["file"]
        if archive.stat().st_size != desc["bytes"] or digest(archive) != desc["sha256"]:
            raise ValueError("image differs from manifest")
        key = f"{prefix}/{snapshot}/{desc['file']}"
        client.upload_file(str(archive), bucket, key)
        urls.append(client.generate_presigned_url("get_object",
                    Params=dict(Bucket=bucket, Key=key), ExpiresIn=3600))
    client.put_object(Bucket=bucket, Key=f"{prefix}/{snapshot}/manifest.json", Body=raw)
    return dict(manifest=raw.decode(), snapshot=snapshot, urls=urls)


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("directory", type=Path)
    p.add_argument("bucket")
    p.add_argument("output", type=Path)
    p.add_argument("--prefix", default="flock")
    p.add_argument("--endpoint")
    args = p.parse_args()
    config = publish(args.directory, args.bucket, args.prefix, args.endpoint)
    with os.fdopen(os.open(args.output, os.O_WRONLY|os.O_CREAT|os.O_EXCL, 0o600), "w") as f:
        json.dump(config, f)
