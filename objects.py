"""Loopback-only S3 test adapter for immutable, content-addressed artifacts."""
import hashlib
import os
import re
import secrets
import shutil
import tempfile
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread

import boto3
from botocore import UNSIGNED
from botocore.config import Config


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def target(self):
        match = re.fullmatch(r"/robolog/([a-f0-9]{64})", self.path)
        if self.headers.get("x-amz-meta-session") != self.server.token or not match:
            self.send_error(403)
            return None
        return self.server.root / match[1]

    def do_PUT(self):
        path = self.target()
        if path is None:
            return
        length = int(self.headers.get("Content-Length", "-1"))
        if not 0 <= length <= 512 * 1024**2:
            return self.send_error(413)
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
            tmp = Path(out.name)
            h = hashlib.sha256()
            while length:
                chunk = self.rfile.read(min(length, 1024**2))
                if not chunk:
                    break
                h.update(chunk)
                out.write(chunk)
                length -= len(chunk)
        try:
            if length or h.hexdigest() != path.name:
                return self.send_error(400)
            if not path.exists():
                os.replace(tmp, path)
            self.send_response(200)
            self.end_headers()
        finally:
            tmp.unlink(missing_ok=True)

    def do_GET(self):
        path = self.target()
        if path is None:
            return
        if not path.is_file():
            return self.send_error(404)
        self.send_response(200)
        self.send_header("Content-Length", str(path.stat().st_size))
        self.end_headers()
        with path.open("rb") as stream:
            shutil.copyfileobj(stream, self.wfile)


@contextmanager
def local_store(root=Path("runs/objects")):
    root.mkdir(parents=True, exist_ok=True)
    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        server.root = root
        server.token = secrets.token_hex(32)
        client = boto3.client("s3", region_name="us-east-1",
            endpoint_url=f"http://127.0.0.1:{server.server_port}",
            aws_access_key_id="local", aws_secret_access_key="local",
            config=Config(signature_version=UNSIGNED, proxies={},
                          request_checksum_calculation="when_required",
                          s3={"addressing_style": "path"}))
        client.meta.events.register("before-send.s3", lambda request, **kw:
            request.headers.update({"x-amz-meta-session": server.token}))
        Thread(target=server.serve_forever, daemon=True).start()
        try:
            yield client
        finally:
            server.shutdown()
            client.close()


def publish(client, path, bucket="robolog"):
    with path.open("rb") as stream:
        key = hashlib.file_digest(stream, "sha256").hexdigest()
        stream.seek(0)
        client.put_object(Bucket=bucket, Key=key, Body=stream)
    stream = client.get_object(Bucket=bucket, Key=key)["Body"]
    try:
        h = hashlib.sha256()
        for chunk in stream.iter_chunks(1024**2):
            h.update(chunk)
        if h.hexdigest() != key:
            raise ValueError("Object failed read-back verification")
    finally:
        stream.close()
    return f"s3://{bucket}/{key}"
