import csv
import io
import json
import re
import uuid
from datetime import datetime, timezone
from email import policy
from email.parser import BytesParser
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import quote, unquote, urlsplit

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

BUCKET = "docvault"
s3 = boto3.client(
    "s3",
    endpoint_url="http://localhost:9000",
    aws_access_key_id="minioadmin",
    aws_secret_access_key="minioadmin",
    region_name="ru-central1",
    config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
)


def list_objects(prefix=""):
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
        yield from page.get("Contents", [])


def upload_document(owner, prefix, headers, stream):
    invalid = 415, {"error": "UNSUPPORTED_FORMAT"}
    length = headers.get("Content-Length", "")
    if headers.get_content_type() != "multipart/form-data" or not length.isdecimal():
        return invalid

    # Парсер MIME использует boundary из Content-Type для разделения полей формы.
    header = f"Content-Type: {headers['Content-Type']}\r\n\r\n".encode("latin-1")
    form = BytesParser(policy=policy.default).parsebytes(header + stream.read(int(length)))
    for part in form.iter_parts():
        if (part.get_content_disposition() == "form-data"
                and part.get_param("name", header="Content-Disposition") == "file"):
            break
    else:
        return invalid

    filename = part.get_filename() or ""
    if part.get_content_type() != "application/pdf" or not filename.lower().endswith(".pdf"):
        return invalid

    doc_id = str(uuid.uuid4())
    # boto3 требует ASCII в заголовках x-amz-meta-*.
    stored_name = filename if filename.isascii() and "%" not in filename else quote(filename)

    s3.put_object(
        Bucket=BUCKET,
        Key=f"{prefix}{doc_id}.pdf",
        Body=part.get_payload(decode=True),
        ContentType="application/pdf",
        Metadata={"owner": owner, "filename": stored_name},
        Tagging="type=original&visibility=private",
    )
    return 201, {"doc_id": doc_id, "filename": filename}


def list_documents(prefix):
    documents = []
    for obj in list_objects(prefix):
        key = obj["Key"]
        if not key.endswith(".pdf"):
            continue
        metadata = s3.head_object(Bucket=BUCKET, Key=key)["Metadata"]
        filename = unquote(metadata.get("filename", key.rsplit("/", 1)[-1]))
        documents.append({
            "doc_id": key.removeprefix(prefix).removesuffix(".pdf"),
            "filename": filename,
            "size": obj["Size"],
            "uploaded_at": obj["LastModified"].isoformat(),
        })
    return 200, {"documents": documents}


def document_url(owner, prefix, doc_id):
    params = {"Bucket": BUCKET, "Key": f"{prefix}{doc_id}.pdf"}
    try:
        head = s3.head_object(**params)
    except ClientError as error:
        if error.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
            return 404, {"error": "NOT_FOUND"}
        raise
    if head["Metadata"].get("owner") != owner:
        return 403, {"error": "FORBIDDEN"}
    url = s3.generate_presigned_url("get_object", Params=params, ExpiresIn=3600)
    return 200, {"url": url, "expires_in": 3600}


def rebuild_analytics():
    report = io.StringIO()
    writer = csv.writer(report, lineterminator="\n")
    writer.writerow(["owner", "type", "size_bytes"])
    for obj in list_objects():
        key = obj["Key"]
        head = s3.head_object(Bucket=BUCKET, Key=key)
        tag_set = s3.get_object_tagging(Bucket=BUCKET, Key=key).get("TagSet", [])
        tags = {tag["Key"]: tag["Value"] for tag in tag_set}
        parts = key.split("/")
        prefix_owner = parts[1] if parts[0] == "docs" and len(parts) > 2 else parts[0]
        owner = head["Metadata"].get("owner") or prefix_owner
        writer.writerow([owner, tags.get("type"), head["ContentLength"]])

    today = datetime.now(timezone.utc).date()
    key = f"analytics/{today}/audit_report.csv"
    s3.put_object(Bucket=BUCKET, Key=key, Body=report.getvalue().encode(), ContentType="text/csv")
    return 200, {"status": "ok", "key": key}


class Handler(BaseHTTPRequestHandler):
    def route(self):
        owner = self.headers.get("X-API-Key", "")
        if not re.fullmatch(r"[A-Za-z0-9_-]+", owner):
            return 401, {"error": "UNAUTHORIZED"}

        prefix = f"docs/{owner}/originals/"
        path = unquote(urlsplit(self.path).path)
        if path == "/api/v1/documents":
            if self.command == "POST":
                return upload_document(owner, prefix, self.headers, self.rfile)
            return list_documents(prefix)
        match = re.fullmatch(r"/api/v1/documents/([^/]+)/url", path)
        if match and self.command == "GET":
            return document_url(owner, prefix, match.group(1))
        if path == "/api/v1/analytics/rebuild" and self.command == "POST":
            return rebuild_analytics()
        return 404, {"error": "NOT_FOUND"}

    def serve_api(self):
        try:
            status, payload = self.route()
        except (BotoCoreError, ClientError) as error:
            self.log_error("%s", error)
            status, payload = 502, {"error": "S3_ERROR"}
        body = json.dumps(payload, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST = serve_api


if __name__ == "__main__":
    with ThreadingHTTPServer(("0.0.0.0", 8000), Handler) as server:
        print("DocVault API запущен на http://localhost:8000", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass
