"""Выполнение этапов 2–6 задания в бакете docvault."""
import argparse
import json
from pathlib import Path

from api import BUCKET, s3

OWNER = "user-12345"
PART_SIZE = 5 * 1024 * 1024
BASE_DIR = Path(__file__).resolve().parent
CONTRACT = BASE_DIR / "contract.pdf"


def original(filename):
    return {
        "Bucket": BUCKET,
        "Key": f"docs/{OWNER}/originals/{filename}",
        "ContentType": "application/pdf",
        "Metadata": {"owner": OWNER, "filename": filename},
        "Tagging": "type=original&visibility=private",
    }


def upload_contract(number):
    # Номер в PDF меняется без изменения длины поля и смещений объектов.
    revision = f"V.{number:02d}"
    pdf = CONTRACT.read_bytes().replace(b"V.03", revision.encode())
    result = s3.put_object(**original("contract.pdf"), Body=pdf)
    print("contract.pdf", revision, "VersionId", result["VersionId"])


def structure():
    # Включаем версионирование до первой загрузки, чтобы у всех трёх версий был ID.
    s3.put_bucket_versioning(Bucket=BUCKET, VersioningConfiguration={"Status": "Enabled"})
    upload_contract(1)
    s3.put_object(Bucket=BUCKET, Key="public/example.txt", Body=b"DocVault public example\n",
                  ContentType="text/plain")
    print("Загружен public/example.txt")


def versioning():
    upload_contract(2)
    upload_contract(3)
    # Удаление без VersionId ставит маркер. Его снимет helper check versioning.
    result = s3.delete_object(Bucket=BUCKET, Key=original("contract.pdf")["Key"])
    print("contract.pdf, DeleteMarker", result["DeleteMarker"], "VersionId", result["VersionId"])


def pdf_parts(pdf):
    # Пробелы между trailer и startxref допустимы в PDF. Адреса объектов
    # не меняются, а в памяти одновременно нужна только одна часть на 5 МиБ.
    body, trailer = pdf.rsplit(b"startxref", 1)
    yield body.ljust(PART_SIZE)
    for _ in range(8):
        yield b" " * PART_SIZE
    yield (b"startxref" + trailer).rjust(PART_SIZE)


def multipart():
    pdf = CONTRACT.read_bytes()
    options = original("big.pdf")
    upload = s3.create_multipart_upload(**options)
    target = {"Bucket": BUCKET, "Key": options["Key"], "UploadId": upload["UploadId"]}
    parts = []
    try:
        for number, data in enumerate(pdf_parts(pdf), 1):
            part = s3.upload_part(**target, PartNumber=number, Body=data)
            parts.append({"PartNumber": number, "ETag": part["ETag"]})
        result = s3.complete_multipart_upload(**target, MultipartUpload={"Parts": parts})
    except Exception:
        s3.abort_multipart_upload(**target)
        raise
    print("big.pdf, 10 частей по 5 МиБ, ETag", result["ETag"])


def access():
    policy = {
        "Version": "2012-10-17",
        "Statement": [{
            "Effect": "Allow",
            "Principal": {"AWS": ["*"]},
            "Action": ["s3:GetObject"],
            "Resource": [f"arn:aws:s3:::{BUCKET}/public/*"],
        }],
    }
    s3.put_bucket_policy(Bucket=BUCKET, Policy=json.dumps(policy))
    print("Анонимное чтение разрешено для public/*")


def lifecycle():
    rules = json.loads((BASE_DIR / "lifecycle.json").read_text())
    s3.put_bucket_lifecycle_configuration(Bucket=BUCKET, LifecycleConfiguration=rules)
    print(json.dumps(s3.get_bucket_lifecycle_configuration(Bucket=BUCKET)["Rules"], indent=2))


if __name__ == "__main__":
    steps = {
        "structure": structure,
        "versioning": versioning,
        "multipart": multipart,
        "access": access,
        "lifecycle": lifecycle,
    }
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=steps)
    steps[parser.parse_args().step]()
