"""
Uploads modeling/model_objects/model_v2.json (model + rating state) to the model bucket.

Credentials come from the environment (never hardcode them):
  MODEL_ACCESS_KEY_ID, MODEL_SECRET_ACCESS_KEY, LOGS_ENDPOINT_URL, MODEL_BUCKET

Keys are prefixed "0-" so the legacy front end, which loads the max key in the bucket
(a .pickle), keeps working until the new front end is deployed.
"""
import datetime
import os

import boto3

# Load credentials from export.env (next to this file) if it exists; real env vars win.
_env = os.path.join(os.path.dirname(os.path.abspath(__file__)), "export.env")
if os.path.exists(_env):
    for _line in open(_env):
        if _line.strip() and not _line.startswith("#") and "=" in _line:
            _k, _v = _line.strip().split("=", 1)
            os.environ.setdefault(_k.strip(), _v.strip())

missing = [k for k in ("MODEL_ACCESS_KEY_ID", "MODEL_SECRET_ACCESS_KEY", "LOGS_ENDPOINT_URL", "MODEL_BUCKET") if not os.environ.get(k)]
if missing:
    raise SystemExit(f"Missing in export.env: {', '.join(missing)}")

now = str(datetime.datetime.now()).replace(" ", "_")[:19].replace(":", "-")
bucket = os.environ["MODEL_BUCKET"]
key = f"0-{now}-model.json"

s3 = boto3.resource(
    service_name="s3",
    aws_access_key_id=os.environ["MODEL_ACCESS_KEY_ID"],
    aws_secret_access_key=os.environ["MODEL_SECRET_ACCESS_KEY"],
    endpoint_url=os.environ["LOGS_ENDPOINT_URL"],
)

with open("model_objects/model_v2.json", "rb") as f:
    s3.Bucket(bucket).put_object(Key=key, Body=f.read())

print(f"File uploaded to bucket {bucket} as {key}")
