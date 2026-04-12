"""
gcs_writer.py
-------------
Pulls enriched events from Pub/Sub (snowflake-loader-sub), batches them,
and writes NDJSON files to a GCS bucket for Snowpipe ingestion.

Minimises latency by flushing on EITHER:
  - batch size threshold (default 100 messages), OR
  - time interval (default 10 seconds)
whichever comes first.
"""

import json
import os
import time
import logging
import uuid
from datetime import datetime, timezone

from google.cloud import pubsub_v1, storage

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [gcs-writer] %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

# ── Config ─────────────────────────────────────────────────────────────────────
GCP_PROJECT_ID = os.environ["GCP_PROJECT_ID"]
SUBSCRIPTION = os.environ.get("PUBSUB_SUBSCRIPTION", "snowflake-loader-sub")
GCS_BUCKET = os.environ["GCS_STAGING_BUCKET"]
GCS_PREFIX = os.environ.get("GCS_PREFIX", "raw/posts/")
BATCH_SIZE = int(os.environ.get("GCS_BATCH_SIZE", "100"))
FLUSH_INTERVAL = int(os.environ.get("GCS_FLUSH_INTERVAL_SECONDS", "10"))

# ── GCS client ─────────────────────────────────────────────────────────────────
storage_client = storage.Client()
bucket = storage_client.bucket(GCS_BUCKET)

buffer = []
last_flush = time.time()


def flush_to_gcs():
    """Write buffered records as a single NDJSON file to GCS."""
    global buffer, last_flush
    if not buffer:
        return
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    blob_name = f"{GCS_PREFIX}{ts}_{uuid.uuid4().hex[:8]}.json"
    blob = bucket.blob(blob_name)
    # Newline-delimited JSON (one JSON object per line)
    content = "\n".join(json.dumps(record) for record in buffer)
    blob.upload_from_string(content, content_type="application/json")
    log.info("Flushed %d records → gs://%s/%s", len(buffer), GCS_BUCKET, blob_name)
    buffer = []
    last_flush = time.time()


def callback(message):
    """Pub/Sub message callback — buffer and flush when threshold met."""
    global buffer
    try:
        data = json.loads(message.data.decode("utf-8"))
        buffer.append(data)
        message.ack()
        if len(buffer) >= BATCH_SIZE:
            flush_to_gcs()
    except Exception as e:
        log.error("Error processing message: %s", e)
        message.nack()


def main():
    subscriber = pubsub_v1.SubscriberClient()
    sub_path = subscriber.subscription_path(GCP_PROJECT_ID, SUBSCRIPTION)
    log.info(
        "Listening on %s, flushing every %d records or %ds …",
        sub_path,
        BATCH_SIZE,
        FLUSH_INTERVAL,
    )

    future = subscriber.subscribe(sub_path, callback=callback)
    try:
        while True:
            if time.time() - last_flush >= FLUSH_INTERVAL and buffer:
                flush_to_gcs()
            time.sleep(1)
    except KeyboardInterrupt:
        future.cancel()
        flush_to_gcs()  # flush remaining
        log.info("Shut down.")


if __name__ == "__main__":
    main()
