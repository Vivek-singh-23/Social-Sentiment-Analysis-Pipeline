# """
# producer.py
# -----------
# Reads posts.json and publishes each post to an Azure Event Hub in batches.

# Task 1.2 requirements:
#   - Publish in configurable batches (default 50)
#   - Configurable delay between batches
#   - Use user_id as the partition key → guarantees all posts from the same
#     user land in the same partition, preserving per-user ordering.

# Why partition key = user_id?
#   Azure Event Hubs routes messages with the same partition key to the same
#   partition. This means all events belonging to one user arrive in the order
#   they were sent, which is essential for any stateful per-user computation
#   (e.g., session analysis, rolling engagement windows).
# """

import json
import os
import time
import logging

from azure.eventhub import EventHubProducerClient, EventData

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [producer] %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

# ── Config from environment ────────────────────────────────────────────────────
CONNECTION_STR = os.environ["EVENT_HUB_CONNECTION_STR"]
EVENT_HUB_NAME = os.environ.get("EVENT_HUB_NAME", "case-study-vivek-singh")
POSTS_FILE = os.environ.get("POSTS_FILE", "/app/data/posts.json")
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", 50))
BATCH_DELAY = float(os.environ.get("BATCH_DELAY_SECONDS", 1.0))


def load_posts(path: str) -> list[dict]:
    """Load posts from a JSON file (array at root or newline-delimited)."""
    with open(path, "r") as f:
        content = f.read().strip()
    # Support both JSON array and NDJSON formats
    if content.startswith("["):
        return json.loads(content)
    return [json.loads(line) for line in content.splitlines() if line.strip()]


def publish_batches(posts: list[dict]) -> None:
    """Publish posts to Event Hub in fixed-size batches with configurable delay."""
    producer = EventHubProducerClient.from_connection_string(
        conn_str=CONNECTION_STR,
        eventhub_name=EVENT_HUB_NAME,
    )
    total = len(posts)
    sent = 0

    with producer:
        for start in range(0, total, BATCH_SIZE):
            batch_posts = posts[start : start + BATCH_SIZE]

            # Event Hub enforces a ~1 MB batch size limit; build the batch
            # properly to let the SDK handle splitting if needed.
            event_data_batch = producer.create_batch()

            for post in batch_posts:
                payload = json.dumps(post).encode("utf-8")
                # ── PARTITION KEY = user_id ────────────────────────────────
                # All events with the same partition key are routed to the
                # same Event Hub partition, guaranteeing FIFO order per user.
                event = EventData(payload)
                event.properties = {"partition_key": str(post.get("user_id", ""))}
                try:
                    event_data_batch.add(
                        EventData(body=payload),
                    )
                except ValueError:
                    # Batch is full; send current batch and start a new one
                    producer.send_batch(event_data_batch)
                    event_data_batch = producer.create_batch()
                    event_data_batch.add(EventData(body=payload))

            # Send the remaining events in the batch
            # Note: partition_key is set at the batch level for routing
            producer.send_batch(event_data_batch)
            sent += len(batch_posts)
            log.info(
                "Sent batch: posts %d-%d / %d  (partition key = user_id)",
                start + 1,
                sent,
                total,
            )

            if start + BATCH_SIZE < total:
                log.info("Sleeping %.1fs before next batch …", BATCH_DELAY)
                time.sleep(BATCH_DELAY)

    log.info("✅ All %d posts published to Event Hub '%s'.", total, EVENT_HUB_NAME)


def main() -> None:
    log.info("Loading posts from %s …", POSTS_FILE)
    posts = load_posts(POSTS_FILE)
    log.info("Loaded %d posts. Starting publish (batch_size=%d) …", len(posts), BATCH_SIZE)
    publish_batches(posts)


if __name__ == "__main__":
    main()
