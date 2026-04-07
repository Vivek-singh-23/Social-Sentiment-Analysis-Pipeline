"""
enricher.py
-----------
Consumes events from the raw Event Hub (iot-raw-events), enriches each post
with user metadata (followers, country, is_verified) by looking up users.json,
and then republishes the enriched event to a second hub (iot-enriched-events).

Task 1.3 requirements:
  - Load users.json and hashtags.json into in-memory dicts at startup
  - Look up user_id to add followers, country, is_verified
  - Republish to iot-enriched-events

Consumer Lag Note (Task 1.3b):
  If the enricher falls behind and the Event Hub retention period expires
  (default 1 day, max 7 days on Standard tier), unconsumed messages are
  deleted. Strategies to handle this:
    1. Checkpoint offsets to durable storage (Azure Blob) so the enricher
       can resume from the last processed offset after a restart.
    2. Scale out: run multiple enricher replicas in the same consumer group.
    3. Increase Event Hub retention period and partition count.
    4. Use Azure Event Hub Capture to land raw events to ADLS as a safety net
       so you can reprocess from blob storage if the consumer drifts too far.
"""

# import json
# import logging
# import os
# from typing import Dict, Any

# from azure.eventhub import EventData, EventHubProducerClient
# from azure.eventhub import EventHubConsumerClient

# # ── Logging ────────────────────────────────────────────────────────────────────
# logging.basicConfig(
#     level=logging.INFO,
#     format="%(asctime)s [enricher] %(levelname)s %(message)s",
# )
# log = logging.getLogger(__name__)

# # ── Config ─────────────────────────────────────────────────────────────────────
# CONNECTION_STR = os.environ["EVENT_HUB_CONNECTION_STR"]
# RAW_HUB = os.environ.get("EVENT_HUB_NAME", "case-study-vivek-singh")
# ENRICHED_HUB = os.environ.get("ENRICHED_EVENT_HUB_NAME", "case-study-vivek-singh")
# CONSUMER_GROUP = os.environ.get("CONSUMER_GROUP", "macro_project_team_2")

# USERS_FILE = os.environ.get("USERS_FILE", "/app/data/users.json")
# HASHTAGS_FILE = os.environ.get("HASHTAGS_FILE", "/app/data/hashtags.json")

# # ── Helpers ────────────────────────────────────────────────────────────────────

# def _load_json(path: str) -> list[Dict[str, Any]]:
#     """Load JSON array or JSON-lines file."""
#     try:
#         with open(path, "r") as f:
#             content = f.read().strip()

#         if content.startswith("["):
#             return json.loads(content)

#         return [json.loads(line) for line in content.splitlines() if line.strip()]

#     except Exception as e:
#         log.error("Failed to load file %s: %s", path, e)
#         return []


# # ── Reference Loaders ──────────────────────────────────────────────────────────

# def load_users(path: str) -> Dict[str, Dict]:
#     users = _load_json(path)
#     result = {}

#     for u in users:
#         uid = str(u.get("user_id"))
#         if uid:
#             result[uid] = u

#     return result


# def load_hashtags(path: str) -> Dict[str, Dict]:
#     tags = _load_json(path)
#     result = {}

#     if not tags:
#         return result

#     # Detect correct key dynamically
#     sample = tags[0]
#     key = "tag" if "tag" in sample else "hashtag"

#     for t in tags:
#         tag_value = str(t.get(key))
#         if tag_value:
#             result[tag_value] = t

#     return result


# # ── Enrichment Logic ───────────────────────────────────────────────────────────

# def enrich(post: Dict, users: Dict, hashtags: Dict) -> Dict:
#     uid = str(post.get("user_id", ""))
#     user = users.get(uid, {})

#     # Add user fields
#     post["followers"] = user.get("followers", 0)
#     post["country"] = user.get("country", "unknown")
#     post["is_verified"] = user.get("is_verified", False)

#     # Add hashtag metadata
#     enriched_tags = []

#     for tag in post.get("hashtags", []):
#         tag_meta = hashtags.get(str(tag), {})

#         enriched_tags.append({
#             "tag": tag,
#             "avg_daily_mentions": tag_meta.get("avg_daily_mentions", 0),
#             "category": tag_meta.get("category", "unknown"),
#             "is_trending": tag_meta.get("is_trending", False),
#         })

#     post["hashtag_metadata"] = enriched_tags

#     return post


# # ── Event Hub Setup ────────────────────────────────────────────────────────────

# def make_producer() -> EventHubProducerClient:
#     return EventHubProducerClient.from_connection_string(
#         conn_str=CONNECTION_STR,
#         eventhub_name=ENRICHED_HUB,
#     )


# def on_event(partition_context, event, users, hashtags, producer):
#     try:
#         raw = json.loads(event.body_as_str(encoding="utf-8"))

#         enriched = enrich(raw, users, hashtags)
#         payload = json.dumps(enriched).encode("utf-8")

#         batch = producer.create_batch()
#         batch.add(EventData(payload))
#         producer.send_batch(batch)

#         log.info(
#             "Processed post_id=%s user_id=%s",
#             enriched.get("post_id"),
#             enriched.get("user_id"),
#         )

#     except Exception as e:
#         log.error("Error processing event: %s", e)

#     finally:
#         partition_context.update_checkpoint()


# # ── Main ───────────────────────────────────────────────────────────────────────

# def main():
#     log.info("Loading reference data...")

#     users = load_users(USERS_FILE)
#     hashtags = load_hashtags(HASHTAGS_FILE)

#     log.info("Loaded %d users and %d hashtags", len(users), len(hashtags))

#     producer = make_producer()

#     consumer = EventHubConsumerClient.from_connection_string(
#         conn_str=CONNECTION_STR,
#         consumer_group=CONSUMER_GROUP,
#         eventhub_name=RAW_HUB,
#     )

#     log.info("Listening to Event Hub: %s", RAW_HUB)

#     with producer, consumer:
#         consumer.receive(
#             on_event=lambda ctx, evt: on_event(ctx, evt, users, hashtags, producer),
#             starting_position="-1",
#         )


# if __name__ == "__main__":
#     main()

import json
import logging
import os
from typing import Dict, Any

from azure.eventhub import EventData, EventHubProducerClient
from azure.eventhub import EventHubConsumerClient

# ── Logging ────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [enricher] %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

# ── Config ────────────────────────────────────────────────────────────────
CONNECTION_STR = os.environ["EVENT_HUB_CONNECTION_STR"]
RAW_HUB = os.environ.get("EVENT_HUB_NAME", "case-study-vivek-singh")
ENRICHED_HUB = os.environ.get("ENRICHED_EVENT_HUB_NAME", "case-study-vivek-singh")
CONSUMER_GROUP = os.environ.get("CONSUMER_GROUP", "macro_project_team_2")

USERS_FILE = os.environ.get("USERS_FILE", "/app/data/users.json")
HASHTAGS_FILE = os.environ.get("HASHTAGS_FILE", "/app/data/hashtags.json")

# ── Helpers ───────────────────────────────────────────────────────────────
def _load_json(path: str) -> list[Dict[str, Any]]:
    """Load JSON array or JSON-lines file."""
    try:
        with open(path, "r") as f:
            content = f.read().strip()

        if content.startswith("["):
            return json.loads(content)

        return [json.loads(line) for line in content.splitlines() if line.strip()]

    except Exception as e:
        log.error("Failed to load file %s: %s", path, e)
        return []

def load_users(path: str) -> Dict[str, Dict]:
    users = _load_json(path)
    result = {}
    for u in users:
        uid = str(u.get("user_id"))
        if uid:
            result[uid] = u
    return result

def load_hashtags(path: str) -> Dict[str, Dict]:
    tags = _load_json(path)
    result = {}
    if not tags:
        return result

    # Detect key dynamically
    key = "tag" if "tag" in tags[0] else "hashtag"

    for t in tags:
        tag_value = str(t.get(key))
        if tag_value:
            result[tag_value] = t
    return result

# ── Enrichment Logic ─────────────────────────────────────────────────────
def enrich(post: Dict, users: Dict, hashtags: Dict) -> Dict:
    uid = str(post.get("user_id", ""))
    user = users.get(uid, {})

    # Add user fields
    post["followers"] = user.get("followers", 0)
    post["country"] = user.get("country", "unknown")
    post["is_verified"] = user.get("is_verified", False)

    # Add hashtag metadata
    enriched_tags = []
    for tag in post.get("hashtags", []):
        tag_meta = hashtags.get(str(tag), {})
        enriched_tags.append({
            "tag": tag,
            "avg_daily_mentions": tag_meta.get("avg_daily_mentions", 0),
            "category": tag_meta.get("category", "unknown"),
            "is_trending": tag_meta.get("is_trending", False),
        })
    post["hashtag_metadata"] = enriched_tags

    # Compute consistent sentiment
    try:
        score = float(post.get("sentiment_score", 0.0))
    except ValueError:
        score = 0.0

    if score > 0.2:
        sentiment = "Positive"
    elif score < -0.2:
        sentiment = "Negative"
    else:
        sentiment = "Neutral"

    post["sentiment"] = sentiment
    post["sentiment_bucket"] = sentiment

    return post

# ── Event Hub Setup ─────────────────────────────────────────────────────
def make_producer() -> EventHubProducerClient:
    return EventHubProducerClient.from_connection_string(
        conn_str=CONNECTION_STR,
        eventhub_name=ENRICHED_HUB,
    )

def on_event(partition_context, event, users, hashtags, producer):
    try:
        raw = json.loads(event.body_as_str(encoding="utf-8"))

        enriched = enrich(raw, users, hashtags)
        payload = json.dumps(enriched).encode("utf-8")

        batch = producer.create_batch()
        batch.add(EventData(payload))
        producer.send_batch(batch)

        log.info(
            "Processed post_id=%s user_id=%s sentiment=%s",
            enriched.get("post_id"),
            enriched.get("user_id"),
            enriched.get("sentiment"),
        )

    except Exception as e:
        log.error("Error processing event: %s", e)

    finally:
        partition_context.update_checkpoint()

# ── Main ────────────────────────────────────────────────────────────────
def main():
    log.info("Loading reference data...")

    users = load_users(USERS_FILE)
    hashtags = load_hashtags(HASHTAGS_FILE)

    log.info("Loaded %d users and %d hashtags", len(users), len(hashtags))

    producer = make_producer()

    consumer = EventHubConsumerClient.from_connection_string(
        conn_str=CONNECTION_STR,
        consumer_group=CONSUMER_GROUP,
        eventhub_name=RAW_HUB,
    )

    log.info("Listening to Event Hub: %s", RAW_HUB)

    with producer, consumer:
        consumer.receive(
            on_event=lambda ctx, evt: on_event(ctx, evt, users, hashtags, producer),
            starting_position="-1",
        )

if __name__ == "__main__":
    main()