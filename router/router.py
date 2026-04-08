"""
router.py
---------
Consumes enriched events from iot-enriched-events (Azure Event Hub) and
publishes each event to a GCP Pub/Sub topic.

Task 3b requirements:
  - Read from the enriched Event Hub consumer group
  - Publish to Pub/Sub topic 'social-sentiment-processed'
  - Set message attributes: platform and sentiment (rounded to 2 dp)

Message Attributes vs Body (Task 3c):
  Pub/Sub message attributes are key-value string pairs attached alongside
  the binary message body. The body holds the full payload; attributes are
  lightweight metadata.

  Two scenarios where attribute-level subscription filters beat app-side:
    1. Platform fan-out: a subscription filtered on platform="twitter" means
       only Twitter posts are delivered — subscribers never receive, decode,
       and discard irrelevant messages, saving CPU and egress costs.
    2. Sentiment alerting: a subscription with filter sentiment_bucket="negative"
       can feed a real-time alert service without that service needing to
       deserialise every message to check the field.
"""

import json
import logging
import os

from azure.eventhub import EventHubConsumerClient
from google.cloud import pubsub_v1

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [router] %(levelname)s %(message)s",
)
log = logging.getLogger(__name__)

# ── Config ─────────────────────────────────────────────────────────────────────
ENRICHED_CONNECTION_STR = os.environ.get("ENRICHED_EVENT_HUB_CONNECTION_STR", os.environ.get("EVENT_HUB_CONNECTION_STR"))
ENRICHED_HUB = os.environ.get("ENRICHED_EVENT_HUB_NAME", "vivek-retail-stream")
CONSUMER_GROUP_ENRICHED = os.environ.get("CONSUMER_GROUP_ENRICHED", "macro_project_team2_enricher")

GCP_PROJECT_ID = os.environ["GCP_PROJECT_ID"]
PUBSUB_TOPIC = os.environ.get("PUBSUB_TOPIC", "social-sentiment-processed")


def make_publisher() -> pubsub_v1.PublisherClient:
    """Create and return a GCP Pub/Sub publisher client."""
    # GOOGLE_APPLICATION_CREDENTIALS env var points to the service-account JSON
    return pubsub_v1.PublisherClient()


def on_event(
    partition_context,
    event,
    publisher: pubsub_v1.PublisherClient,
    topic_path: str,
) -> None:
    """Callback invoked for each enriched event received from Event Hub."""
    try:
        data: dict = json.loads(event.body_as_str(encoding="utf-8"))

        payload = json.dumps(data).encode("utf-8")

        # ── Message Attributes ─────────────────────────────────────────────
        # Attributes are string key-value pairs used for server-side filtering.
        # Pub/Sub subscription filters evaluate attributes WITHOUT deserialising
        # the message body, making them far cheaper for fan-out / routing.
        platform = str(data.get("platform", "unknown"))
        sentiment_score = data.get("sentiment_score", 0.0)
        sentiment_bucket = (
            "positive" if sentiment_score > 0.1
            else "negative" if sentiment_score < -0.1
            else "neutral"
        )

        future = publisher.publish(
            topic_path,
            data=payload,
            # ── attributes ──────────────────────────────────────────────────
            platform=platform,
            sentiment=str(round(sentiment_score, 2)),
            sentiment_bucket=sentiment_bucket,
            language=str(data.get("language", "unknown")),
        )
        future.result()  # block until publish confirmed

        log.info(
            "Published post_id=%s  platform=%s  sentiment=%.2f → Pub/Sub",
            data.get("post_id"),
            platform,
            sentiment_score,
        )
    except Exception as exc:  # noqa: BLE001
        log.error("Failed to publish to Pub/Sub: %s", exc)
    finally:
        partition_context.update_checkpoint()


def main() -> None:
    publisher = make_publisher()
    topic_path = publisher.topic_path(GCP_PROJECT_ID, PUBSUB_TOPIC)
    log.info("Pub/Sub topic path: %s", topic_path)

    consumer = EventHubConsumerClient.from_connection_string(
        conn_str=ENRICHED_CONNECTION_STR,
        consumer_group=CONSUMER_GROUP_ENRICHED,
        eventhub_name=ENRICHED_HUB,
    )

    log.info(
        "Listening on enriched Event Hub '%s' (consumer group=%s) …",
        ENRICHED_HUB,
        CONSUMER_GROUP_ENRICHED,
    )

    with consumer:
        consumer.receive(
            on_event=lambda ctx, evt: on_event(ctx, evt, publisher, topic_path),
            starting_position="-1",
        )


if __name__ == "__main__":
    main()
