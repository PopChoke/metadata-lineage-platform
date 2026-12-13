"""Orchestrate independent Kafka topic and ACL observations."""

import logging
from uuid import uuid4

from .acls import collect_acls
from .client import create_client
from .config import ConnectionConfig
from .models import CollectionResult, Error, Section, utc_now
from .topics import collect_topics

logger = logging.getLogger(__name__)
SCHEMA_VERSION = "1.0"


def classify_error(exc: Exception) -> Error:
    if isinstance(exc, TimeoutError):
        return Error("timeout")
    err = exc.args[0] if exc.args else None
    if not (callable(getattr(err, "code", None)) and callable(getattr(err, "name", None))):
        return Error("unexpected")
    name = err.name().upper()
    if "AUTHORIZATION" in name:
        category = "authorization"
    elif "AUTHENTICATION" in name:
        category = "authentication"
    elif "TIMED_OUT" in name or "TIMEOUT" in name:
        category = "timeout"
    elif any(token in name for token in ("TRANSPORT", "ALL_BROKERS_DOWN", "RESOLVE", "SSL")):
        category = "connection"
    else:
        category = "kafka"
    return Error(category, err.code())


def collect(config: ConnectionConfig, *, client=None) -> CollectionResult:
    from confluent_kafka import KafkaException

    collection_errors = (KafkaException, TimeoutError, OSError, RuntimeError, ValueError)
    started = utc_now()
    collection_id = str(uuid4())
    cluster_id = None
    try:
        if client is None:
            client = create_client(config)
    except collection_errors as exc:
        error = classify_error(exc)
        logger.error("client initialization failed: %s", error.category)
        failed = Section("failed", started, utc_now(), None, error)
        return CollectionResult(
            SCHEMA_VERSION, collection_id, config.cluster_name, None,
            started, utc_now(), "failed", failed, failed,
        )

    topic_start = utc_now()
    try:
        cluster_id, items = collect_topics(client, config.timeout)
        topics = Section("success", topic_start, utc_now(), items)
    except collection_errors as exc:
        topics = Section("failed", topic_start, utc_now(), None, classify_error(exc))

    acl_start = utc_now()
    try:
        items = collect_acls(client, config.timeout)
        acls = Section("success", acl_start, utc_now(), items)
    except collection_errors as exc:
        acls = Section("failed", acl_start, utc_now(), None, classify_error(exc))

    for name, section in (("topics", topics), ("acls", acls)):
        if section.error:
            logger.error("%s collection failed: %s code=%s", name, section.error.category, section.error.code)
        else:
            logger.info("%s collection succeeded: count=%d", name, len(section.items))

    successes = sum(section.status == "success" for section in (topics, acls))
    return CollectionResult(
        SCHEMA_VERSION, collection_id, config.cluster_name, cluster_id, started, utc_now(),
        ("failed", "partial", "success")[successes], topics, acls,
    )
