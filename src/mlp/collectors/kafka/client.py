"""Construct the Kafka administration client."""

from .config import ConnectionConfig


def create_client(config: ConnectionConfig):
    from confluent_kafka.admin import AdminClient

    options = {
        "bootstrap.servers": config.bootstrap_servers,
        "security.protocol": config.security_protocol,
        "sasl.mechanism": config.sasl_mechanism,
        "sasl.username": config.username,
        "sasl.password": config.password,
        "socket.timeout.ms": int(config.timeout * 1000),
        "enable.ssl.certificate.verification": True,
        "ssl.endpoint.identification.algorithm": "https",
        "allow.auto.create.topics": False,
        "log_level": 0,
    }
    if config.ca_location:
        options["ssl.ca.location"] = config.ca_location
    return AdminClient(options)
