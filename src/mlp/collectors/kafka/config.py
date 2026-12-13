"""Runtime Kafka connection configuration."""

from dataclasses import dataclass, field
import math


@dataclass(frozen=True)
class ConnectionConfig:
    cluster_name: str
    bootstrap_servers: str
    username: str
    password: str = field(repr=False)
    ca_location: str | None = None
    security_protocol: str = "SASL_SSL"
    sasl_mechanism: str = "PLAIN"
    timeout: float = 30.0

    def __post_init__(self):
        for name in ("cluster_name", "bootstrap_servers", "username", "password"):
            if not getattr(self, name).strip():
                raise ValueError(f"Missing {name}")
        if not math.isfinite(self.timeout) or not 1 <= self.timeout <= 300:
            raise ValueError("timeout must be between 1 and 300 seconds")
        if self.security_protocol != "SASL_SSL" or self.sasl_mechanism != "PLAIN":
            raise ValueError("V1 validates SASL_SSL / PLAIN only")
