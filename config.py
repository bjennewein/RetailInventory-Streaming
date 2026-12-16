import os
from pathlib import Path

DEFAULT = Path.home() / "Downloads/ccloud-python-client/client.properties"


def read_config(path=None):
    source = Path(path or os.getenv("BANK_KAFKA_CONFIG") or DEFAULT).expanduser()
    settings = {}
    with source.open(encoding="utf-8") as lines:
        for number, raw in enumerate(lines, 1):
            line = raw.strip()
            if not line or line.startswith("#"):
                continue
            name, sep, value = line.partition("=")
            if not sep or not name.strip() or not value.strip():
                raise ValueError(f"Invalid property on line {number}")
            settings[name.strip()] = value.strip()
    if settings.get("security.protocol", "").upper() != "SASL_SSL":
        raise ValueError("SASL_SSL required")
    return {**settings, "allow.auto.create.topics": False,
            "enable.ssl.certificate.verification": True,
            "ssl.endpoint.identification.algorithm": "https"}
