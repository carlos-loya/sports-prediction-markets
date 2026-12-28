"""Kalshi request signing (RSA keys), for the WebSocket handshake and read-only REST calls.

https://docs.kalshi.com/getting_started/api_keys (checked 2026-12-28): sign
timestamp_ms + method + path with RSA-PSS and SHA-256, salt length equal to the digest length.
Tested with generated keys only. It has never been run against Kalshi.
"""

from __future__ import annotations

import base64
import time
from pathlib import Path

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa


def load_private_key(key_path: str) -> rsa.RSAPrivateKey:
    """Load an RSA private key from a PEM file."""
    pem_data = Path(key_path).read_bytes()
    key = serialization.load_pem_private_key(pem_data, password=None)
    if not isinstance(key, rsa.RSAPrivateKey):
        raise TypeError(f"Expected RSA private key, got {type(key).__name__}")
    return key


def signed_headers(
    private_key: rsa.RSAPrivateKey,
    api_key_id: str,
    method: str,
    path: str,
    timestamp_ms: int | None = None,
) -> dict[str, str]:
    """The three KALSHI-ACCESS headers for one request."""
    timestamp = str(timestamp_ms if timestamp_ms is not None else int(time.time() * 1000))
    signature = private_key.sign(
        f"{timestamp}{method}{path}".encode(),
        padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
        hashes.SHA256(),
    )
    return {
        "KALSHI-ACCESS-KEY": api_key_id,
        "KALSHI-ACCESS-TIMESTAMP": timestamp,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(signature).decode("ascii"),
    }
