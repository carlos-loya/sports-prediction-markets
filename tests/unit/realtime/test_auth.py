"""Tests for WebSocket RSA authentication signing."""

from __future__ import annotations

import base64
import tempfile

from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from sports_pipeline.realtime.websocket.auth import load_private_key, signed_headers


def _generate_test_key() -> tuple[rsa.RSAPrivateKey, str]:
    """Generate a temporary RSA key pair and write PEM to a temp file."""
    private_key = rsa.generate_private_key(
        public_exponent=65537,
        key_size=2048,
    )
    pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )
    tmp = tempfile.NamedTemporaryFile(suffix=".pem", delete=False)
    tmp.write(pem)
    tmp.close()
    return private_key, tmp.name


class TestLoadPrivateKey:
    def test_loads_rsa_key(self):
        _, path = _generate_test_key()
        key = load_private_key(path)
        assert isinstance(key, rsa.RSAPrivateKey)

    def test_invalid_path_raises(self):
        import pytest

        with pytest.raises(FileNotFoundError):
            load_private_key("/nonexistent/key.pem")


class TestSignedHeaders:
    def test_signature_covers_timestamp_method_and_path(self):
        private_key, _ = _generate_test_key()
        headers = signed_headers(private_key, "key-id", "GET", "/trade-api/ws/v2", 1709136000000)

        assert headers["KALSHI-ACCESS-KEY"] == "key-id"
        assert headers["KALSHI-ACCESS-TIMESTAMP"] == "1709136000000"
        private_key.public_key().verify(  # raises if wrong
            base64.b64decode(headers["KALSHI-ACCESS-SIGNATURE"]),
            b"1709136000000GET/trade-api/ws/v2",
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
            hashes.SHA256(),
        )
