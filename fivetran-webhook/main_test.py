"""
Tests for the Fivetran webhook handler.

Every rejected request must return an error and publish nothing. One valid
signature proves the happy path still publishes.
"""

import hashlib
import hmac
import json
from unittest import mock

import pytest
from flask import Request

# main is imported by conftest.py with a mocked PublisherClient
import main

TEST_SECRET = "test-secret"  # set in conftest.py
SIGNATURE_HEADER = "X-Fivetran-Signature-256"


def sign(body: bytes, secret: str = TEST_SECRET) -> str:
    return hmac.new(secret.encode("utf-8"), body, hashlib.sha256).hexdigest()


def make_body() -> bytes:
    return json.dumps(
        {"event": "sync_end", "connector_id": "test_connector", "data": {}}
    ).encode("utf-8")


def make_request(body: bytes, headers: dict) -> mock.Mock:
    req = mock.Mock(spec=Request)
    req.get_data.return_value = body
    req.headers = headers
    return req


@pytest.fixture
def mock_publisher():
    with mock.patch.object(main, "publisher") as publisher:
        yield publisher


def test_valid_signature_publishes(mock_publisher):
    body = make_body()
    req = make_request(body, {SIGNATURE_HEADER: sign(body)})

    response = main.webhook_handler(req)

    assert response == ("Event received", 200)
    mock_publisher.publish.assert_called_once_with(main.topic_path, body)


def test_missing_signature_is_rejected(mock_publisher):
    response = main.webhook_handler(make_request(make_body(), {}))

    assert response[1] == 400
    mock_publisher.publish.assert_not_called()


def test_empty_signature_is_rejected(mock_publisher):
    response = main.webhook_handler(make_request(make_body(), {SIGNATURE_HEADER: ""}))

    assert response[1] == 400
    mock_publisher.publish.assert_not_called()


def test_signature_from_wrong_secret_is_rejected(mock_publisher):
    body = make_body()
    req = make_request(body, {SIGNATURE_HEADER: sign(body, "wrong-secret")})

    response = main.webhook_handler(req)

    assert response[1] == 403
    mock_publisher.publish.assert_not_called()


def test_signature_for_different_body_is_rejected(mock_publisher):
    """A real signature replayed with a changed body must not pass."""
    signed_body = make_body()
    tampered_body = signed_body.replace(b"sync_end", b"sync_start")
    req = make_request(tampered_body, {SIGNATURE_HEADER: sign(signed_body)})

    response = main.webhook_handler(req)

    assert response[1] == 403
    mock_publisher.publish.assert_not_called()


def test_garbage_signature_is_rejected(mock_publisher):
    req = make_request(make_body(), {SIGNATURE_HEADER: "not-a-hex-digest"})

    response = main.webhook_handler(req)

    assert response[1] == 403
    mock_publisher.publish.assert_not_called()


@pytest.mark.parametrize("secret", ["", "   ", "\n", None])
def test_missing_secret_rejects_every_request(mock_publisher, secret):
    """With FIVETRAN_SECRET unset, empty or only whitespace, even a request
    signed with that same key is rejected and nothing is published."""
    body = make_body()
    req = make_request(body, {SIGNATURE_HEADER: sign(body, secret or "")})

    with mock.patch.object(main, "fivetran_secret", secret):
        response = main.webhook_handler(req)

    assert response[1] == 403
    mock_publisher.publish.assert_not_called()


def test_non_ascii_signature_is_rejected(mock_publisher):
    """A signature hmac.compare_digest cannot compare is rejected, not a crash."""
    req = make_request(make_body(), {SIGNATURE_HEADER: "é" * 64})

    response = main.webhook_handler(req)

    assert response[1] == 403
    mock_publisher.publish.assert_not_called()
