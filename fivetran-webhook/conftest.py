"""
Pytest configuration for fivetran-webhook tests.

main.py creates its PublisherClient when it is imported, which needs GCP
credentials. This patches the client before main.py is imported so tests run
locally without credentials.
"""
import sys
from unittest import mock

mock_publisher = mock.MagicMock()
mock_publisher.topic_path.side_effect = (
    lambda project, topic_name: f"projects/{project}/topics/{topic_name}"
)

with mock.patch.dict(
    "os.environ",
    {"GOOGLE_CLOUD_PROJECT": "test-project", "FIVETRAN_SECRET": "test-secret"},
):
    with mock.patch(
        "google.cloud.pubsub_v1.PublisherClient", return_value=mock_publisher
    ):
        # Re-import with the mock even if a re-run tool kept main loaded.
        if "main" in sys.modules:
            del sys.modules["main"]
        import main
