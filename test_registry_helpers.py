"""Synthetic labels for unit tests, never imported by the application."""
from pathlib import Path
from unittest.mock import patch

REGISTRY=Path(__file__).with_name('fixtures')/'test-registry'

def fixture_registry(test):
    p=patch.dict('os.environ',{'ARES_CEX_LABELS_FILE':str(REGISTRY/'exchange.json'),
                               'ARES_SERVICE_LABELS_FILE':str(REGISTRY/'service.json')})
    p.start();test.addCleanup(p.stop)
