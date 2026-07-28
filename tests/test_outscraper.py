from datetime import timezone
from review_knowledge_builder.providers.outscraper import _parse_datetime


def test_outscraper_dates_support_documented_payload():
    assert _parse_datetime("03/17/2021 17:08:18").year == 2021
    assert _parse_datetime(1616000898).tzinfo == timezone.utc
    assert _parse_datetime(None) is None
