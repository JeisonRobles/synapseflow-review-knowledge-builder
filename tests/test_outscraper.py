from datetime import timezone
from review_knowledge_builder.providers.outscraper import (
    _matches_expected_category, _parse_datetime)


def test_outscraper_dates_support_documented_payload():
    assert _parse_datetime("03/17/2021 17:08:18").year == 2021
    assert _parse_datetime(1616000898).tzinfo == timezone.utc
    assert _parse_datetime(None) is None


def test_outscraper_rejects_incompatible_place_category():
    assert _matches_expected_category("pharmacy", {
        "type": "Farmacia", "category": "Farmacia"})
    assert not _matches_expected_category("pharmacy", {
        "type": "Universidad", "category": "Universidad"})
    assert _matches_expected_category("hardware_store", {
        "type": "Ferretería", "category": "Ferretería"})
    assert _matches_expected_category("CAFETERIA", {
        "type": "Cafetería", "category": "Cafetería"})
    assert _matches_expected_category("SODA", {
        "type": "Restaurante", "category": "Restaurante"})
