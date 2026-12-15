"""Regression tests for xAI provider label disambiguation."""

from hermes_cli.models import provider_label
from hermes_cli.providers import get_label


def test_xai_oauth_provider_label_is_not_collapsed_to_api_key_label():
    """The model picker must distinguish xAI API-key and OAuth providers."""
    assert get_label("xai") == "xAI"
    assert get_label("xai-oauth") == "xAI Grok OAuth (SuperGrok / Premium+)"
    assert get_label("grok-oauth") == "xAI Grok OAuth (SuperGrok / Premium+)"


def test_xai_api_label_stays_canonical_when_catalog_name_drifts(monkeypatch):
    monkeypatch.setattr(
        "agent.models_dev.fetch_models_dev",
        lambda: {"xai": {"name": "SpaceXSI"}},
    )

    assert get_label("xai") == provider_label("xai") == "xAI"
