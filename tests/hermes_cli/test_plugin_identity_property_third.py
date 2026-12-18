"""Parallel partition of the plugin reader property; see test_plugin_identity_property."""

import pytest

from tests.hermes_cli.test_plugin_identity_property import _check_plugin, _plugins


@pytest.fixture(scope="module")
def _bundled_manifest_cache():
    return {}


@pytest.mark.platforms("posix")  # a mode-000 folder is unreadable only on POSIX
@pytest.mark.parametrize("plugin", _plugins()[2::3])
def test_every_plugin_list_reader_gives_the_loaders_verdict(
    tmp_path, monkeypatch, plugin, _bundled_manifest_cache,
):
    _check_plugin(tmp_path, monkeypatch, plugin, _bundled_manifest_cache)
