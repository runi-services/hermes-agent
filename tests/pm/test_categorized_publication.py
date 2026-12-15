"""Publish a bundled plugin override under its discovery key, not the leaf name."""
import json
from pathlib import Path

import pytest

from pm.plugin_inputs import StagedUpdate
from pm.publication import SelectionChanged, StagedPlugin
from tests.pm._fixtures import (
    client as client,  # noqa: PLC0414 -- re-export the pytest fixture
    isolated_python as isolated_python,  # noqa: PLC0414 -- required by client
)
from tests.pm.test_worker import _current_environment


@pytest.fixture
def override(tmp_path, monkeypatch):
    root = tmp_path / "home"
    home = root / "profiles" / "example"
    bundled = tmp_path / "bundled"
    target = home / "plugins" / "platforms" / "echo"
    target.parent.mkdir(parents=True)
    monkeypatch.setenv("HERMES_HOME", str(root))
    monkeypatch.setenv("HERMES_BUNDLED_PLUGINS", str(bundled))
    (home / "config.yaml").write_text("plugins:\n  enabled: [platforms/echo]\n")
    staged = tmp_path / "stage"
    for folder in (staged, bundled / "platforms" / "echo"):
        folder.mkdir(parents=True)
        (folder / "plugin.yaml").write_text("name: echo-platform\n")
    return {"staged": str(staged), "target": str(target), "target_digest": None,
            "old_metadata": {}, "new_metadata": {"platforms/echo": {"revision": "new"}}}


def test_worker_publishes_override(client, override, tmp_path, monkeypatch):
    _current_environment(tmp_path, monkeypatch, [])
    client.sync_venv(explicit=True, plugins=StagedUpdate(override))
    target = Path(override["target"])
    assert (target / "plugin.yaml").is_file()
    assert json.loads((target.parents[1] / ".install-metadata.json").read_text()) == override["new_metadata"]


@pytest.mark.parametrize("commit", [False, True])
def test_categorized_publication(override, tmp_path, commit):
    from hermes_cli.plugin_identity import registry_key
    from hermes_cli.runtime_state import finish_publication, recover_publication

    target = Path(override["target"])
    plugins = target.parent.parent
    metadata = plugins / ".install-metadata.json"
    flat = {"echo": {"revision": "flat"}}
    metadata.write_text(json.dumps(flat))
    plugin = StagedPlugin(override)
    assert plugin.active
    plugin.publish(tmp_path)
    assert registry_key(plugins, target) == "platforms/echo"
    assert json.loads(metadata.read_text()) == {**flat, **override["new_metadata"]}
    if commit:
        finish_publication(tmp_path)
        assert (target / "plugin.yaml").is_file()
    else:
        recover_publication(tmp_path)
        assert not target.exists()
        assert json.loads(metadata.read_text()) == flat


@pytest.mark.parametrize("location", ["home/profiles/example/plugins/more/platforms/echo",
                                      "home/profiles/example/plugins/platforms/../platforms/echo",
                                      "plugins/platforms/echo", "home/other/plugins/platforms/echo"])
def test_invalid_override_path(override, tmp_path, location):
    with pytest.raises(ValueError, match="paths"):
        StagedPlugin({**override, "target": str(tmp_path / location)})


def test_refuse_overlap(override):
    with pytest.raises(ValueError, match="overlap"):
        StagedPlugin({**override, "staged": str(Path(override["target"]) / "stage")})


def test_refuse_changed_name(override):
    (Path(override["staged"]) / "plugin.yaml").write_text("name: unrelated\n")
    with pytest.raises(ValueError, match="installed name"):
        StagedPlugin(override)


def test_no_override_inside_another_plugin(override):
    (Path(override["target"]).parent / "plugin.yaml").write_text("name: standalone\n")
    with pytest.raises(ValueError, match="paths"):
        StagedPlugin(override)


def test_no_leaf_metadata_fallback(override):
    with pytest.raises(ValueError, match="metadata record"):
        StagedPlugin({**override, "new_metadata": {"echo": {"revision": "wrong"}}})


def test_new_category(override, tmp_path):
    target = Path(override["target"])
    target.parent.rmdir()
    StagedPlugin(override).publish(tmp_path)
    assert (target / "plugin.yaml").is_file()


def test_update_rollback(override, tmp_path):
    from hermes_cli.runtime_state import recover_publication
    from pm.store import tree_digest

    target = Path(override["target"])
    target.mkdir()
    (target / "plugin.yaml").write_text("name: echo-platform\n")
    (target / "old").touch()
    StagedPlugin({**override, "target_digest": tree_digest(target)}).publish(tmp_path)
    assert not (target / "old").exists()
    recover_publication(tmp_path)
    assert (target / "old").is_file()


def test_refuse_replaced_category(override, tmp_path):
    plugin = StagedPlugin(override)
    category = plugin.target.parent
    other = category.with_name("other")
    category.rename(other)
    category.symlink_to(other, target_is_directory=True)
    with pytest.raises(ValueError, match="paths"):
        plugin.publish(tmp_path)
    assert not plugin.target.exists()


def test_refuse_changed_selection(override, tmp_path):
    plugin = StagedPlugin(override)
    (plugin.target.parents[2] / "config.yaml").write_text("plugins: {}\n")
    with pytest.raises(SelectionChanged):
        plugin.publish(tmp_path)
    assert not plugin.target.exists()


def test_refuse_late_install(override, tmp_path):
    plugin = StagedPlugin(override)
    plugin.target.mkdir()
    marker = plugin.target / "existing"
    marker.write_text("keep")
    with pytest.raises(ValueError, match="files changed"):
        plugin.publish(tmp_path)
    assert marker.read_text() == "keep"
