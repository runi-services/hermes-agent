"""What a venv sync or currency probe should take as its plugin members.

Each request names exactly one source, so conflicting member inputs cannot be
expressed. Stdlib only: the client, the worker and the engine all import it.
"""
from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Members:
    """Build exactly these members and skip config discovery.

    A mapping keys each member's installed identity to the tree that supplies it."""
    dirs: Sequence[Path] | Mapping[Path, Path]


@dataclass(frozen=True)
class Candidates:
    """Discover the enabled members and add these candidate directories."""
    dirs: Sequence[Path]


@dataclass(frozen=True)
class Selection:
    """Publish a proposed plugin enablement with the members it implies."""
    data: Mapping


@dataclass(frozen=True)
class StagedUpdate:
    """Publish a staged plugin tree over its install."""
    data: Mapping


PluginInput = Members | Candidates | Selection | StagedUpdate


def publication_root(target: Path, home: Path) -> Path:
    """The plugins directory owning a publication and its recovery journal's metadata."""
    from pm.filesystem import is_junction

    error = "plugin publication paths escape their home"
    if not target.resolve().is_relative_to(home.resolve()) or target.is_symlink() or ".." in target.parts:
        raise ValueError(error)
    if target.parent.name == "plugins":
        return target.parent

    # Discovery descends exactly one level into a manifest-less category. Never
    # follow an alias into another category or profile, even within the home.
    root = target.parent.parent
    if root.name != "plugins" or not root.is_relative_to(home):
        raise ValueError(error)
    relative = root.parent.relative_to(home).parts
    if relative and (len(relative) != 2 or relative[0] != "profiles"):
        raise ValueError(error)
    paths = (target, *target.parents[:len(relative) + 2], root / ".install-metadata.json")
    if any(path.is_symlink() or is_junction(path) for path in paths):
        raise ValueError(error)
    if any((target.parent / name).exists() for name in ("plugin.yaml", "plugin.yml", "plugin.json")):
        raise ValueError(error)
    return root


def encode(plugins: PluginInput | None) -> dict | None:
    """JSON form for the worker request; paths become absolute strings."""
    if plugins is None:
        return None
    if isinstance(plugins, Members):
        if isinstance(plugins.dirs, Mapping):
            return {"kind": "members", "sources": [[str(Path(key).absolute()), str(Path(source).absolute())]
                                                    for key, source in plugins.dirs.items()]}
        return {"kind": "members", "paths": [str(Path(path).absolute()) for path in plugins.dirs]}
    if isinstance(plugins, Candidates):
        return {"kind": "candidates", "paths": [str(Path(path).absolute()) for path in plugins.dirs]}
    kind = "selection" if isinstance(plugins, Selection) else "staged"
    return {"kind": kind, "data": dict(plugins.data)}


def decode(value: dict | None) -> PluginInput | None:
    if value is None:
        return None
    kind = value["kind"]
    if kind == "members":
        if "sources" in value:
            return Members({Path(identity): Path(source) for identity, source in value["sources"]})
        return Members([Path(path) for path in value["paths"]])
    if kind == "candidates":
        return Candidates([Path(path) for path in value["paths"]])
    if kind == "selection":
        return Selection(value["data"])
    if kind == "staged":
        return StagedUpdate(value["data"])
    raise ValueError(f"unknown plugin input kind: {kind!r}")
