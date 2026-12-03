from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
import tomllib

DEFAULT_CONFIG = "config.toml"

@dataclass(slots=True)
class DatabaseConfig:
    data: str = "magog.db"

@dataclass(slots=True)
class CatalogConfig:
    source: str | None = None

@dataclass(slots=True)
class LibraryConfig:
    path: str | None = None


@dataclass(slots=True)
class Config:
    catalog: CatalogConfig
    library: LibraryConfig
    database: DatabaseConfig


def load_config(path: str | Path = DEFAULT_CONFIG) -> Config:
    with open(path, "rb") as fp:
        data = tomllib.load(fp)

    return Config(
        catalog  = CatalogConfig(source=data.get("catalog", {}).get("source")),
        library  = LibraryConfig(path=data.get("library", {}).get("path")),
        database = DatabaseConfig(data=data.get("database", {}).get("data", "magog.db"))
    )