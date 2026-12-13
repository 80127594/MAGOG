from __future__ import annotations

import argparse
import atexit
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from sqlalchemy import create_engine, event
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session, sessionmaker

from config import load_config
from models import Base

_SESSION_FACTORIES: dict[Path, sessionmaker[Session]] = {}
_ENGINES: dict[Path, Engine] = {}


def _enable_sqlite_foreign_keys(dbapi_connection, connection_record) -> None:
    cursor = dbapi_connection.cursor()
    cursor.execute("PRAGMA foreign_keys = ON")
    cursor.close()


def _resolve_db_path(db_path: str | Path) -> Path:
    return Path(db_path).expanduser().resolve()


def create_sqlite_engine(db_path: str | Path) -> Engine:
    resolved = _resolve_db_path(db_path)
    engine = create_engine(f"sqlite:///{resolved}", future=True)
    event.listen(engine, "connect", _enable_sqlite_foreign_keys)
    return engine


def ensure_schema(engine: Engine) -> None:
    Base.metadata.create_all(engine)


def create_session_factory(engine: Engine) -> sessionmaker[Session]:
    return sessionmaker(
        bind=engine,
        autoflush=False,
        expire_on_commit=False,
        future=True
    )


def get_session_factory(db_path: str | Path) -> sessionmaker[Session]:
    resolved = _resolve_db_path(db_path)
    factory = _SESSION_FACTORIES.get(resolved)
    if factory is None:
        engine = create_sqlite_engine(resolved)
        ensure_schema(engine)
        factory = create_session_factory(engine)
        _ENGINES[resolved] = engine
        _SESSION_FACTORIES[resolved] = factory
    return factory


@contextmanager
def get_session(db_path: str | Path) -> Iterator[Session]:
    """
    Usage:
        with get_session(db_path) as session:
            ...
    """
    session = get_session_factory(db_path)()
    try:
        yield session
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def dispose_engines() -> None:
    for engine in _ENGINES.values():
        engine.dispose()
    _ENGINES.clear()
    _SESSION_FACTORIES.clear()
atexit.register(dispose_engines)

def init_database(db_path: str | Path) -> None:
    resolved = _resolve_db_path(db_path)
    if resolved.exists():
        raise FileExistsError(f"Database already exists: {resolved}")
    engine = create_sqlite_engine(resolved)
    try:
        ensure_schema(engine)
    finally:
        engine.dispose()


def main() -> int:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="verb", required=True)
    subparsers.add_parser("init", help="initialize database")
    args = parser.parse_args()

    try:
        cfg = load_config()
    except FileNotFoundError:
        print("Configuration file not found")
        return 1

    db_path = cfg.database.data
    if args.verb == "init":
        try:
            init_database(db_path)
            print(f"Created database: {db_path}")
            return 0
        except FileExistsError as exc:
            print(exc)
            return 1
    return 1


if __name__ == "__main__":
    raise SystemExit(main())