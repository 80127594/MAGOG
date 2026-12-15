from __future__ import annotations

import argparse
import csv
import sys
import json
import tarfile
import tempfile

from dataclasses import dataclass, field
from difflib import get_close_matches
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
import requests

from sqlalchemy import func, or_, select
from models import (
    CatalogMeta,
    CatalogBuild,
    CatalogBuildProduct,
    CatalogProduct,
    CatalogProductDlc
)
from sqlite_db import get_session
from table import print_table
from config import load_config


GOGDB_SITE = "http://www.gogdb.org/backups_v3/products"
GOGDB_FILELIST = "filelist.txt"


@dataclass(slots=True)
class CatalogIngestionState:
    known_products: set[int]
    known_builds: set[int]
    known_dlc_relationships: set[tuple[int, int]]
    known_build_products: set[tuple[int, int]]
    pending_products_by_id: dict[int, CatalogProduct] = field(
        default_factory=dict
    )
    pending_builds_by_id: dict[int, CatalogBuild] = field(
        default_factory=dict
    )
    pending_dlc_by_product: dict[int, set[tuple[int, int]]] = field(
        default_factory=dict
    )


def _load_ingestion_state(session) -> CatalogIngestionState:
    return CatalogIngestionState(
        known_products = set(session.scalars(select(CatalogProduct.id))),
        known_builds   = set(session.scalars(select(CatalogBuild.id))),
        known_dlc_relationships = {
            (row.base_id, row.dlc_id)
            for row in session.execute(
                select(
                    CatalogProductDlc.base_id,
                    CatalogProductDlc.dlc_id
                )
            )
        },
        known_build_products = {
            (row.build_id, row.product_id)
            for row in session.execute(
                select(
                    CatalogBuildProduct.build_id,
                    CatalogBuildProduct.product_id
                )
            )
        }
    )


def _decode_json(source) -> object:
    return json.load(source)


def _parse_last_updated(value: str) -> datetime:
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)

def _format_last_updated(value: str | None) -> str | None:
    if value is None:
        return None
    return datetime.fromisoformat(value.replace("Z", "+00:00")).date().isoformat()

def _format_date_published(value: str) -> str:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).strftime("%Y-%m-%d")


def show(session, product_id: int | str | None = None, csv_output: bool = False, build_id: int | None = None, show_dlc: bool = False) -> bool:

    if product_id is None:
        metadata = session.get(CatalogMeta, 1)
        if metadata is None:
            print("Catalog metadata unavailable", file=sys.stderr)
            return False

        product_counts = dict(session.execute(
            select(
                CatalogProduct.type,
                func.count()
            )
            .where(CatalogProduct.type.in_(("game", "dlc", "pack")))
            .group_by(CatalogProduct.type)
        ).all())
        build_count = session.scalar(select(func.count()).select_from(CatalogBuild))
        stats_rows: list[tuple[str, str, str | int]] = [
            ("products", product_type, product_counts.get(product_type, 0))
            for product_type in ("game", "dlc", "pack")
        ]
        stats_rows.extend(
            (
                ("builds",        "", build_count or 0),
                ("snapshot date", "", metadata.date),
            )
        )

        if csv_output:
            writer = csv.writer(sys.stdout)
            writer.writerow(("statistic", "type", "value"))
            writer.writerows(stats_rows)
        else:
            print_table(("statistic", "type", "value"), stats_rows)
        return True

    requested_product = product_id
    requested_is_slug = isinstance(product_id, str)
    if isinstance(product_id, str):
        try:
            numeric_id = int(product_id)
        except ValueError:
            numeric_id = None
        requested_is_slug = numeric_id is None

        if (numeric_id is not None and session.get(CatalogProduct, numeric_id) is not None):
            product_id = numeric_id
        else:
            slug_matches = session.execute(
                select(
                    CatalogProduct.id,
                    CatalogProduct.type,
                    CatalogProduct.last_updated,
                    CatalogProduct.title,
                )
                .where(CatalogProduct.slug == product_id)
                .order_by(CatalogProduct.id)
            )
            matches = slug_matches.all()
            if len(matches) > 1:
                print("Multiple products with matching slug; use product ID.", file=sys.stderr)
                headers = ("product_id", "type", "last_updated", "title")
                rows = [(row.id, row.type, row.last_updated, row.title) for row in matches]
                if csv_output:
                    writer = csv.writer(sys.stdout)
                    writer.writerow(headers)
                    writer.writerows(rows)
                else:
                    print_table(headers, rows)
                return False
            product_id = matches[0].id if matches else None

    if (product_id is None or session.get(CatalogProduct, product_id) is None):
        print(f"No catalog product matching '{requested_product}'", file=sys.stderr)
        if requested_is_slug:
            slugs = session.scalars(
                select(CatalogProduct.slug)
                .distinct()
                .order_by(CatalogProduct.slug)
            ).all()
            slugs_by_normalized = { slug.casefold(): slug for slug in slugs }
            MAX_SUGGESTIONS=5
            matches = get_close_matches(str(requested_product).casefold(), slugs_by_normalized, n=MAX_SUGGESTIONS)
            if matches:
                suggestions = ", ".join(slugs_by_normalized[match] for match in matches)
                print(f"Suggestions: {suggestions}", file=sys.stderr)
        return False

    product = (
        session.get(CatalogProduct, product_id)
        if product_id is not None else None
    )
    if product is not None and product.type not in ("game", "dlc"):
        print(f"Unsupported product type '{product.type}' for product {product_id}", file=sys.stderr)
        return False

    if show_dlc:
        if product is not None and product.type == "game":
            parent_ids = [product_id]
        elif product is not None and product.type == "dlc":
            parent_ids = session.scalars(
                select(CatalogProductDlc.base_id)
                .where(CatalogProductDlc.dlc_id == product_id)
            ).all()
        else:
            parent_ids = []
        related_product_ids = set(parent_ids)
        if parent_ids:
            related_product_ids.update(
                session.scalars(
                    select(CatalogProductDlc.dlc_id)
                    .where(CatalogProductDlc.base_id.in_(parent_ids))
                ).all()
            )
        related_product_rows = session.execute(
            select(
                CatalogProduct.id,
                CatalogProduct.type,
                CatalogProduct.slug
            )
            .where(CatalogProduct.id.in_(related_product_ids))
            .order_by(CatalogProduct.id)
        ).all()
        headers = ("product_id", "type", "slug")
        values = [
            (row.id, row.type, row.slug)
            for row in related_product_rows
        ]
        if csv_output:
            writer = csv.writer(sys.stdout)
            writer.writerow(headers)
            writer.writerows(values)
        else:
            print_table(headers, values)
        return True

    if product is not None and product.type == "dlc":
        stmt = (
            select(
                CatalogBuild.id,
                CatalogBuild.date_published,
                CatalogBuild.version.label("version_name"),
                CatalogBuildProduct.component_name
            )
            .join(
                CatalogBuildProduct,
                CatalogBuildProduct.build_id == CatalogBuild.id
            )
            .where(
                CatalogBuildProduct.product_id == product_id,
                CatalogBuild.generation == 2,
                CatalogBuild.os == "windows"
            )
            .order_by(CatalogBuild.date_published.desc())
        )
        if build_id is not None:
            stmt = stmt.where(CatalogBuild.id == build_id)

        rows = session.execute(stmt).all()
        headers = ("build_id", "date_published", "version_name", "component_name")
        values = [
            (
                row.id,
                _format_date_published(row.date_published),
                row.version_name,
                row.component_name
            )
            for row in rows
        ]
        if csv_output:
            writer = csv.writer(sys.stdout)
            writer.writerow(headers)
            writer.writerows(values)
        else:
            print_table(headers, values)
        return True

    if build_id is not None:
        component_rows = session.execute(
            select(
                CatalogBuild.id,
                CatalogBuildProduct.product_id,
                CatalogProduct.type,
                CatalogBuildProduct.component_name
            )
            .join(
                CatalogBuildProduct,
                CatalogBuildProduct.build_id == CatalogBuild.id
            )
            .outerjoin(
                CatalogProduct,
                CatalogProduct.id == CatalogBuildProduct.product_id
            )
            .where(
                CatalogBuild.id == build_id,
                CatalogBuild.product_id == product_id
            )
            .order_by(CatalogBuildProduct.product_id)
        ).all()
        component_headers = ("build_id", "product_id", "product_type","component_name")
        component_values = [
            (
                row.id,
                row.product_id,
                row.type,
                row.component_name
            )
            for row in component_rows
        ]

        if csv_output:
            writer = csv.writer(sys.stdout)
            writer.writerow(component_headers)
            writer.writerows(component_values)
        else:
            print_table(component_headers, component_values)
        return True

    component_count = (
        select(func.count())
        .select_from(CatalogBuildProduct)
        .where(
            CatalogBuildProduct.build_id == CatalogBuild.id
        ).scalar_subquery()
    )
    stmt = (
        select(
            CatalogBuild.product_id,
            CatalogBuild.id,
            CatalogBuild.date_published,
            component_count.label("components"),
            CatalogBuild.version.label("version_name")
        )
        .where(
            CatalogBuild.product_id == product_id,
            CatalogBuild.generation == 2,
            CatalogBuild.os == "windows"
        )
        .order_by(CatalogBuild.date_published.desc())
    )

    rows = session.execute(stmt).all()
    headers = ("product_id", "build_id", "date_published", "components", "version_name")

    if csv_output:
        writer = csv.writer(sys.stdout)
        writer.writerow(headers)
        for row in rows:
            writer.writerow(
                (
                    row.product_id,
                    row.id,
                    _format_date_published(row.date_published),
                    row.components,
                    row.version_name
                )
            )
        return True

    print_table(
        headers,
        [
            (
                row.product_id,
                row.id,
                _format_date_published(row.date_published),
                row.components,
                row.version_name
            )
            for row in rows
        ],
    )
    return True


def search(session, query: str, product_types: tuple[str, ...] = ()) -> None:

    search_pattern = query.replace("\\", "\\\\").replace("_", "\\_")
    stmt = (
        select(
            CatalogProduct.id,
            CatalogProduct.type,
            CatalogProduct.slug,
            CatalogProduct.title
        )
        .where(
            or_(
                CatalogProduct.slug.ilike(search_pattern, escape="\\"),
                CatalogProduct.title.ilike(search_pattern, escape="\\")
            )
        )
        .order_by(CatalogProduct.id)
    )
    if product_types:
        stmt = stmt.where(CatalogProduct.type.in_(product_types))

    rows = session.execute(stmt).all()
    if not rows:
        enabled_types = product_types or ("game", "dlc", "pack")
        print(f"0 products matching '{query}' of type {{{', '.join(enabled_types)}}}", file=sys.stderr)
        return

    print_table(
        ("product_id", "type", "slug", "title"),
        [(row.id, row.type, row.slug, row.title) for row in rows]
    )


def _ingest_archive(session, archive_path: str) -> None:
    state = _load_ingestion_state(session)
    _ingest_archive_documents(session, archive_path, state)


def _ingest_archive_documents(session, archive_path: str, state: CatalogIngestionState) -> None:
    imported = 0
    build_components = 0
    latest_update: tuple[datetime, str] | None = None

    with tarfile.open(archive_path, mode="r:xz") as archive:
        for member in archive:
            if not member.isfile():
                continue
            filename = Path(member.name).name

            # targeting only (product id)/product.json and (product id)/builds/(\d{17}).json
            if filename.startswith("price") or filename == "changes.json":
                continue
            if Path(member.name).suffix.lower() != ".json":
                continue

            extracted = archive.extractfile(member)
            if extracted is None:
                continue

            document = _decode_json(extracted)
            document_type = _classify_json_document(document)

            if (document_type == "build_inventory" and isinstance(document, dict)):
                build_components += ingest_build(session, document, state)
                continue
            if (document_type != "product_sheet" or not isinstance(document, dict)):
                continue
 
            last_updated = document.get("last_updated")
            if last_updated is not None:
                updated_at = _parse_last_updated(last_updated)
                if (latest_update is None or updated_at > latest_update[0]):
                    latest_update = (updated_at, last_updated)
            if _ingest_product(session, document, state):
                imported += 1

    if latest_update is not None:
        latest_date, latest_value = latest_update
        metadata = session.get(CatalogMeta, 1)

        if metadata is None:
            session.add(CatalogMeta(id=1, date=latest_value))
        elif latest_date > _parse_last_updated(metadata.date):
            metadata.date = latest_value
    # session.flush()
    # session.commit()
    print(f"Products imported: {imported}")
    print(f"Build components imported: {build_components}")

def update(session, source: str) -> None:
    """
    Ingest catalog data from:
    - single product sheet or build inventory JSON
    - tar.xz archive containing catalog JSON documents
    """
    # special handling
    if source.casefold() == "gogdb:latest":
        filelist_url = f"{GOGDB_SITE}/{GOGDB_FILELIST}"
        with requests.get(filelist_url) as response:
            response.raise_for_status()
            latest = next((line.strip() for line in reversed(response.text.splitlines()) if line.strip()), None)

        if latest is None:
            raise ValueError(f"No snapshots listed at {filelist_url}")
        source = f"{GOGDB_SITE}/{latest.lstrip('/')}"

    if source.startswith(("http://", "https://")):
        suffix = "".join(Path(urlsplit(source).path).suffixes)
        with tempfile.NamedTemporaryFile(prefix="magog-", suffix=suffix, delete=False) as temporary_file:
            temporary_path = Path(temporary_file.name)
        try:
            print(f"Downloading snapshot from {source} to {temporary_path}")
            with requests.get(source, stream=True) as response:
                response.raise_for_status()
                with temporary_path.open("wb") as downloaded:
                    for chunk in response.iter_content(chunk_size=64 * 1024):
                        if chunk:
                            downloaded.write(chunk)
            print(f"Ingesting catalog from {temporary_path}")
            update(session, str(temporary_path))
        finally:
            temporary_path.unlink(missing_ok=True)
        return

    imported = 0
    # single document ingestion for testing/debug, eliminate later
    if source.endswith(".json"):
        document = _load_json(source)
        document_type = _classify_json_document(document)
        if document_type == "product_sheet":
            state = _load_ingestion_state(session)
            if _ingest_product(session, document, state):
                imported += 1
            print(f"Products imported: {imported}")
        elif document_type == "build_inventory":
            state = _load_ingestion_state(session)
            build_components = ingest_build(session, document, state)
            print(f"Build components imported: {build_components}")
            session.commit()
            return
        else:
            raise ValueError(f"Unrecognized catalog JSON shape: {source}")
    elif source.endswith(".tar.xz"):
        _ingest_archive(session,source)
    else:
        raise ValueError(f"Unsupported catalog source: {source}")
    session.commit()


def _load_json(source: str) -> dict:
    if source.startswith(("http://", "https://")):
        response = requests.get(source)
        response.raise_for_status()
        return response.json()

    with open(source, "r", encoding="utf-8") as fp:
        return json.load(fp)


def _classify_json_document(document: object) -> str | None:
    if not isinstance(document, dict):
        return None

    if (document.get("type") in ("game", "dlc", "pack") and all(key in document for key in ("id", "slug", "title"))):
        return "product_sheet"

    if all(key in document for key in ("baseProductId", "buildId", "depots", "products")):
        return "build_inventory"

    return None


def _ingest_product(session, product_data: dict, state: CatalogIngestionState) -> bool:

    if product_data.get("type") not in ("game", "dlc", "pack"):
        return False
    # if product_data.get("store_date") is None:
    #     return False
    if product_data.get("store_state") == "coming-soon":
        return False
    if product_data['type'] == 'game' and len(product_data.get("builds", [])) == 0 and len(product_data.get("dl_installer", [])) == 0:
        return False
    if product_data['type'] == 'pack' and product_data.get('access') == 0 and len(product_data.get("dl_installer", [])) == 0:
        return False
    product = _upsert_product(session, product_data, state)
    for build in product_data.get("builds", []):
        _upsert_build(session, build, state)
    relationships = _product_dlc_relationships(product_data)
    _upsert_product_dlc_relationships(session, relationships, state)
    _resolve_pending_dlc_relationships(session, product.id, state)
    return True


def ingest_build(session, build_inventory: dict, state: CatalogIngestionState) -> int:
    build_id = int(build_inventory["buildId"])
    imported = 0
    components = {}
    for component in build_inventory["products"]:
        product_id = int(component["productId"])
        components[product_id] = component["name"]

    for product_id, component_name in components.items():
        key = (build_id, product_id)
        if key not in state.known_build_products:
            session.add(
                CatalogBuildProduct(build_id=build_id, product_id=product_id, component_name=component_name)
            )
            state.known_build_products.add(key)
            imported += 1

    # session.flush()
    return imported


def _upsert_product_dlc_relationships(session, relationships: set[tuple[int, int]], state: CatalogIngestionState) -> None:
    for relationship in relationships - state.known_dlc_relationships:
        missing_product_ids = {
            product_id
            for product_id in relationship
            if product_id not in state.known_products
        }
        if not missing_product_ids:
            base_id, dlc_id = relationship
            session.add(
                CatalogProductDlc(base_id=base_id, dlc_id=dlc_id)
            )
            state.known_dlc_relationships.add(relationship)
            continue

        for product_id in missing_product_ids:
            state.pending_dlc_by_product.setdefault(
                product_id,
                set(),
            ).add(relationship)


def _resolve_pending_dlc_relationships(session, product_id: int, state: CatalogIngestionState) -> None:
    for relationship in state.pending_dlc_by_product.pop(product_id, set()):
        base_id, dlc_id = relationship
        if (base_id not in state.known_products or dlc_id not in state.known_products):
            continue

        for missing_id in (base_id, dlc_id):
            pending_for_product = state.pending_dlc_by_product.get(missing_id)
            if pending_for_product is not None:
                pending_for_product.discard(relationship)
                if not pending_for_product:
                    state.pending_dlc_by_product.pop(missing_id)

        if relationship not in state.known_dlc_relationships:
            session.add(
                CatalogProductDlc(base_id=base_id, dlc_id=dlc_id)
            )
            state.known_dlc_relationships.add(relationship)


def _product_dlc_relationships(product_data: dict) -> set[tuple[int, int]]:
    product_id = int(product_data["id"])
    product_type = product_data["type"]

    if product_type == "dlc":
        return {(int(base_id), product_id) for base_id in product_data.get("requires", [])}
    elif product_type == "game":
        return { (product_id, int(dlc_id)) for dlc_id in product_data.get("required_by", []) }
    return set()

def _upsert_product(session, product_data: dict, state: CatalogIngestionState) -> CatalogProduct:
    product_id = int(product_data["id"])
    last_updated = _format_last_updated(product_data.get("last_updated"))
    product = state.pending_products_by_id.get(product_id)
    if product is None and product_id in state.known_products:
        product = session.get(CatalogProduct, product_id)

    if product is None:
        product = CatalogProduct(
            id=product_id,
            type=product_data["type"],
            slug=product_data["slug"],
            title=product_data["title"],
            global_date=product_data.get("global_date"),
            last_updated=last_updated,
            age_rating=product_data.get("age_rating"),
            access=product_data.get("access")
        )
        session.add(product)
        state.pending_products_by_id[product_id] = product
    else:
        product.type = product_data["type"]
        product.slug = product_data["slug"]
        product.title = product_data["title"]
        product.global_date = product_data.get("global_date")
        product.last_updated = last_updated
        product.age_rating = product_data.get("age_rating")
        product.access = product_data.get("access")

    state.known_products.add(product_id)
    return product


def _upsert_build(session, build_data: dict, state: CatalogIngestionState) -> CatalogBuild:
    build_id = int(build_data["id"])
    build = state.pending_builds_by_id.get(build_id)
    if build is None and build_id in state.known_builds:
        build = session.get(CatalogBuild, build_id)

    if build is None:
        build = CatalogBuild(
            id=build_id,
            product_id=build_data["product_id"],
            date_published=build_data["date_published"],
            generation=build_data["generation"],
            version=build_data.get("version"),
            legacy_build_id=build_data.get("legacy_build_id"),
            os=build_data.get("os")
        )
        session.add(build)
        state.pending_builds_by_id[build_id] = build
    else:
        build.product_id = build_data["product_id"]
        build.date_published = build_data["date_published"]
        build.generation = build_data["generation"]
        build.version = build_data.get("version")
        build.legacy_build_id = build_data.get("legacy_build_id")
        build.os = build_data.get("os")

    state.known_builds.add(build_id)
    return build


def main(argv: list[str] | None = None, *, prog: str | None = None) -> int:
    parser = argparse.ArgumentParser(prog=prog)
    parser.add_argument("--csv", action="store_true", help="output statistics as CSV")
    subparsers = parser.add_subparsers(dest="verb")
###
    update_parser = subparsers.add_parser("update", help="update catalog from source")
    update_parser.add_argument("--source", help="override catalog source from config")
###
    search_parser = subparsers.add_parser("search", help="search catalog products")
    search_parser.add_argument("query", help="search pattern forslug and title")
    search_parser.add_argument("--game", action="store_true")
    search_parser.add_argument("--dlc", action="store_true")
    search_parser.add_argument("--pack", action="store_true")
###
    show_parser = subparsers.add_parser("show", help="show builds for a product")
    show_parser.add_argument("product_id", help="catalog product ID or slug")
    show_parser.add_argument("build_id", nargs="?", type=int,help="show the components in this build")
    show_parser.add_argument("--csv", action="store_true", help="output CSV")
    show_parser.add_argument("--dlc", action="store_true", help="list DLC belonging to this product or its parent")

    args = parser.parse_args(argv)

    try:
        cfg = load_config()
    except FileNotFoundError:
        print("Configuration file not found")
        return 1

    if args.verb is None:
        with get_session(cfg.database.data) as session:
            success = show(session=session, csv_output=args.csv)
        return 0 if success else 1

    if args.verb == "search":
        product_types = tuple(
            product_type
            for product_type in ("game", "dlc", "pack")
            if getattr(args, product_type)
        )
        with get_session(cfg.database.data) as session:
            search(session=session, query=args.query, product_types=product_types)
        return 0

    if args.verb == "show":
        with get_session(cfg.database.data) as session:
            success = show(session=session, product_id=args.product_id, csv_output=args.csv, build_id=args.build_id, show_dlc=args.dlc)
        return 0 if success else 1

    if args.verb == "update":
        source = args.source or cfg.catalog.source
        if not source:
            print("Missing catalog source (config or --source)")
            return 1
        with get_session(cfg.database.data) as session:
            update(session=session, source=source)
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())