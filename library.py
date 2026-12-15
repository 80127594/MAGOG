from __future__ import annotations

import csv
import argparse
import sys
import re
import subprocess

from pathlib import Path
from typing import Any, cast
from datetime import datetime
from difflib import get_close_matches
from sqlalchemy import and_, delete, func, select
from config import load_config
from sqlite_db import get_session
from table import print_table

from models import (
    CatalogBuild,
    CatalogBuildProduct,
    CatalogProduct,
    CatalogProductDlc,
    LibraryFile,
    LibraryLink
)

def _parse_iso8601(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))

def _backup_value(backup_count: int, filename: str | None) -> str:
    if backup_count == 0:
        return ""
    if backup_count == 1:
        if filename is None:
            raise ValueError("expected filename")
        return filename
    return "<MULTIPLE>"

def _print_no_library_product(session, product: int | str, *, suggest: bool) -> None:
    print(f"No library product matching '{product}'", file=sys.stderr)
    if not suggest:
        return

    slugs = session.scalars(
        select(CatalogProduct.slug)
        .join(
            LibraryFile,
            LibraryFile.product_id == CatalogProduct.id
        )
        .distinct()
        .order_by(CatalogProduct.slug)
    ).all()
    slugs_by_normalized = {slug.casefold(): slug for slug in slugs}
    matches = get_close_matches(str(product).casefold(), slugs_by_normalized, n=5)
    if matches:
        suggestions = ", ".join(slugs_by_normalized[match] for match in matches)
        print(f"Suggestions: {suggestions}", file=sys.stderr)


def _print_no_library_builds(product: int | str) -> None:
    print(f"No library builds matching product '{product}'", file=sys.stderr)

def _show_stats(session, csv_output: bool = False) -> None:
    counts = session.execute(
        select(
            CatalogProduct.type,
            func.count(LibraryFile.id),
            func.count(func.distinct(LibraryFile.product_id))
        )
        .select_from(LibraryFile)
        .join(
            CatalogProduct,
            CatalogProduct.id == LibraryFile.product_id
        )
        .where(CatalogProduct.type.in_(("game", "dlc", "pack")))
        .group_by(CatalogProduct.type)
    ).all()
    counts_by_type = {
        product_type: (file_count, product_count)
        for product_type, file_count, product_count in counts
    }
    rows: list[tuple[str, str, int]] = []
    for product_type in ("game", "dlc"): #packs dont have file
        file_count, product_count = counts_by_type.get(product_type, (0, 0))
        rows.extend(
            (
                ("files", product_type, file_count),
                ("products", product_type, product_count)
            )
        )

    build_count = session.scalar(
        select(func.count(func.distinct(LibraryFile.build_id)))
    )
    rows.append(("builds", "", build_count or 0))
    headers = ("statistic", "type", "value")

    if csv_output:
        writer = csv.writer(sys.stdout)
        writer.writerow(headers)
        writer.writerows(rows)
    else:
        print_table(headers, rows)



def _show_staleness(session, min_days: int = 0, csv_output: bool = False, all_builds: bool = False) -> None:
    products = session.execute(
        select(cast(Any, LibraryFile.product_id)).distinct()
    ).scalars()

    rows = []

    for product_id in products:

        local_stmt = (
            select(
                CatalogBuild.date_published,
                CatalogBuild.version.label("local_version")
            )
            .join(
                LibraryLink,
                LibraryLink.build_id == CatalogBuild.id
            )
            .join(
                LibraryFile,
                LibraryFile.id == LibraryLink.file_id
            )
            .where(LibraryFile.product_id == product_id)
            .order_by(CatalogBuild.date_published.desc())
            .limit(1)
        )

        local_build = session.execute(
            local_stmt
        ).one_or_none()

        if local_build is None:
            continue

        catalog_stmt = (
            select(
                CatalogBuild.date_published,
                CatalogBuild.version.label("catalog_version")
            )
            .where(
                CatalogBuild.product_id == product_id,
                CatalogBuild.os == "windows"
            )
            .order_by(CatalogBuild.date_published.desc())
            .limit(1)
        )
        catalog_build = session.execute(catalog_stmt).one_or_none()
        if catalog_build is None:
            continue

        product = session.get(CatalogProduct, product_id)
        local_dt = _parse_iso8601(local_build.date_published)
        catalog_dt = _parse_iso8601(catalog_build.date_published)
        delta_days = (catalog_dt.date() - local_dt.date()).days
        if delta_days <= min_days and not all_builds:
            continue

        rows.append(
            (
                product_id,
                product.slug,
                local_dt.strftime("%Y-%m-%d"),
                catalog_dt.strftime("%Y-%m-%d"),
                delta_days,
                local_build.local_version,
                catalog_build.catalog_version
            )
        )
    rows.sort(key=lambda row: row[4], reverse=True)

    headers = ("product_id", "slug", "local_date", "catalog_date", "delta_days", "local_version", "catalog_version")
    if csv_output:
        writer = csv.writer(sys.stdout)
        writer.writerow(headers)
        for row in rows:
            writer.writerow(row)
        return

    if len(rows) == 0:
        print(f"No product IDs in library at least {min_days} days stale", file = sys.stderr)
        return
    print_table(headers, rows)

def show(session, product_id: int | str | None = None, csv_output: bool = False, min_days: int = 0, all_builds: bool = False, build_id: int | None = None) -> bool:
    if product_id is None:
        _show_staleness(session, min_days=min_days, csv_output=csv_output, all_builds=all_builds)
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
                .join(
                    LibraryFile,
                    LibraryFile.product_id == CatalogProduct.id,
                )
                .where(CatalogProduct.slug == product_id)
                .distinct()
                .order_by(CatalogProduct.id)
            )
            matches = slug_matches.all()
            if len(matches) > 1:
                print("Multiple products match slug; use product ID.", file=sys.stderr)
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

    if product_id is None:
        _print_no_library_product(session, requested_product, suggest=requested_is_slug)
        return False

    product = (
        session.get(CatalogProduct, product_id)
        if product_id is not None
        else None
    )
    if product is not None and product.type not in ("game", "dlc"):
        print(f"Unsupported product type '{product.type}' for product {product_id}", file=sys.stderr)
        return False

    if build_id is not None:
        if product is not None and product.type == "dlc":
            parents = session.execute(
                select(CatalogProduct.id, CatalogProduct.slug)
                .join(
                    CatalogProductDlc,
                    CatalogProductDlc.base_id == CatalogProduct.id,
                )
                .where(CatalogProductDlc.dlc_id == product_id)
                .order_by(CatalogProduct.id)
            ).all()
            if len(parents) == 1:
                parent = parents[0]
                print(f"Product {product_id} is DLC; inspect parent product ({parent.id}, {parent.slug}) instead.")
            elif parents:
                parent_list = ", ".join(f"({parent.id}, {parent.slug})" for parent in parents)
                print(f"Product {product_id} is DLC; inspect {parent_list} instead.")
            else:
                print(f"Product {product_id} is DLC, but no parent (CATALOG ERROR?)")
            return True

        component_rows = session.execute(
            select(
                CatalogBuild.id,
                CatalogBuildProduct.product_id,
                CatalogProduct.type,
                func.count(LibraryFile.id).label("backup_count"),
                func.min(LibraryFile.filename).label("filename")
            )
            .join(
                CatalogBuildProduct,
                CatalogBuildProduct.build_id == CatalogBuild.id
            )
            .outerjoin(
                CatalogProduct,
                CatalogProduct.id == CatalogBuildProduct.product_id
            )
            .outerjoin(
                LibraryFile,
                and_(
                    LibraryFile.build_id == CatalogBuild.id,
                    LibraryFile.product_id == CatalogBuildProduct.product_id
                )
            )
            .where(
                CatalogBuild.id == build_id,
                CatalogBuild.product_id == product_id
            )
            .group_by(
                CatalogBuild.id,
                CatalogBuildProduct.product_id,
                CatalogProduct.type
            )
            .order_by(CatalogBuildProduct.product_id)
        ).all()
        headers = ("build_id", "product_id", "product_type", "backup")
        values = []
        for row in component_rows:
            if row.backup_count == 0 and not all_builds:
                continue
            values.append(
                (
                    row.id,
                    row.product_id,
                    row.type,
                    _backup_value(row.backup_count, row.filename)
                )
            )

        if not values:
            _print_no_library_builds(requested_product)
            return False

        if csv_output:
            writer = csv.writer(sys.stdout)
            writer.writerow(headers)
            writer.writerows(values)
        else:
            print_table(headers, values)
        return True

    if product is not None and product.type == "dlc":
        dlc_rows = session.execute(
            select(
                CatalogBuild.id,
                CatalogBuild.date_published,
                CatalogBuild.version.label("version_name"),
                func.count(LibraryFile.id).label("backup_count"),
                func.min(LibraryFile.filename).label("filename")
            )
            .join(
                CatalogBuildProduct,
                CatalogBuildProduct.build_id == CatalogBuild.id,
            )
            .outerjoin(
                LibraryFile,
                and_(
                    LibraryFile.build_id == CatalogBuild.id,
                    LibraryFile.product_id == product_id
                )
            )
            .where(
                CatalogBuildProduct.product_id == product_id,
                CatalogBuild.generation == 2,
                CatalogBuild.os == "windows"
            )
            .group_by(
                CatalogBuild.id,
                CatalogBuild.date_published,
                CatalogBuild.version
            )
            .order_by(CatalogBuild.date_published.desc(), CatalogBuild.id.desc())
        ).all()
        headers = ("build_id", "date_published", "version_name", "backup")
        values = []
        for row in dlc_rows:
            if row.backup_count == 0 and not all_builds:
                continue
            values.append(
                (
                    row.id,
                    _parse_iso8601(row.date_published).strftime("%Y-%m-%d"),
                    row.version_name,
                    _backup_value(row.backup_count, row.filename)
                )
            )

        if not values:
            _print_no_library_builds(requested_product)
            return False

        if csv_output:
            writer = csv.writer(sys.stdout)
            writer.writerow(headers)
            writer.writerows(values)
        else:
            print_table(headers, values)
        return True

    component_count = (
        select(func.count())
        .select_from(CatalogBuildProduct)
        .where(CatalogBuildProduct.build_id == CatalogBuild.id)
        .scalar_subquery()
    )
    has_library_file = (
        select(LibraryFile.id)
        .where(
            LibraryFile.build_id == CatalogBuildProduct.build_id,
            LibraryFile.product_id == CatalogBuildProduct.product_id
        )
        .exists()
    )
    backed_up_component_count = (
        select(func.count())
        .select_from(CatalogBuildProduct)
        .where(
            CatalogBuildProduct.build_id == CatalogBuild.id,
            has_library_file,
        ).scalar_subquery()
    )
    stmt = (
        select(
            CatalogBuild.product_id,
            CatalogBuild.id.label("build_id"),
            CatalogBuild.date_published,
            CatalogBuild.version.label("version_name"),
            backed_up_component_count.label("backed_up_components"),
            component_count.label("total_components")
        )
        .where(
            CatalogBuild.product_id == product_id,
            CatalogBuild.generation == 2,
            CatalogBuild.os == "windows",
        )
        .order_by(CatalogBuild.date_published.desc(), CatalogBuild.id.desc())
    )
    if not all_builds:
        stmt = stmt.where(backed_up_component_count > 0)

    rows = session.execute(stmt).all()

    headers = ("product_id", "build_id", "date_published", "components", "version_name")
    values = [
        (
            row.product_id,
            row.build_id,
            _parse_iso8601(row.date_published).strftime("%Y-%m-%d"),
            f"{row.backed_up_components}/{row.total_components}",
            row.version_name
        )
        for row in rows
    ]

    if not values:
        _print_no_library_builds(requested_product)
        return False

    if csv_output:
        writer = csv.writer(sys.stdout)
        writer.writerow(headers)
        writer.writerows(values)
        return True

    print_table(headers, values)
    return True


def remove(session, product_id: int | str | None = None, *, build_id: int | None = None, all_files: bool = False) -> int:
    if all_files:
        file_ids = select(LibraryFile.id)
        file_stmt = delete(LibraryFile)
    else:
        if product_id is None:
            raise ValueError("product_id required except --all")
        if isinstance(product_id, str):
            try:
                product_id = int(product_id)
            except ValueError:
                matching_id = session.scalar(
                    select(CatalogProduct.id)
                    .where(CatalogProduct.slug == product_id)
                    .limit(1)
                )
                if matching_id is None:
                    raise ValueError(f"No catalog product matching '{product_id}'")
                product_id = matching_id
        filters = [LibraryFile.product_id == product_id]
        if build_id is not None:
            filters.append(LibraryFile.build_id == build_id)
        file_ids = select(LibraryFile.id).where(*filters)
        file_stmt = delete(LibraryFile).where(*filters)

    session.execute(
        delete(LibraryLink).where(LibraryLink.file_id.in_(file_ids))
    )

    deleted = session.execute(file_stmt).rowcount or 0
    session.commit()
    return deleted


METADATA_RE = re.compile(
    r'/productId="(?P<product>\d+)".*?'
    r'/buildId="(?P<build>\d+)".*?'
    r'/versionName="(?P<version>[^"]*)"',
    re.DOTALL,
)
def link(session, rebuild: bool = False) -> None:
    if rebuild:
        deleted = session.execute(delete(LibraryLink)).rowcount or 0
        session.commit()
        print(f"Removed {deleted} existing links")
    created = 0
    updated = 0
    unmatched = 0

    files = session.execute(select(LibraryFile)).scalars()
    for library_file in files:

        build = session.get(CatalogBuild, library_file.build_id)
        if build is None:
            unmatched += 1
            print(f"Unmatched build id {library_file.build_id}for file {library_file.filename}")
            continue

        existing = session.get(LibraryLink, library_file.id)
        if existing is None:
            session.add(LibraryLink(file_id=library_file.id, build_id=build.id))
            created += 1
        else:
            if existing.build_id != build.id:
                existing.build_id = build.id
                updated += 1

    session.commit()

    print(f"Links created: {created}")
    print(f"Links updated: {updated}")
    print(f"Unmatched files: {unmatched}")

def scan(session, library_path: str, recursive: bool = False) -> None:
    path = Path(library_path)
    if not path.exists():
        raise FileNotFoundError(path)
    if not path.is_file() and not path.is_dir():
        raise ValueError(f"Library path is not a regular file or directory: {path}")

    if path.is_file():
        processed_count = _scan_file(session, file_path=path, library_root=path.parent)
    else:
        processed_count = _scan_directory(session, root=path, recursive=recursive)
    session.commit()

    print(f"Files processed: {processed_count}")
    link(session)

def _scan_directory(session, root: Path, recursive: bool) -> int:
    processed_count = 0
    if recursive:
        files = root.rglob("*.exe")
    else:
        files = root.glob("*.exe")
    for exe in files:
        processed_count += _scan_file(session, exe, root)
    return processed_count


def _scan_file(session, file_path: Path, library_root: Path) -> int:
    stat = file_path.stat()

    try:
        relative_dir = str(file_path.parent.relative_to(library_root))
    except ValueError:
        relative_dir = "."

    filename = file_path.name

    stmt = select(LibraryFile).where(
        LibraryFile.path == relative_dir,
        LibraryFile.filename == filename,
    )
    existing = session.execute(stmt).scalar_one_or_none()

    if (existing is not None and existing.size_bytes == stat.st_size and existing.mtime == int(stat.st_mtime)):
        return 0

    metadata = _extract_metadata(file_path)

    if existing is None:
        existing = LibraryFile(path=relative_dir, filename=filename)
        session.add(existing)

    existing.size_bytes = stat.st_size
    existing.mtime = int(stat.st_mtime)
    existing.product_id = metadata["product_id"]
    existing.build_id = metadata["build_id"]
    existing.version_name = metadata["version_name"]

    return 1


def _extract_metadata(file_path: Path) -> dict:
    # invoke binary refinery to extract metadata from the installer
    # xtinno extracts from Inno setup installers
    # target embedded install script which contains a line like:
    #   0x#####  ##  Calculate     LocalVar## += '" /productId="1207662603" /buildId="52095637996598030" /versionName="1.0 CS" /Language="'
    # observation: patches have empty versionName
    command = f'emit "{file_path}" | xtinno script.ps'
    result = subprocess.run(command, shell=True, capture_output=True, text=True, check=True)
    match = METADATA_RE.search(result.stdout)

    if match is None:
        raise ValueError(f"Unable to extract metadata from {file_path}")

    return {
        "product_id"  : int(match.group("product")),
        "build_id"    : int(match.group("build")),
        "version_name": match.group("version")
    }


def main(argv: list[str] | None = None, *, prog: str | None = None) -> int:
    parser = argparse.ArgumentParser(prog=prog)
    parser.add_argument(
        "--csv",
        action="store_true",
        help="output statistics as CSV",
    )

    subparsers = parser.add_subparsers(dest="verb")
###
    scan_parser = subparsers.add_parser("scan", help="scan installers")
    scan_parser.add_argument(
        "--path",
        help="override library path from config",
    )
    scan_parser.add_argument(
        "-r",
        action="store_true",
        help="recursive"
    )
###
    link_parser = subparsers.add_parser("link", help="link library files to catalog builds")
    link_parser.add_argument(
        "--all",
        action="store_true",
        help=("purge library_links and rebuild from scratch"),
    )
###
    show_parser = subparsers.add_parser("show", help="show library stats or contents")
    show_parser.add_argument(
        "product_id",
        nargs="?",
        help="product ID or slug",
    )
    show_parser.add_argument(
        "build_id",
        nargs="?",
        type=int,
        help="show the components in this build",
    )
    show_parser.add_argument(
        "--stale",
        type=int,
        default=0,
        metavar="N",
        help="only show products at least N days stale",
    )
    show_parser.add_argument(
        "--csv",
        action="store_true",
        help="output CSV",
    )    
    show_parser.add_argument(
        "--all",
        action="store_true",
        help="include builds or components with no backups",
    )
###
    remove_parser = subparsers.add_parser("remove", help="remove library entries")
    remove_parser.add_argument(
        "product_id",
        nargs="?",
        help="remove entries for this product ID or slug",
    )
    remove_parser.add_argument(
        "build_id",
        nargs="?",
        type=int,
        help="remove entries for this build of the product",
    )
    remove_parser.add_argument(
        "--all",
        action="store_true",
        help="purge library",
    )

    args = parser.parse_args(argv)

    try:
        cfg = load_config()
    except FileNotFoundError:
        print("Configuration file not found")
        return 1

    if args.verb is None:
        with get_session(cfg.database.data) as session:
            _show_stats(session, csv_output=args.csv)
        return 0

    if args.verb == "scan":
        library_path = (args.path or cfg.library.path)
        if not library_path:
            print("No library path specified (either config or --path)")
            return 1

        with get_session(cfg.database.data) as session:
            try:
                scan(session=session, library_path=library_path, recursive=args.r)
            except (OSError, ValueError) as exc:
                print(f"Unable to scan library path '{library_path}': {exc}", file=sys.stderr)
                return 1
        return 0

    if args.verb == "link":
        with get_session(cfg.database.data) as session:
            link(session, rebuild=args.all)
        return 0

    if args.verb == "show":
        with get_session(cfg.database.data) as session:
            success = show(session=session,product_id=args.product_id, csv_output=args.csv, min_days=args.stale, all_builds=args.all, build_id=args.build_id)
        return 0 if success else 1

    if args.verb == "remove":
        with get_session(cfg.database.data) as session:
            try:
                deleted = remove(session, product_id=args.product_id, build_id=args.build_id, all_files=args.all)
            except ValueError as exc:
                print(str(exc), file=sys.stderr)
                return 1
        print(f"Files removed: {deleted}")
        return 0

    return 1


if __name__ == "__main__":
    raise SystemExit(main())