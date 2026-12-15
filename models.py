from __future__ import annotations

from sqlalchemy import (
    CheckConstraint,
    ForeignKey,
    Index,
    Integer,
    String,
    Text,
)
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    mapped_column,
    relationship,
)

class Base(DeclarativeBase):
    pass

class CatalogProduct(Base):
    __tablename__ = "catalog_products"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    type: Mapped[str] = mapped_column(String, nullable=False)
    slug: Mapped[str] = mapped_column(String, nullable=False)
    title: Mapped[str] = mapped_column(String, nullable=False)
    global_date: Mapped[str | None] = mapped_column(String)
    last_updated: Mapped[str | None] = mapped_column(String)
    age_rating: Mapped[int | None] = mapped_column(Integer)
    access: Mapped[int | None] = mapped_column(Integer)

    builds: Mapped[list["CatalogBuild"]] = relationship(
        back_populates="product",
        cascade="all, delete-orphan",
    )
    # dlcs: Mapped[list["CatalogProductDlc"]] = relationship(
    #     foreign_keys="CatalogProductDlc.base_id",
    #     cascade="all, delete-orphan",
    # )
    # required_by: Mapped[list["CatalogProductDlc"]] = relationship(
    #     foreign_keys="CatalogProductDlc.dlc_id",
    # )

class CatalogMeta(Base):
    __tablename__ = "catalog_meta"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    date: Mapped[str] = mapped_column(String, nullable=False)

    __table_args__ = (
        CheckConstraint("id = 1"),
    )


class CatalogBuild(Base):
    __tablename__ = "catalog_builds"

    id: Mapped[int] = mapped_column(Integer, primary_key=True)
    product_id: Mapped[int] = mapped_column(ForeignKey("catalog_products.id"), nullable=False)
    date_published: Mapped[str] = mapped_column(String, nullable=False)
    generation: Mapped[int] = mapped_column(Integer, nullable=False)
    version: Mapped[str | None] = mapped_column(String)
    legacy_build_id: Mapped[int | None] = mapped_column(Integer)
    os: Mapped[str | None] = mapped_column(String)

    product: Mapped["CatalogProduct"] = relationship(back_populates="builds")
    linked_files: Mapped[list["LibraryLink"]] = relationship(
        back_populates="build",
        cascade="all, delete-orphan",
    )
    # products: Mapped[list["CatalogBuildProduct"]] = relationship(
    #     cascade="all, delete-orphan",
    # )

    __table_args__ = (
        Index("idx_catalog_build_product", "product_id"),
    )

class LibraryFile(Base):
    __tablename__ = "library_files"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    path: Mapped[str] = mapped_column(Text, nullable=False)
    filename: Mapped[str] = mapped_column(Text, nullable=False)
    size_bytes: Mapped[int | None] = mapped_column(Integer)
    mtime: Mapped[int | None] = mapped_column(Integer)
    product_id: Mapped[int] = mapped_column(Integer, nullable=False)
    build_id: Mapped[int] = mapped_column(Integer, nullable=False)
    version_name: Mapped[str | None] = mapped_column(String)

    link: Mapped["LibraryLink | None"] = relationship(
        back_populates="file",
        uselist=False,
        cascade="all, delete-orphan"
    )

    __table_args__ = (
        Index("idx_library_file_product", "product_id"),
        Index("idx_library_file_build", "build_id")
    )


class LibraryLink(Base):
    __tablename__ = "library_links"

    file_id: Mapped[int] = mapped_column(ForeignKey("library_files.id"), primary_key=True)
    build_id: Mapped[int] = mapped_column(ForeignKey("catalog_builds.id"), nullable=False)

    file: Mapped["LibraryFile"] = relationship(back_populates="link")
    build: Mapped["CatalogBuild"] = relationship(back_populates="linked_files")

class CatalogProductDlc(Base):
    __tablename__ = "catalog_products_dlc"

    base_id: Mapped[int] = mapped_column(ForeignKey("catalog_products.id"), primary_key=True)
    dlc_id: Mapped[int] = mapped_column(ForeignKey("catalog_products.id"), primary_key=True)
    base: Mapped["CatalogProduct"] = relationship(foreign_keys=[base_id])
    dlc: Mapped["CatalogProduct"] = relationship(foreign_keys=[dlc_id])

    __table_args__ = (
        Index("idx_catalog_products_dlc_dlc", "dlc_id"),
    )

class CatalogBuildProduct(Base):
    __tablename__ = "catalog_build_products"
    # build_id: Mapped[int] = mapped_column(ForeignKey("catalog_builds.id"), primary_key=True)
    # product_id: Mapped[int] = mapped_column(ForeignKey("catalog_products.id"), primary_key=True)
    build_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    product_id: Mapped[int] = mapped_column(Integer, primary_key=True)
    component_name: Mapped[str] = mapped_column(String, nullable=False)
    # build: Mapped["CatalogBuild"] = relationship()
    # product: Mapped["CatalogProduct"] = relationship()

    __table_args__ = (
        Index("idx_catalog_build_products_product", "product_id"),
    )    