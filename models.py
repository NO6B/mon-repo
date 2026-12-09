"""Modeles SQLAlchemy pour l'application d'arbitrage et de publication e-commerce."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Optional

from sqlalchemy import (
    Boolean,
    DateTime,
    Float,
    ForeignKey,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from database import Base


def utc_now() -> datetime:
    """Retourne la date/heure UTC courante (timezone-aware)."""
    return datetime.now(timezone.utc)


CHANNELS = ("shopify", "woocommerce", "ebay", "amazon")

STATUS_DRAFT = "Brouillon"
STATUS_PUBLISHED = "Publié"
STATUS_API_ERROR = "Erreur API"
STATUS_PAUSED = "En pause"


class AppSettings(Base):
    """Parametres globaux de publication automatique et protection des stocks."""

    __tablename__ = "app_settings"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, default=1)
    # Colonne historique conservée pour compatibilité avec d'anciennes bases : non utilisée (publication toujours réelle).
    dry_run: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    auto_publish: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    min_margin_pct: Mapped[float] = mapped_column(Float, default=20.0, nullable=False)
    target_margin_pct: Mapped[float] = mapped_column(Float, default=32.0, nullable=False)
    platform_fee_pct: Mapped[float] = mapped_column(Float, default=12.0, nullable=False)
    fixed_payment_fee: Mapped[float] = mapped_column(Float, default=0.35, nullable=False)

    default_shopify: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    default_woocommerce: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    default_ebay: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    default_amazon: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)

    stock_protection_enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    stock_protection_mode: Mapped[str] = mapped_column(
        String(32), default="unpublish", nullable=False
    )  # "unpublish" ou "zero_stock"
    protection_interval_minutes: Mapped[int] = mapped_column(Integer, default=15, nullable=False)
    last_protection_run_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    def default_channels(self) -> list[str]:
        """Retourne la liste des canaux actives par defaut."""
        enabled: list[str] = []
        if self.default_shopify:
            enabled.append("shopify")
        if self.default_woocommerce:
            enabled.append("woocommerce")
        if self.default_ebay:
            enabled.append("ebay")
        if self.default_amazon:
            enabled.append("amazon")
        return enabled


class ChannelConfig(Base):
    """Configuration API stockee en base (complete ou surcharge les variables .env)."""

    __tablename__ = "channel_configs"

    channel: Mapped[str] = mapped_column(String(32), primary_key=True)
    enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    config_json: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    connection_ok: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    connection_message: Mapped[str] = mapped_column(
        String(255), default="Non configuré", nullable=False
    )
    last_checked_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )


class Product(Base):
    """Produit detecte ou importe, avec calcul de marge et etat de publication."""

    __tablename__ = "products"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    sku: Mapped[str] = mapped_column(String(64), unique=True, index=True, nullable=False)
    ean: Mapped[str] = mapped_column(String(32), default="", nullable=False)
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    description: Mapped[str] = mapped_column(Text, default="", nullable=False)
    category: Mapped[str] = mapped_column(String(120), default="Général", nullable=False)
    image_url: Mapped[str] = mapped_column(String(512), default="", nullable=False)

    source_name: Mapped[str] = mapped_column(String(80), default="CSV", nullable=False)
    source_url: Mapped[str] = mapped_column(String(512), default="", nullable=False)

    buy_price: Mapped[float] = mapped_column(Float, default=0.0, nullable=False)
    shipping_cost: Mapped[float] = mapped_column(Float, default=0.0, nullable=False)
    other_fees: Mapped[float] = mapped_column(Float, default=0.0, nullable=False)
    total_cost: Mapped[float] = mapped_column(Float, default=0.0, nullable=False)

    sell_price: Mapped[float] = mapped_column(Float, default=0.0, nullable=False)
    platform_fee_pct: Mapped[float] = mapped_column(Float, default=12.0, nullable=False)
    net_profit: Mapped[float] = mapped_column(Float, default=0.0, nullable=False)
    net_margin_pct: Mapped[float] = mapped_column(Float, default=0.0, nullable=False)

    stock: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    supplier_stock: Mapped[int] = mapped_column(Integer, default=0, nullable=False)

    target_shopify: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    target_woocommerce: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    target_ebay: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    target_amazon: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)

    status: Mapped[str] = mapped_column(String(32), default=STATUS_DRAFT, nullable=False)
    last_error: Mapped[str] = mapped_column(Text, default="", nullable=False)

    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    offers: Mapped[list["ChannelOffer"]] = relationship(
        "ChannelOffer",
        back_populates="product",
        cascade="all, delete-orphan",
        lazy="selectin",
    )
    logs: Mapped[list["PublishLog"]] = relationship(
        "PublishLog",
        back_populates="product",
        cascade="all, delete-orphan",
        lazy="selectin",
    )

    def selected_channels(self) -> list[str]:
        """Retourne les canaux coches pour ce produit."""
        channels: list[str] = []
        if self.target_shopify:
            channels.append("shopify")
        if self.target_woocommerce:
            channels.append("woocommerce")
        if self.target_ebay:
            channels.append("ebay")
        if self.target_amazon:
            channels.append("amazon")
        return channels

    def offer_for(self, channel: str) -> Optional["ChannelOffer"]:
        """Retourne l'offre associee a un canal donne si elle existe."""
        for offer in self.offers:
            if offer.channel == channel:
                return offer
        return None


class ChannelOffer(Base):
    """Etat d'une annonce publiee (ou en erreur) sur un canal specifique."""

    __tablename__ = "channel_offers"
    __table_args__ = (UniqueConstraint("product_id", "channel", name="uq_product_channel"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    product_id: Mapped[int] = mapped_column(
        Integer, ForeignKey("products.id", ondelete="CASCADE"), nullable=False
    )
    channel: Mapped[str] = mapped_column(String(32), nullable=False)
    external_listing_id: Mapped[str] = mapped_column(String(128), default="", nullable=False)
    external_inventory_id: Mapped[str] = mapped_column(String(128), default="", nullable=False)
    external_url: Mapped[str] = mapped_column(String(512), default="", nullable=False)

    published_price: Mapped[float] = mapped_column(Float, default=0.0, nullable=False)
    published_stock: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    status: Mapped[str] = mapped_column(String(32), default=STATUS_DRAFT, nullable=False)
    # Colonne historique conservée pour compatibilité : toujours False.
    is_dry_run: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    last_error: Mapped[str] = mapped_column(Text, default="", nullable=False)
    last_synced_at: Mapped[Optional[datetime]] = mapped_column(
        DateTime(timezone=True), nullable=True
    )

    product: Mapped[Product] = relationship("Product", back_populates="offers")


class PublishLog(Base):
    """Journal d'audit des publications, erreurs API et actions de protection."""

    __tablename__ = "publish_logs"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    product_id: Mapped[Optional[int]] = mapped_column(
        Integer, ForeignKey("products.id", ondelete="SET NULL"), nullable=True
    )
    channel: Mapped[str] = mapped_column(String(32), default="system", nullable=False)
    action: Mapped[str] = mapped_column(String(48), nullable=False)
    mode: Mapped[str] = mapped_column(String(16), default="live", nullable=False)
    success: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    message: Mapped[str] = mapped_column(Text, nullable=False)
    payload_preview: Mapped[str] = mapped_column(Text, default="", nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )

    product: Mapped[Optional[Product]] = relationship("Product", back_populates="logs")


class AffiliateItem(Base):
    """Produit de la vitrine d'affiliation : le client achète chez le vendeur, vous touchez une commission."""

    __tablename__ = "affiliate_items"
    __table_args__ = (UniqueConstraint("source", "external_id", name="uq_affiliate_source_ext"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    title: Mapped[str] = mapped_column(String(500), nullable=False)
    url: Mapped[str] = mapped_column(Text, nullable=False)  # lien final (affilié)
    source: Mapped[str] = mapped_column(String(32), default="autre", nullable=False)  # ebay / amazon / autre
    external_id: Mapped[Optional[str]] = mapped_column(String(128), nullable=True)
    image_url: Mapped[str] = mapped_column(Text, default="", nullable=False)
    price: Mapped[Optional[float]] = mapped_column(Float, nullable=True)
    currency: Mapped[str] = mapped_column(String(8), default="EUR", nullable=False)
    clicks: Mapped[int] = mapped_column(Integer, default=0, nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)


ORDER_NEW = "À commander"
ORDER_ORDERED = "Commandée chez le fournisseur"
ORDER_SHIPPED = "Suivi envoyé au client"
ORDER_ERROR = "Erreur"


class CustomerOrder(Base):
    """Commande client reçue sur une boutique (ou saisie à la main) à faire livrer par le fournisseur."""

    __tablename__ = "customer_orders"
    __table_args__ = (UniqueConstraint("channel", "external_order_id", name="uq_order_channel_ext"),)

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    channel: Mapped[str] = mapped_column(String(32), nullable=False)
    external_order_id: Mapped[str] = mapped_column(String(64), nullable=False)
    order_name: Mapped[str] = mapped_column(String(64), default="", nullable=False)
    status: Mapped[str] = mapped_column(String(64), default=ORDER_NEW, nullable=False)
    customer_json: Mapped[str] = mapped_column(Text, default="{}", nullable=False)  # nom, adresse, tel, email
    lines_json: Mapped[str] = mapped_column(Text, default="[]", nullable=False)  # sku, titre, quantité, prix
    total: Mapped[float] = mapped_column(Float, default=0.0, nullable=False)
    supplier_order_ref: Mapped[str] = mapped_column(String(128), default="", nullable=False)
    carrier: Mapped[str] = mapped_column(String(64), default="", nullable=False)
    tracking_number: Mapped[str] = mapped_column(String(128), default="", nullable=False)
    last_error: Mapped[str] = mapped_column(Text, default="", nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)


class SocialPost(Base):
    """Historique des publications automatiques sur les réseaux sociaux."""

    __tablename__ = "social_posts"

    id: Mapped[int] = mapped_column(Integer, primary_key=True, autoincrement=True)
    item_id: Mapped[int] = mapped_column(Integer, nullable=False, index=True)
    network: Mapped[str] = mapped_column(String(32), nullable=False)
    ok: Mapped[bool] = mapped_column(Boolean, default=False, nullable=False)
    message: Mapped[str] = mapped_column(Text, default="", nullable=False)
    posted_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utc_now, nullable=False)
