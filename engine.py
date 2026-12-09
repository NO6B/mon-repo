"""Moteur metier : calcul de marges, auto-publication et protection contre les ruptures."""

from __future__ import annotations

import json
import os
from typing import Any, Optional

from sqlalchemy import select
from sqlalchemy.orm import Session

from connectors import SupplierProductRecord
from models import (
    CHANNELS,
    STATUS_API_ERROR,
    STATUS_DRAFT,
    STATUS_PAUSED,
    STATUS_PUBLISHED,
    AppSettings,
    ChannelConfig,
    ChannelOffer,
    Product,
    PublishLog,
    utc_now,
)
from publishers import ConnectionStatus, build_publisher, is_valid_gtin
from suppliers import PROVIDERS, supplier_config_key


def ensure_settings(db: Session) -> AppSettings:
    """Recupere ou cree la ligne de configuration globale (id=1)."""
    settings = db.get(AppSettings, 1)
    if settings is None:
        settings = AppSettings(id=1)
        db.add(settings)
        db.commit()
        db.refresh(settings)
    return settings


def get_channel_configs_map(db: Session) -> dict[str, dict[str, str]]:
    """Retourne les cles API surchargees en base par canal."""
    rows = db.scalars(select(ChannelConfig)).all()
    configs: dict[str, dict[str, str]] = {}
    for row in rows:
        try:
            parsed = json.loads(row.config_json or "{}")
            if isinstance(parsed, dict):
                configs[row.channel] = {str(k): str(v) for k, v in parsed.items() if v is not None}
        except ValueError:
            configs[row.channel] = {}
    return configs


def compute_profitability(
    buy_price: float,
    shipping_cost: float,
    other_fees: float,
    sell_price: Optional[float],
    platform_fee_pct: float,
    fixed_payment_fee: float,
    target_margin_pct: float = 30.0,
) -> tuple[float, float, float, float]:
    """Calcule (total_cost, sell_price, net_profit, net_margin_pct)."""
    total_cost = round(max(0.0, buy_price) + max(0.0, shipping_cost) + max(0.0, other_fees), 2)

    if sell_price is None or sell_price <= 0:
        denominator = max(0.15, 1.0 - ((platform_fee_pct + target_margin_pct) / 100.0))
        computed_sell = round((total_cost + fixed_payment_fee) / denominator, 2)
        sell_price = max(computed_sell, round(total_cost + 1.0, 2))
    else:
        sell_price = round(max(0.0, sell_price), 2)

    platform_fee = sell_price * (max(0.0, platform_fee_pct) / 100.0)
    net_profit = round(sell_price - total_cost - platform_fee - fixed_payment_fee, 2)
    net_margin_pct = round((net_profit / sell_price) * 100.0, 2) if sell_price > 0 else 0.0
    return total_cost, sell_price, net_profit, net_margin_pct


def recalculate_product_metrics(product: Product, settings: AppSettings) -> None:
    """Recalcule cout total, profit net et marge nette d'un produit."""
    total_cost, sell_price, net_profit, net_margin_pct = compute_profitability(
        buy_price=product.buy_price,
        shipping_cost=product.shipping_cost,
        other_fees=product.other_fees,
        sell_price=product.sell_price,
        platform_fee_pct=product.platform_fee_pct or settings.platform_fee_pct,
        fixed_payment_fee=settings.fixed_payment_fee,
        target_margin_pct=settings.target_margin_pct,
    )
    product.total_cost = total_cost
    product.sell_price = sell_price
    product.net_profit = net_profit
    product.net_margin_pct = net_margin_pct


def upsert_product_from_record(
    db: Session,
    record: SupplierProductRecord,
    settings: AppSettings,
) -> tuple[Product, bool]:
    """Cree ou met a jour un produit a partir d'un connecteur fournisseur."""
    existing = db.scalar(select(Product).where(Product.sku == record.sku))
    is_new = existing is None

    if existing is None:
        product = Product(
            sku=record.sku,
            ean=record.ean,
            title=record.title,
            description=record.description,
            category=record.category or "Général",
            image_url=record.image_url,
            source_name=record.source_name,
            source_url=record.source_url,
            buy_price=record.buy_price,
            shipping_cost=record.shipping_cost,
            other_fees=record.other_fees,
            sell_price=record.suggested_sell_price or 0.0,
            platform_fee_pct=settings.platform_fee_pct,
            stock=record.stock,
            supplier_stock=record.stock,
            target_shopify=settings.default_shopify,
            target_woocommerce=settings.default_woocommerce,
            target_ebay=settings.default_ebay,
            target_amazon=settings.default_amazon,
            status=STATUS_DRAFT,
        )
        recalculate_product_metrics(product, settings)
        db.add(product)
        db.flush()
        return product, True

    existing.ean = record.ean or existing.ean
    existing.title = existing.title or record.title
    existing.description = record.description or existing.description
    existing.category = record.category or existing.category
    existing.image_url = record.image_url or existing.image_url
    existing.source_name = record.source_name or existing.source_name
    existing.source_url = record.source_url or existing.source_url
    existing.buy_price = record.buy_price
    existing.shipping_cost = record.shipping_cost
    existing.other_fees = record.other_fees
    existing.supplier_stock = record.stock
    existing.stock = record.stock
    if record.suggested_sell_price and existing.sell_price <= 0:
        existing.sell_price = record.suggested_sell_price
    recalculate_product_metrics(existing, settings)
    db.flush()
    return existing, is_new


def _add_log(
    db: Session,
    product_id: Optional[int],
    channel: str,
    action: str,
    success: bool,
    message: str,
    payload: Optional[dict[str, Any]] = None,
    raw_response: Optional[dict[str, Any]] = None,
    http_status: Optional[int] = None,
    endpoint: str = "",
    external_url: str = "",
) -> None:
    preview = ""
    if payload or raw_response or http_status or endpoint or external_url:
        bundle: dict[str, Any] = {}
        if endpoint:
            bundle["endpoint"] = endpoint
        if http_status is not None:
            bundle["http_status"] = http_status
        if external_url:
            bundle["external_url"] = external_url
        if payload:
            bundle["request"] = payload
        if raw_response:
            bundle["response"] = raw_response
        preview = json.dumps(bundle, ensure_ascii=False, indent=2)[:2500]
    db.add(
        PublishLog(
            product_id=product_id,
            channel=channel,
            action=action,
            mode="live",
            success=success,
            message=message,
            payload_preview=preview,
        )
    )


async def check_all_connections(db: Session, settings: AppSettings) -> dict[str, ConnectionStatus]:
    """Teste et persiste l'etat de connexion des 4 canaux."""
    configs = get_channel_configs_map(db)
    statuses: dict[str, ConnectionStatus] = {}
    for ch in CHANNELS:
        publisher = build_publisher(ch, channel_configs=configs)
        st = await publisher.check_connection()
        statuses[ch] = st

        row = db.get(ChannelConfig, ch)
        if row is None:
            row = ChannelConfig(channel=ch)
            db.add(row)
        row.connection_ok = st.connected
        row.connection_message = st.message[:255]
        row.last_checked_at = utc_now()
    db.commit()
    return statuses


async def publish_product(
    db: Session,
    product: Product,
    settings: AppSettings,
    action_label: str = "publish",
) -> dict[str, Any]:
    """Publie un produit sur tous ses canaux cibles coches."""
    recalculate_product_metrics(product, settings)
    selected = product.selected_channels()

    if not selected:
        msg = "Aucun canal cible sélectionné."
        product.status = STATUS_API_ERROR
        product.last_error = msg
        _add_log(db, product.id, "system", action_label, False, msg)
        db.commit()
        return {"success": False, "errors": [msg], "published_channels": []}

    configs = get_channel_configs_map(db)
    errors: list[str] = []
    published_channels: list[str] = []

    for channel in selected:
        publisher = build_publisher(channel, channel_configs=configs)
        offer = product.offer_for(channel)
        if offer is None:
            offer = ChannelOffer(product_id=product.id, channel=channel)
            db.add(offer)
            db.flush()

        result = await publisher.publish_listing(product, offer)
        offer.last_synced_at = utc_now()

        if result.success:
            offer.status = STATUS_PUBLISHED
            offer.external_listing_id = result.external_listing_id or offer.external_listing_id
            offer.external_inventory_id = result.external_inventory_id or offer.external_inventory_id
            offer.external_url = result.external_url or offer.external_url
            offer.published_price = product.sell_price
            offer.published_stock = product.stock
            offer.last_error = ""
            published_channels.append(channel)
        else:
            offer.status = STATUS_API_ERROR
            offer.last_error = result.message
            errors.append(f"[{channel.upper()}] {result.message}")

        _add_log(
            db,
            product.id,
            channel,
            action_label,
            result.success,
            result.message,
            payload=result.payload_sent,
            raw_response=result.raw_response,
            http_status=result.http_status,
            endpoint=result.endpoint,
            external_url=offer.external_url,
        )

    if errors:
        product.status = STATUS_API_ERROR
        product.last_error = " | ".join(errors)
    else:
        product.status = STATUS_PUBLISHED
        product.last_error = ""

    db.commit()
    db.refresh(product)
    return {
        "success": len(errors) == 0,
        "errors": errors,
        "published_channels": published_channels,
    }


async def unpublish_product(
    db: Session,
    product: Product,
    settings: AppSettings,
    reason: str = "unpublish",
) -> dict[str, Any]:
    """Retire les annonces actives d'un produit sur tous les canaux publies."""
    configs = get_channel_configs_map(db)
    active_offers = [
        offer for offer in product.offers if offer.status == STATUS_PUBLISHED or offer.external_listing_id
    ]

    if not active_offers:
        product.status = STATUS_PAUSED
        product.last_error = ""
        _add_log(
            db,
            product.id,
            "system",
            reason,
            True,
            "Produit mis en pause (aucune annonce externe active).",
        )
        db.commit()
        return {"success": True, "errors": []}

    errors: list[str] = []
    for offer in active_offers:
        publisher = build_publisher(offer.channel, channel_configs=configs)
        result = await publisher.unpublish_listing(offer)
        offer.last_synced_at = utc_now()
        if result.success:
            offer.status = STATUS_PAUSED
            offer.published_stock = 0
            offer.last_error = ""
        else:
            offer.status = STATUS_API_ERROR
            offer.last_error = result.message
            errors.append(f"[{offer.channel.upper()}] {result.message}")

        _add_log(
            db,
            product.id,
            offer.channel,
            reason,
            result.success,
            result.message,
            result.payload_sent,
        )

    if errors:
        product.status = STATUS_API_ERROR
        product.last_error = " | ".join(errors)
    else:
        product.status = STATUS_PAUSED
        product.last_error = ""

    db.commit()
    db.refresh(product)
    return {"success": len(errors) == 0, "errors": errors}


async def bulk_publish_ready(db: Session, settings: AppSettings) -> dict[str, int]:
    """Publie en lot toutes les opportunites pretes et rentables."""
    products = db.scalars(select(Product)).all()
    published_count = 0
    error_count = 0
    skipped_count = 0

    for product in products:
        recalculate_product_metrics(product, settings)
        if product.status == STATUS_PUBLISHED:
            skipped_count += 1
            continue
        if product.stock <= 0 or product.net_profit <= 0 or product.net_margin_pct < settings.min_margin_pct:
            skipped_count += 1
            continue
        if not product.selected_channels():
            skipped_count += 1
            continue

        res = await publish_product(db, product, settings, action_label="bulk_publish")
        if res["success"]:
            published_count += 1
        else:
            error_count += 1

    return {
        "published_count": published_count,
        "error_count": error_count,
        "skipped_count": skipped_count,
    }


async def evaluate_auto_publish(
    db: Session,
    products: list[Product],
    settings: AppSettings,
) -> int:
    """Publie automatiquement les produits eligibles si l'option Auto-publication est activee."""
    if not settings.auto_publish:
        return 0

    auto_count = 0
    for product in products:
        recalculate_product_metrics(product, settings)
        if product.status == STATUS_PUBLISHED:
            continue
        if product.stock <= 0 or product.net_profit <= 0:
            continue
        if product.net_margin_pct < settings.min_margin_pct:
            continue
        if not is_valid_gtin(product.ean):
            continue

        # Applique les canaux coches par defaut si aucun n'est encore selectionne
        if not product.selected_channels():
            product.target_shopify = settings.default_shopify
            product.target_woocommerce = settings.default_woocommerce
            product.target_ebay = settings.default_ebay
            product.target_amazon = settings.default_amazon

        if not product.selected_channels():
            continue

        res = await publish_product(db, product, settings, action_label="auto_publish")
        if res["success"]:
            auto_count += 1

    return auto_count


async def run_stock_protection_cycle(
    db: Session,
    settings: AppSettings,
) -> dict[str, int]:
    """Protège les annonces actives dont le stock fournisseur est épuisé (dépublie ou met le stock à 0)."""
    configs = get_channel_configs_map(db)
    products = db.scalars(select(Product)).all()
    protected_products = 0
    errors_count = 0

    for product in products:
        if product.supplier_stock > 0 and product.stock > 0:
            continue

        active_offers = [o for o in product.offers if o.status == STATUS_PUBLISHED]
        if not active_offers:
            continue

        product.stock = 0
        had_error = False

        for offer in active_offers:
            publisher = build_publisher(offer.channel, channel_configs=configs)
            if settings.stock_protection_mode == "zero_stock":
                result = await publisher.update_stock_price(offer)
                new_offer_status = STATUS_PAUSED
            else:
                result = await publisher.unpublish_listing(offer)
                new_offer_status = STATUS_PAUSED

            offer.last_synced_at = utc_now()
            if result.success:
                offer.status = new_offer_status
                offer.published_stock = 0
                offer.last_error = ""
            else:
                offer.status = STATUS_API_ERROR
                offer.last_error = result.message
                had_error = True
                errors_count += 1

            _add_log(
                db,
                product.id,
                offer.channel,
                "protection_out_of_stock",
                result.success,
                f"[Protection rupture] {result.message}",
                result.payload_sent,
            )

        if had_error:
            product.status = STATUS_API_ERROR
            product.last_error = "Erreur lors de la protection rupture fournisseur."
        else:
            product.status = STATUS_PAUSED
            product.last_error = ""
            protected_products += 1

    settings.last_protection_run_at = utc_now()
    db.commit()
    return {"protected_products": protected_products, "errors_count": errors_count}


async def verify_product_offers(
    db: Session,
    product: Product,
    settings: AppSettings,
) -> dict[str, Any]:
    """Interroge les API distantes pour verifier en direct l'existence et les URLs des annonces."""
    configs = get_channel_configs_map(db)
    live_offers = [o for o in product.offers if o.external_listing_id]
    if not live_offers:
        return {
            "verified": [],
            "message": "Aucune annonce publiée à vérifier pour ce produit.",
        }

    verified: list[dict[str, Any]] = []
    for offer in live_offers:
        publisher = build_publisher(offer.channel, channel_configs=configs)
        res = await publisher.verify_listing(offer)
        offer.last_synced_at = utc_now()
        if res.success:
            if res.external_url:
                offer.external_url = res.external_url
            offer.last_error = ""
        else:
            offer.last_error = res.message

        _add_log(
            db,
            product.id,
            offer.channel,
            "verify",
            res.success,
            res.message,
            raw_response=res.raw_response,
            http_status=res.http_status,
            endpoint=res.endpoint,
            external_url=offer.external_url,
        )
        verified.append(
            {
                "channel": offer.channel,
                "success": res.success,
                "http_status": res.http_status,
                "endpoint": res.endpoint,
                "external_url": offer.external_url,
                "message": res.message,
                "raw_response": res.raw_response,
            }
        )

    db.commit()
    db.refresh(product)
    return {"verified": verified}


def _set_supplier_status(db: Session, provider_key: str, ok: bool, message: str) -> None:
    """Enregistre le dernier état de synchronisation d'un fournisseur."""
    row_key = supplier_config_key(provider_key)
    row = db.get(ChannelConfig, row_key)
    if row is None:
        row = ChannelConfig(channel=row_key)
        db.add(row)
    row.connection_ok = ok
    row.connection_message = message[:255]
    row.last_checked_at = utc_now()


async def push_offer_updates(db: Session, products: list[Product], settings: AppSettings) -> int:
    """Répercute prix et stock sur les annonces publiées dont les valeurs distantes sont périmées."""
    configs = get_channel_configs_map(db)
    updated = 0
    for product in products:
        if product.stock <= 0:
            continue  # la protection rupture s'en occupe
        for offer in product.offers:
            if offer.status != STATUS_PUBLISHED or not offer.external_listing_id:
                continue
            stale = (
                offer.published_stock != product.stock
                or abs((offer.published_price or 0.0) - product.sell_price) > 0.005
            )
            if not stale:
                continue
            publisher = build_publisher(offer.channel, channel_configs=configs)
            result = await publisher.update_stock_price(offer)
            offer.last_synced_at = utc_now()
            if result.success:
                offer.published_stock = product.stock
                offer.published_price = product.sell_price
                offer.last_error = ""
                updated += 1
            else:
                offer.last_error = result.message
            _add_log(
                db, product.id, offer.channel, "stock_price_sync", result.success,
                result.message, payload=result.payload_sent, http_status=result.http_status,
            )
    db.commit()
    return updated


async def sync_suppliers(
    db: Session,
    settings: AppSettings,
    only: Optional[str] = None,
) -> dict[str, Any]:
    """Récupère les produits de tous les fournisseurs configurés, met à jour le catalogue puis les annonces."""
    configs = get_channel_configs_map(db)
    limit = max(1, int(os.getenv("SYNC_MAX_PRODUCTS", "100") or 100))
    summary: dict[str, Any] = {
        "sources": {},
        "imported": 0,
        "created": 0,
        "auto_published": 0,
        "offers_updated": 0,
    }
    touched: list[Product] = []

    for key, cls in PROVIDERS.items():
        if only and key != only:
            continue
        provider = cls(configs.get(supplier_config_key(key), {}))
        if not provider.is_configured:
            continue
        try:
            records = await provider.fetch_products(limit)
            created = 0
            for rec in records:
                prod, is_new = upsert_product_from_record(db, rec, settings)
                touched.append(prod)
                created += 1 if is_new else 0
            message = f"{len(records)} produit(s) synchronisé(s), {created} nouveau(x)."
            _set_supplier_status(db, key, True, message)
            _add_log(db, None, key, "supplier_sync", True, message)
            summary["sources"][key] = {"ok": True, "message": message}
            summary["imported"] += len(records)
            summary["created"] += created
        except Exception as exc:  # une source en échec ne bloque pas les autres
            message = f"Échec de synchronisation : {exc}"
            _set_supplier_status(db, key, False, message)
            _add_log(db, None, key, "supplier_sync", False, message)
            summary["sources"][key] = {"ok": False, "message": message}
        db.commit()

    if touched:
        summary["auto_published"] = await evaluate_auto_publish(db, touched, settings)
        summary["offers_updated"] = await push_offer_updates(db, touched, settings)
    return summary
