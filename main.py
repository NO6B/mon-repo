"""Point d'entree FastAPI, routes API/HTMX et planificateur APScheduler."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import secrets
from datetime import datetime, timedelta, timezone
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Optional

import httpx
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from dotenv import load_dotenv
from fastapi import Depends, FastAPI, File, HTTPException, Request, UploadFile
from fastapi.responses import HTMLResponse, Response
from fastapi.templating import Jinja2Templates
from pydantic import BaseModel
from sqlalchemy import desc, func, select
from sqlalchemy.orm import Session

from connectors import JsonFeedSupplierConnector, parse_csv_products
from publishers import build_publisher
from suppliers import PROVIDERS, supplier_config_key
from database import SessionLocal, get_db, init_db
from engine import (
    bulk_publish_ready,
    check_all_connections,
    ensure_settings,
    evaluate_auto_publish,
    get_channel_configs_map,
    publish_product,
    recalculate_product_metrics,
    run_stock_protection_cycle,
    sync_suppliers,
    unpublish_product,
    upsert_product_from_record,
    verify_product_offers,
)
from models import (
    CHANNELS,
    STATUS_API_ERROR,
    STATUS_DRAFT,
    STATUS_PAUSED,
    STATUS_PUBLISHED,
    AppSettings,
    ChannelConfig,
    Product,
    PublishLog,
)

load_dotenv()

BASE_DIR = Path(__file__).resolve().parent
TEMPLATES_DIR = BASE_DIR / "templates"

templates = Jinja2Templates(directory=str(TEMPLATES_DIR))
scheduler = AsyncIOScheduler()
sync_lock = asyncio.Lock()


class AutoSettingsPayload(BaseModel):
    auto_publish: bool
    min_margin_pct: float = 20.0
    target_margin_pct: float = 32.0
    platform_fee_pct: float = 12.0
    default_shopify: bool = True
    default_woocommerce: bool = True
    default_ebay: bool = False
    default_amazon: bool = False
    stock_protection_enabled: bool = True
    stock_protection_mode: str = "unpublish"


class ProductCreatePayload(BaseModel):
    sku: str
    ean: str = ""
    title: str
    description: str = ""
    category: str = "Général"
    image_url: str = ""
    source_name: str = "Manuel"
    source_url: str = ""
    buy_price: float = 0.0
    shipping_cost: float = 0.0
    other_fees: float = 0.0
    sell_price: Optional[float] = None
    stock: int = 10
    target_shopify: bool = True
    target_woocommerce: bool = True
    target_ebay: bool = False
    target_amazon: bool = False


class ProductPatchPayload(BaseModel):
    title: Optional[str] = None
    description: Optional[str] = None
    category: Optional[str] = None
    image_url: Optional[str] = None
    source_name: Optional[str] = None
    source_url: Optional[str] = None
    ean: Optional[str] = None
    buy_price: Optional[float] = None
    shipping_cost: Optional[float] = None
    other_fees: Optional[float] = None
    sell_price: Optional[float] = None
    stock: Optional[int] = None
    target_shopify: Optional[bool] = None
    target_woocommerce: Optional[bool] = None
    target_ebay: Optional[bool] = None
    target_amazon: Optional[bool] = None


class JsonFeedImportPayload(BaseModel):
    feed_url: str
    bearer_token: str = ""


class ChannelCredentialsPayload(BaseModel):
    values: dict[str, str]
    clear: bool = False


async def scheduled_protection_job() -> None:
    """Tâche planifiée : protection contre les ruptures fournisseurs (stock déjà synchronisé en base)."""
    async with sync_lock:
        with SessionLocal() as db:
            settings = ensure_settings(db)
            if settings.stock_protection_enabled:
                await run_stock_protection_cycle(db, settings)


async def scheduled_supplier_sync_job() -> None:
    """Tâche planifiée : récupération automatique des produits, prix et stocks chez les fournisseurs."""
    async with sync_lock:
        with SessionLocal() as db:
            settings = ensure_settings(db)
            await sync_suppliers(db, settings)
            if settings.stock_protection_enabled:
                await run_stock_protection_cycle(db, settings)


async def scheduled_orders_job() -> None:
    """Importe les nouvelles commandes payées (Shopify, WooCommerce) pour préparer leur traitement."""
    from orders import OrderError, fetch_shopify_orders, fetch_woo_orders

    with SessionLocal() as db:
        cfgs = get_channel_configs_map(db)
        for fn in (fetch_shopify_orders, fetch_woo_orders):
            try:
                await fn(db, cfgs)
            except (OrderError, httpx.HTTPError):
                db.rollback()
        from fulfill import refresh_cj_tracking

        try:
            await refresh_cj_tracking(db, cfgs)
        except Exception:  # noqa: BLE001 - ne doit jamais bloquer le planificateur
            db.rollback()


async def scheduled_social_job() -> None:
    """Publie au plus 1 produit par réseau et par heure, dans la limite quotidienne choisie (désactivé par défaut)."""
    from social import NETWORKS, SOCIAL_CONFIG_KEY, SocialError, configured, post_item
    from models import SocialPost

    with SessionLocal() as db:
        cfg = get_channel_configs_map(db).get(SOCIAL_CONFIG_KEY, {})
        if cfg.get("SOCIAL_AUTO", "").lower() != "true":
            return
        limit = max(1, min(int(cfg.get("SOCIAL_POSTS_PER_DAY", "3") or 3), 10))
        since = datetime.now(timezone.utc) - timedelta(hours=24)
        for net in [n for n in NETWORKS if n in configured(cfg)]:
            if db.query(SocialPost).filter(SocialPost.network == net, SocialPost.ok.is_(True), SocialPost.posted_at >= since).count() >= limit:
                continue
            done = {r[0] for r in db.query(SocialPost.item_id).filter(SocialPost.network == net)}
            item = next((i for i in db.query(AffiliateItem).order_by(AffiliateItem.id) if i.id not in done), None)
            if item is None:
                continue
            try:
                msg = await post_item(net, item, cfg)
                ok = True
            except (SocialError, httpx.HTTPError) as exc:
                msg, ok = str(exc), False
            db.add(SocialPost(item_id=item.id, network=net, ok=ok, message=msg[:500]))
            db.commit()


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()

    with SessionLocal() as db:
        settings = ensure_settings(db)
        await check_all_connections(db, settings)
        protection_minutes = max(1, int(settings.protection_interval_minutes or 15))
    sync_minutes = max(5, int(os.getenv("SYNC_INTERVAL_MINUTES", "30") or 30))

    if not scheduler.running:
        scheduler.add_job(
            scheduled_protection_job,
            trigger="interval",
            minutes=protection_minutes,
            id="stock_protection_job",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
        )
        sync_job_kwargs: dict[str, Any] = {}
        if os.getenv("SYNC_ON_START", "true").lower() != "false":
            sync_job_kwargs["next_run_time"] = datetime.now(timezone.utc) + timedelta(seconds=10)
        scheduler.add_job(
            scheduled_supplier_sync_job,
            trigger="interval",
            minutes=sync_minutes,
            id="supplier_sync_job",
            replace_existing=True,
            max_instances=1,
            coalesce=True,
            **sync_job_kwargs,
        )
        scheduler.add_job(scheduled_orders_job, trigger="interval", minutes=max(5, int(os.getenv("ORDERS_SYNC_MINUTES", "10") or 10)),
                          id="orders_job", replace_existing=True, max_instances=1, coalesce=True)
        scheduler.add_job(scheduled_social_job, trigger="interval", minutes=60, id="social_job",
                          replace_existing=True, max_instances=1, coalesce=True)
        scheduler.start()

    try:
        yield
    finally:
        if scheduler.running:
            scheduler.shutdown(wait=False)


app = FastAPI(
    title="OmniMargin Publisher",
    description="Détection de produits rentables, calcul de marges et publication multi-canaux",
    version="1.0.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def optional_basic_auth(request: Request, call_next):
    """Protège l'application par mot de passe si APP_PASSWORD est défini dans l'environnement."""
    password = os.getenv("APP_PASSWORD", "")
    if not password:
        return await call_next(request)
    # La vitrine d'affiliation est publique (c'est son but) ; l'administration reste protégée.
    if request.url.path == "/vitrine" or request.url.path.startswith("/go/"):
        return await call_next(request)
    expected_user = os.getenv("APP_USER", "admin")
    header = request.headers.get("authorization", "")
    if header.lower().startswith("basic "):
        try:
            user, _, pwd = base64.b64decode(header[6:]).decode("utf-8").partition(":")
        except (ValueError, UnicodeDecodeError):
            user, pwd = "", ""
        if secrets.compare_digest(user, expected_user) and secrets.compare_digest(pwd, password):
            return await call_next(request)
    return Response(
        status_code=401,
        content="Authentification requise",
        headers={"WWW-Authenticate": 'Basic realm="OmniMargin Publisher"'},
    )


def _mask_secret(value: str) -> str:
    if not value:
        return ""
    if len(value) <= 6:
        return "*" * len(value)
    return f"{value[:3]}•••{value[-3:]}"


def _build_channel_fields_for_ui(db: Session) -> dict[str, list[dict[str, Any]]]:
    """Prepare la structure de configuration API pour le modal de reglage sans exposer les secrets."""
    db_map = get_channel_configs_map(db)
    schema: dict[str, list[tuple[str, str, bool]]] = {
        "shopify": [
            ("SHOPIFY_STORE_DOMAIN", "Domaine boutique (ex: ma-boutique.myshopify.com)", False),
            ("SHOPIFY_CLIENT_ID", "Client ID (Dev Dashboard > Paramètres)", False),
            ("SHOPIFY_CLIENT_SECRET", "Client Secret (Dev Dashboard > Paramètres)", True),
            ("SHOPIFY_ACCESS_TOKEN", "Ou ancien jeton shpat_… (boutiques anciennes uniquement)", True),
            ("SHOPIFY_API_VERSION", "Version API (défaut: 2024-10)", False),
        ],
        "woocommerce": [
            ("WOOCOMMERCE_SITE_URL", "URL du site (ex: https://maboutique.fr)", False),
            ("WOOCOMMERCE_CONSUMER_KEY", "Consumer Key (ck_...)", True),
            ("WOOCOMMERCE_CONSUMER_SECRET", "Consumer Secret (cs_...)", True),
        ],
        "ebay": [
            ("EBAY_ENV", "Environnement (sandbox ou production)", False),
            ("EBAY_CLIENT_ID", "Client ID (App ID)", False),
            ("EBAY_CLIENT_SECRET", "Client Secret (Cert ID)", True),
            ("EBAY_REFRESH_TOKEN", "OAuth2 Refresh Token", True),
            ("EBAY_MARKETPLACE_ID", "Marketplace ID (défaut: EBAY_FR)", False),
            ("EBAY_MERCHANT_LOCATION_KEY", "Merchant Location Key", False),
            ("EBAY_PAYMENT_POLICY_ID", "Payment Policy ID (auto si vide)", False),
            ("EBAY_RETURN_POLICY_ID", "Return Policy ID (auto si vide)", False),
            ("EBAY_FULFILLMENT_POLICY_ID", "Fulfillment Policy ID (auto si vide)", False),
            ("EBAY_CATEGORY_ID", "Category ID eBay (auto via Taxonomy si vide)", False),
        ],
        "amazon": [
            ("AMAZON_REGION", "Région SP-API (eu, na, fe)", False),
            ("AMAZON_SANDBOX", "Sandbox (true ou false)", False),
            ("AMAZON_MARKETPLACE_ID", "Marketplace ID (FR: A13V1IB3VIYZZH)", False),
            ("AMAZON_SELLER_ID", "Seller ID", False),
            ("AMAZON_PRODUCT_TYPE", "Product Type SP-API (défaut: PRODUCT)", False),
            ("AMAZON_LWA_CLIENT_ID", "LWA Client ID", False),
            ("AMAZON_LWA_CLIENT_SECRET", "LWA Client Secret", True),
            ("AMAZON_LWA_REFRESH_TOKEN", "LWA Refresh Token", True),
        ],
    }

    output: dict[str, list[dict[str, Any]]] = {}
    for ch, fields in schema.items():
        ch_db = db_map.get(ch, {})
        items: list[dict[str, Any]] = []
        for key, label, is_secret in fields:
            raw_val = ch_db.get(key) or os.getenv(key, "")
            items.append(
                {
                    "key": key,
                    "label": label,
                    "is_secret": is_secret,
                    "has_value": bool(raw_val),
                    "masked_preview": _mask_secret(raw_val) if is_secret and raw_val else "",
                    "display_value": "" if is_secret else raw_val,
                }
            )
        output[ch] = items
    return output


def _build_supplier_fields_for_ui(db: Session) -> list[dict[str, Any]]:
    """Structure de configuration des fournisseurs pour l'interface (secrets masqués)."""
    db_map = get_channel_configs_map(db)
    rows = {row.channel: row for row in db.scalars(select(ChannelConfig)).all()}
    output: list[dict[str, Any]] = []
    for key, cls in PROVIDERS.items():
        cfg_key = supplier_config_key(key)
        stored = db_map.get(cfg_key, {})
        provider = cls(stored)
        row = rows.get(cfg_key)
        fields = []
        for spec in cls.fields:
            raw_val = stored.get(spec.key) or os.getenv(spec.key, "")
            fields.append(
                {
                    "key": spec.key,
                    "label": spec.label,
                    "is_secret": spec.is_secret,
                    "has_value": bool(raw_val),
                    "masked_preview": _mask_secret(raw_val) if spec.is_secret and raw_val else "",
                    "display_value": "" if spec.is_secret else (raw_val or spec.default),
                }
            )
        output.append(
            {
                "key": key,
                "label": cls.label,
                "configured": provider.is_configured,
                "ok": bool(row.connection_ok) if row else False,
                "message": row.connection_message if row else "Jamais synchronisé",
                "last_sync_at": row.last_checked_at if row else None,
                "fields": fields,
            }
        )
    return output


def _serialize_dashboard(db: Session) -> dict[str, Any]:
    """Assemble toutes les donnees necessaires au rendu HTML ou JSON."""
    settings = ensure_settings(db)
    products = db.scalars(select(Product).order_by(desc(Product.id))).all()
    logs = db.scalars(select(PublishLog).order_by(desc(PublishLog.id)).limit(25)).all()
    conn_rows = {row.channel: row for row in db.scalars(select(ChannelConfig)).all()}

    connections: dict[str, dict[str, Any]] = {}
    for ch in CHANNELS:
        row = conn_rows.get(ch)
        connections[ch] = {
            "channel": ch,
            "connected": bool(row.connection_ok) if row else False,
            "message": row.connection_message if row else "Non vérifié",
        }

    ready_count = sum(
        1
        for p in products
        if p.status != STATUS_PUBLISHED
        and p.stock > 0
        and p.net_profit > 0
        and p.net_margin_pct >= settings.min_margin_pct
        and bool(p.selected_channels())
    )
    published_count = sum(1 for p in products if p.status == STATUS_PUBLISHED)
    error_count = sum(1 for p in products if p.status == STATUS_API_ERROR)
    avg_margin = (
        round(sum(p.net_margin_pct for p in products) / len(products), 1) if products else 0.0
    )

    return {
        "settings": settings,
        "products": products,
        "logs": logs,
        "connections": connections,
        "channel_fields": _build_channel_fields_for_ui(db),
        "suppliers": _build_supplier_fields_for_ui(db),
        "stats": {
            "total": len(products),
            "published": published_count,
            "ready": ready_count,
            "errors": error_count,
            "avg_margin": avg_margin,
        },
    }


def _serialize_product_json(p: Product) -> dict[str, Any]:
    return {
        "id": p.id,
        "sku": p.sku,
        "ean": p.ean,
        "title": p.title,
        "description": p.description,
        "category": p.category,
        "image_url": p.image_url,
        "source_name": p.source_name,
        "source_url": p.source_url,
        "buy_price": p.buy_price,
        "shipping_cost": p.shipping_cost,
        "other_fees": p.other_fees,
        "total_cost": p.total_cost,
        "sell_price": p.sell_price,
        "platform_fee_pct": p.platform_fee_pct,
        "net_profit": p.net_profit,
        "net_margin_pct": p.net_margin_pct,
        "stock": p.stock,
        "supplier_stock": p.supplier_stock,
        "target_shopify": p.target_shopify,
        "target_woocommerce": p.target_woocommerce,
        "target_ebay": p.target_ebay,
        "target_amazon": p.target_amazon,
        "status": p.status,
        "last_error": p.last_error,
        "offers": [
            {
                "channel": o.channel,
                "status": o.status,
                "external_listing_id": o.external_listing_id,
                "external_url": o.external_url,
                "published_price": o.published_price,
                "published_stock": o.published_stock,
                "last_error": o.last_error,
            }
            for o in p.offers
        ],
    }


@app.get("/", response_class=HTMLResponse)
async def dashboard(request: Request, db: Session = Depends(get_db)):
    ctx = _serialize_dashboard(db)
    ctx["request"] = request
    return templates.TemplateResponse(request, "index.html", ctx)


@app.get("/api/state")
async def get_state(db: Session = Depends(get_db)):
    data = _serialize_dashboard(db)
    settings: AppSettings = data["settings"]
    return {
        "settings": {
            "auto_publish": settings.auto_publish,
            "min_margin_pct": settings.min_margin_pct,
            "target_margin_pct": settings.target_margin_pct,
            "platform_fee_pct": settings.platform_fee_pct,
            "default_shopify": settings.default_shopify,
            "default_woocommerce": settings.default_woocommerce,
            "default_ebay": settings.default_ebay,
            "default_amazon": settings.default_amazon,
            "stock_protection_enabled": settings.stock_protection_enabled,
            "stock_protection_mode": settings.stock_protection_mode,
            "protection_interval_minutes": settings.protection_interval_minutes,
        },
        "stats": data["stats"],
        "connections": data["connections"],
        "products": [_serialize_product_json(p) for p in data["products"]],
        "logs": [
            {
                "id": log.id,
                "product_id": log.product_id,
                "channel": log.channel,
                "action": log.action,
                "mode": log.mode,
                "success": log.success,
                "message": log.message,
                "created_at": log.created_at.isoformat() if log.created_at else None,
            }
            for log in data["logs"]
        ],
    }


@app.post("/api/settings/auto")
async def update_auto_settings(payload: AutoSettingsPayload, db: Session = Depends(get_db)):
    settings = ensure_settings(db)
    settings.auto_publish = payload.auto_publish
    settings.min_margin_pct = max(0.0, payload.min_margin_pct)
    settings.target_margin_pct = max(1.0, payload.target_margin_pct)
    settings.platform_fee_pct = max(0.0, payload.platform_fee_pct)
    settings.default_shopify = payload.default_shopify
    settings.default_woocommerce = payload.default_woocommerce
    settings.default_ebay = payload.default_ebay
    settings.default_amazon = payload.default_amazon
    settings.stock_protection_enabled = payload.stock_protection_enabled
    settings.stock_protection_mode = (
        payload.stock_protection_mode
        if payload.stock_protection_mode in ("unpublish", "zero_stock")
        else "unpublish"
    )

    # Recalcule les marges avec le nouveau taux de commission plateforme
    products = db.scalars(select(Product)).all()
    for p in products:
        p.platform_fee_pct = settings.platform_fee_pct
        recalculate_product_metrics(p, settings)

    db.commit()
    return {"ok": True}


@app.post("/api/connections/check")
async def recheck_connections(db: Session = Depends(get_db)):
    settings = ensure_settings(db)
    statuses = await check_all_connections(db, settings)
    return {
        ch: {
            "configured": st.configured,
            "connected": st.connected,
            "message": st.message,
        }
        for ch, st in statuses.items()
    }


def _store_config(
    db: Session,
    row_key: str,
    payload: ChannelCredentialsPayload,
    secret_keys: set[str],
    allowed_keys: Optional[set[str]] = None,
) -> None:
    """Enregistre (ou efface) la configuration d'un canal ou fournisseur dans ChannelConfig."""
    row = db.get(ChannelConfig, row_key)
    if row is None:
        row = ChannelConfig(channel=row_key)
        db.add(row)

    try:
        existing = json.loads(row.config_json or "{}")
        if not isinstance(existing, dict):
            existing = {}
    except ValueError:
        existing = {}

    if payload.clear:
        existing = {}
    else:
        for k, v in payload.values.items():
            if allowed_keys is not None and k not in allowed_keys:
                continue
            cleaned = (v or "").strip()
            if "•••" in cleaned:
                continue
            if cleaned == "":
                if k not in secret_keys:
                    existing.pop(k, None)
            else:
                existing[k] = cleaned

    row.config_json = json.dumps(existing, ensure_ascii=False)
    db.commit()


@app.post("/api/connections/{channel}")
async def save_channel_credentials(
    channel: str,
    payload: ChannelCredentialsPayload,
    db: Session = Depends(get_db),
):
    if channel not in CHANNELS:
        raise HTTPException(status_code=404, detail="Canal inconnu")

    secret_keys = {
        "SHOPIFY_ACCESS_TOKEN",
        "SHOPIFY_CLIENT_SECRET",
        "WOOCOMMERCE_CONSUMER_KEY",
        "WOOCOMMERCE_CONSUMER_SECRET",
        "EBAY_CLIENT_SECRET",
        "EBAY_REFRESH_TOKEN",
        "AMAZON_LWA_CLIENT_SECRET",
        "AMAZON_LWA_REFRESH_TOKEN",
    }
    _store_config(db, channel, payload, secret_keys)

    settings = ensure_settings(db)
    statuses = await check_all_connections(db, settings)
    st = statuses[channel]
    return {"channel": channel, "connected": st.connected, "message": st.message}


@app.post("/api/products")
async def create_product(payload: ProductCreatePayload, db: Session = Depends(get_db)):
    settings = ensure_settings(db)
    existing = db.scalar(select(Product).where(Product.sku == payload.sku.strip()))
    if existing is not None:
        raise HTTPException(status_code=409, detail=f"SKU déjà existant : {payload.sku}")

    product = Product(
        sku=payload.sku.strip(),
        ean=payload.ean.strip(),
        title=payload.title.strip(),
        description=payload.description.strip(),
        category=payload.category.strip() or "Général",
        image_url=payload.image_url.strip(),
        source_name=payload.source_name.strip() or "Manuel",
        source_url=payload.source_url.strip(),
        buy_price=payload.buy_price,
        shipping_cost=payload.shipping_cost,
        other_fees=payload.other_fees,
        sell_price=payload.sell_price or 0.0,
        platform_fee_pct=settings.platform_fee_pct,
        stock=max(0, payload.stock),
        supplier_stock=max(0, payload.stock),
        target_shopify=payload.target_shopify,
        target_woocommerce=payload.target_woocommerce,
        target_ebay=payload.target_ebay,
        target_amazon=payload.target_amazon,
        status=STATUS_DRAFT,
    )
    recalculate_product_metrics(product, settings)
    db.add(product)
    db.commit()
    db.refresh(product)

    auto_published = await evaluate_auto_publish(db, [product], settings)
    return {"product": _serialize_product_json(product), "auto_published": auto_published}


@app.get("/api/products/{product_id}")
async def get_product_detail(product_id: int, db: Session = Depends(get_db)):
    product = db.get(Product, product_id)
    if product is None:
        raise HTTPException(status_code=404, detail="Produit introuvable")
    settings = ensure_settings(db)
    configs = get_channel_configs_map(db)
    validations: dict[str, Any] = {}
    for ch in CHANNELS:
        pub = build_publisher(ch, channel_configs=configs)
        val = pub.validate_product(product)
        validations[ch] = {
            "is_valid": val.is_valid,
            "errors": val.errors,
            "configured": getattr(pub, "is_configured", False),
        }
    recent_logs = db.scalars(
        select(PublishLog)
        .where(PublishLog.product_id == product_id)
        .order_by(desc(PublishLog.id))
        .limit(10)
    ).all()
    return {
        "product": _serialize_product_json(product),
        "validations": validations,
        "logs": [
            {
                "channel": lg.channel,
                "action": lg.action,
                "mode": lg.mode,
                "success": lg.success,
                "message": lg.message,
                "payload_preview": lg.payload_preview,
                "created_at": lg.created_at.isoformat() if lg.created_at else None,
            }
            for lg in recent_logs
        ],
    }


@app.patch("/api/products/{product_id}")
async def patch_product(
    product_id: int,
    payload: ProductPatchPayload,
    db: Session = Depends(get_db),
):
    product = db.get(Product, product_id)
    if product is None:
        raise HTTPException(status_code=404, detail="Produit introuvable")

    settings = ensure_settings(db)
    data = payload.model_dump(exclude_unset=True)
    for field, value in data.items():
        if value is not None:
            if isinstance(value, str):
                value = value.strip()
            setattr(product, field, value)

    if "stock" in data and data["stock"] is not None:
        product.stock = max(0, int(data["stock"]))
        product.supplier_stock = product.stock

    recalculate_product_metrics(product, settings)
    db.commit()
    db.refresh(product)
    return {"product": _serialize_product_json(product)}


@app.delete("/api/products/{product_id}")
async def delete_product(product_id: int, db: Session = Depends(get_db)):
    product = db.get(Product, product_id)
    if product is None:
        raise HTTPException(status_code=404, detail="Produit introuvable")
    db.delete(product)
    db.commit()
    return {"deleted": True}


@app.post("/api/products/{product_id}/publish")
async def publish_single_product(product_id: int, db: Session = Depends(get_db)):
    product = db.get(Product, product_id)
    if product is None:
        raise HTTPException(status_code=404, detail="Produit introuvable")
    settings = ensure_settings(db)
    result = await publish_product(db, product, settings)
    return {"result": result, "product": _serialize_product_json(product)}


@app.post("/api/products/{product_id}/unpublish")
async def unpublish_single_product(product_id: int, db: Session = Depends(get_db)):
    product = db.get(Product, product_id)
    if product is None:
        raise HTTPException(status_code=404, detail="Produit introuvable")
    settings = ensure_settings(db)
    result = await unpublish_product(db, product, settings)
    return {"result": result, "product": _serialize_product_json(product)}


@app.post("/api/products/{product_id}/verify")
async def verify_single_product(product_id: int, db: Session = Depends(get_db)):
    product = db.get(Product, product_id)
    if product is None:
        raise HTTPException(status_code=404, detail="Produit introuvable")
    settings = ensure_settings(db)
    res = await verify_product_offers(db, product, settings)
    return {"verification": res, "product": _serialize_product_json(product)}


@app.post("/api/products/publish-ready")
async def publish_all_ready(db: Session = Depends(get_db)):
    settings = ensure_settings(db)
    summary = await bulk_publish_ready(db, settings)
    return summary


@app.post("/api/import/csv")
async def import_csv_products(
    file: Optional[UploadFile] = File(default=None),
    db: Session = Depends(get_db),
):
    settings = ensure_settings(db)
    if file is None or not file.filename:
        raise HTTPException(status_code=400, detail="Aucun fichier CSV fourni.")
    raw = await file.read()
    records = parse_csv_products(raw.decode("utf-8", errors="replace"), source_name=file.filename)

    touched: list[Product] = []
    created = 0
    for rec in records:
        prod, is_new = upsert_product_from_record(db, rec, settings)
        touched.append(prod)
        if is_new:
            created += 1
    db.commit()

    auto_published = await evaluate_auto_publish(db, touched, settings)
    return {"imported": len(touched), "created": created, "auto_published": auto_published}


@app.post("/api/import/json-feed")
async def import_json_feed(payload: JsonFeedImportPayload, db: Session = Depends(get_db)):
    settings = ensure_settings(db)
    feed_url = payload.feed_url.strip()
    if not feed_url.startswith(("http://", "https://")):
        raise HTTPException(status_code=400, detail="URL de flux JSON invalide (http/https requis).")

    try:
        connector = JsonFeedSupplierConnector(feed_url, payload.bearer_token)
        records = await connector.fetch_products()
    except Exception as exc:
        raise HTTPException(status_code=502, detail=f"Impossible de lire le flux fournisseur : {exc}")

    touched: list[Product] = []
    created = 0
    for rec in records:
        prod, is_new = upsert_product_from_record(db, rec, settings)
        touched.append(prod)
        if is_new:
            created += 1
    db.commit()

    auto_published = await evaluate_auto_publish(db, touched, settings)
    return {"imported": len(touched), "created": created, "auto_published": auto_published}


@app.post("/api/suppliers/sync")
async def sync_suppliers_now(only: Optional[str] = None, db: Session = Depends(get_db)):
    """Lance immédiatement la récupération des produits chez les fournisseurs configurés."""
    if only is not None and only not in PROVIDERS:
        raise HTTPException(status_code=404, detail="Fournisseur inconnu")
    settings = ensure_settings(db)
    if sync_lock.locked():
        raise HTTPException(status_code=409, detail="Une synchronisation est déjà en cours.")
    async with sync_lock:
        summary = await sync_suppliers(db, settings, only=only)
    if not summary["sources"]:
        raise HTTPException(status_code=400, detail="Aucun fournisseur configuré : ajoutez une clé API ou une URL de flux.")
    return summary


@app.post("/api/suppliers/{key}")
async def save_supplier_config(
    key: str,
    payload: ChannelCredentialsPayload,
    db: Session = Depends(get_db),
):
    cls = PROVIDERS.get(key)
    if cls is None:
        raise HTTPException(status_code=404, detail="Fournisseur inconnu")
    secret_keys = {f.key for f in cls.fields if f.is_secret}
    _store_config(db, supplier_config_key(key), payload, secret_keys, {f.key for f in cls.fields})

    stored = get_channel_configs_map(db).get(supplier_config_key(key), {})
    ok, message = await cls(stored).check()
    row = db.get(ChannelConfig, supplier_config_key(key))
    row.connection_ok = ok
    row.connection_message = message[:255]
    db.commit()
    return {"supplier": key, "connected": ok, "message": message}


@app.post("/api/protection/run")
async def run_protection_now(db: Session = Depends(get_db)):
    settings = ensure_settings(db)
    res = await run_stock_protection_cycle(db, settings)
    return res


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(
        "main:app",
        host=os.getenv("APP_HOST", "127.0.0.1"),
        port=int(os.getenv("APP_PORT", "8000")),
        reload=os.getenv("APP_RELOAD", "false").lower() == "true",
    )


# ---------------------------------------------------------------------------
# Mode affiliation : vitrine publique de liens affiliés (aucun paiement, aucun stock)
# ---------------------------------------------------------------------------
from affiliate import (  # noqa: E402
    AFFILIATE_CONFIG_KEY,
    AffiliateError,
    build_link,
    detect_source,
    ebay_search,
    is_http_url,
)
from models import AffiliateItem, CustomerOrder, SocialPost  # noqa: E402


class AffiliateItemPayload(BaseModel):
    title: str
    url: str
    image_url: str = ""
    price: Optional[float] = None
    currency: str = "EUR"
    source: str = ""
    external_id: str = ""
    already_affiliated: bool = False


def _affiliate_cfg(db: Session) -> dict[str, str]:
    return get_channel_configs_map(db).get(AFFILIATE_CONFIG_KEY, {}) or {}


def _ebay_cfg(db: Session) -> dict[str, str]:
    return get_channel_configs_map(db).get("ebay", {}) or {}


@app.get("/affiliation", response_class=HTMLResponse)
async def affiliation_admin(request: Request, db: Session = Depends(get_db)):
    cfg = _affiliate_cfg(db)
    items = db.query(AffiliateItem).order_by(AffiliateItem.id.desc()).all()
    return templates.TemplateResponse(
        request,
        "affiliation.html",
        {"request": request, "cfg": cfg, "items": items, "ebay_ready": bool(_ebay_cfg(db).get("EBAY_CLIENT_ID")),
         "social": {k: ("•••• enregistré" if k.endswith("TOKEN") and v else v) for k, v in get_channel_configs_map(db).get("social", {}).items()},
         "nets": social_configured(get_channel_configs_map(db).get("social", {})),
         "posts": db.query(SocialPost).order_by(SocialPost.id.desc()).limit(8).all()},
    )


@app.get("/vitrine", response_class=HTMLResponse)
async def vitrine(request: Request, db: Session = Depends(get_db)):
    items = db.query(AffiliateItem).order_by(AffiliateItem.id.desc()).all()
    cfg = _affiliate_cfg(db)
    return templates.TemplateResponse(
        request, "vitrine.html", {"request": request, "items": items, "site_name": cfg.get("SITE_NAME") or "Ma sélection"}
    )


@app.get("/go/{item_id}")
async def affiliate_redirect(item_id: int, db: Session = Depends(get_db)):
    item = db.get(AffiliateItem, item_id)
    if item is None or not is_http_url(item.url):
        raise HTTPException(status_code=404, detail="Lien introuvable")
    item.clicks += 1
    db.commit()
    return Response(status_code=307, headers={"Location": item.url, "Referrer-Policy": "no-referrer-when-downgrade"})


@app.post("/api/affiliate/settings")
async def affiliate_save_settings(payload: ChannelCredentialsPayload, db: Session = Depends(get_db)):
    _store_config(db, AFFILIATE_CONFIG_KEY, payload, set(), {"EBAY_CAMPAIGN_ID", "AMAZON_ASSOCIATE_TAG", "SITE_NAME"})
    return {"ok": True}


@app.get("/api/affiliate/search")
async def affiliate_search(q: str, db: Session = Depends(get_db)):
    if not q.strip():
        raise HTTPException(status_code=400, detail="Saisissez un mot-clé")
    try:
        items = await ebay_search(q.strip(), _affiliate_cfg(db), _ebay_cfg(db))
    except AffiliateError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except httpx.HTTPError as exc:
        raise HTTPException(status_code=502, detail=f"eBay injoignable : {exc}") from exc
    return {"items": items, "campaign_set": bool(_affiliate_cfg(db).get("EBAY_CAMPAIGN_ID"))}


@app.post("/api/affiliate/items")
async def affiliate_add_item(payload: AffiliateItemPayload, db: Session = Depends(get_db)):
    title = payload.title.strip()
    if not title:
        raise HTTPException(status_code=400, detail="Titre obligatoire")
    cfg = _affiliate_cfg(db)
    try:
        # Un lien déjà affilié (réseau Awin, lien eBay de la recherche…) est gardé tel quel.
        url = payload.url.strip() if payload.already_affiliated else build_link(payload.url, cfg)
    except AffiliateError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    if not is_http_url(url):
        raise HTTPException(status_code=400, detail="Lien invalide")
    source = payload.source or detect_source(url)
    ext = payload.external_id.strip() or None
    if ext and db.query(AffiliateItem).filter_by(source=source, external_id=ext).first():
        raise HTTPException(status_code=409, detail="Déjà dans la vitrine")
    item = AffiliateItem(
        title=title[:500], url=url, source=source, external_id=ext, image_url=payload.image_url.strip(),
        price=payload.price, currency=payload.currency or "EUR",
    )
    db.add(item)
    db.commit()
    return {"id": item.id}


@app.delete("/api/affiliate/items/{item_id}")
async def affiliate_delete_item(item_id: int, db: Session = Depends(get_db)):
    item = db.get(AffiliateItem, item_id)
    if item is None:
        raise HTTPException(status_code=404, detail="Introuvable")
    db.delete(item)
    db.commit()
    return {"ok": True}


# ---------------------------------------------------------------------------
# Commandes clients (import, fiche fournisseur, envoi du suivi)
# ---------------------------------------------------------------------------
from models import ORDER_ORDERED, ORDER_SHIPPED  # noqa: E402
from orders import OrderError, fetch_shopify_orders, fetch_woo_orders, order_view, push_tracking  # noqa: E402


class ManualOrderPayload(BaseModel):
    channel: str = "ebay"
    order_name: str
    nom: str
    adresse1: str
    adresse2: str = ""
    cp: str
    ville: str
    pays: str = "France"
    pays_code: str = "FR"
    tel: str = ""
    email: str = ""
    sku: str = ""
    titre: str
    qte: int = 1
    prix: float = 0.0


class TrackingPayload(BaseModel):
    carrier: str = ""
    tracking_number: str
    supplier_order_ref: str = ""


@app.get("/commandes", response_class=HTMLResponse)
async def orders_page(request: Request, db: Session = Depends(get_db)):
    rows = db.query(CustomerOrder).order_by(CustomerOrder.id.desc()).limit(200).all()
    return templates.TemplateResponse(request, "commandes.html", {"request": request, "orders": [order_view(db, o) for o in rows]})


@app.post("/api/orders/fetch")
async def orders_fetch(db: Session = Depends(get_db)):
    cfgs = get_channel_configs_map(db)
    out: dict[str, Any] = {"new": 0, "errors": []}
    for fn in (fetch_shopify_orders, fetch_woo_orders):
        try:
            out["new"] += await fn(db, cfgs)
        except (OrderError, httpx.HTTPError) as exc:
            db.rollback()
            out["errors"].append(str(exc))
    return out


@app.post("/api/orders/manual")
async def orders_manual(p: ManualOrderPayload, db: Session = Depends(get_db)):
    from orders import _save_order

    customer = {"nom": p.nom, "adresse1": p.adresse1, "adresse2": p.adresse2, "cp": p.cp, "ville": p.ville,
                "pays": p.pays, "pays_code": p.pays_code, "tel": p.tel, "email": p.email}
    lines = [{"sku": p.sku, "titre": p.titre, "qte": max(1, p.qte), "prix": p.prix}]
    if not _save_order(db, p.channel, p.order_name.strip(), p.order_name.strip(), customer, lines, p.prix * max(1, p.qte)):
        raise HTTPException(status_code=409, detail="Commande déjà enregistrée")
    db.commit()
    return {"ok": True}


@app.post("/api/orders/{order_id}/ordered")
async def order_mark_ordered(order_id: int, ref: str = "", db: Session = Depends(get_db)):
    o = db.get(CustomerOrder, order_id)
    if o is None:
        raise HTTPException(status_code=404, detail="Commande introuvable")
    o.status, o.supplier_order_ref = ORDER_ORDERED, ref.strip()
    db.commit()
    return {"ok": True}


@app.post("/api/orders/{order_id}/ship")
async def order_ship(order_id: int, p: TrackingPayload, db: Session = Depends(get_db)):
    o = db.get(CustomerOrder, order_id)
    if o is None:
        raise HTTPException(status_code=404, detail="Commande introuvable")
    if not p.tracking_number.strip():
        raise HTTPException(status_code=400, detail="Numéro de suivi obligatoire")
    o.carrier, o.tracking_number = p.carrier.strip(), p.tracking_number.strip()
    if p.supplier_order_ref.strip():
        o.supplier_order_ref = p.supplier_order_ref.strip()
    try:
        msg = await push_tracking(db, o, get_channel_configs_map(db))
    except (OrderError, httpx.HTTPError) as exc:
        o.last_error = str(exc)[:500]
        db.commit()
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    if o.channel not in ("shopify", "woocommerce"):
        o.status = ORDER_SHIPPED
        db.commit()
    return {"message": msg}


# ---------------------------------------------------------------------------
# Réseaux sociaux (publication automatique de la vitrine)
# ---------------------------------------------------------------------------
from social import NETWORKS, SOCIAL_CONFIG_KEY, SocialError, configured as social_configured, post_item  # noqa: E402


@app.post("/api/social/settings")
async def social_settings(payload: ChannelCredentialsPayload, db: Session = Depends(get_db)):
    keys = {"TELEGRAM_BOT_TOKEN", "TELEGRAM_CHAT_ID", "FACEBOOK_PAGE_ID", "FACEBOOK_PAGE_TOKEN", "PUBLIC_URL", "SOCIAL_AUTO", "SOCIAL_POSTS_PER_DAY"}
    _store_config(db, SOCIAL_CONFIG_KEY, payload, {"TELEGRAM_BOT_TOKEN", "FACEBOOK_PAGE_TOKEN"}, keys)
    return {"ok": True, "networks": social_configured(get_channel_configs_map(db).get(SOCIAL_CONFIG_KEY, {}))}


@app.post("/api/social/post/{item_id}")
async def social_post_now(item_id: int, network: str, db: Session = Depends(get_db)):
    cfg = get_channel_configs_map(db).get(SOCIAL_CONFIG_KEY, {})
    item = db.get(AffiliateItem, item_id)
    if item is None or network not in NETWORKS or network not in social_configured(cfg):
        raise HTTPException(status_code=400, detail="Produit ou réseau non configuré")
    try:
        msg = await post_item(network, item, cfg)
        ok = True
    except (SocialError, httpx.HTTPError) as exc:
        msg, ok = str(exc), False
    db.add(SocialPost(item_id=item.id, network=network, ok=ok, message=msg[:500]))
    db.commit()
    if not ok:
        raise HTTPException(status_code=502, detail=msg)
    return {"message": msg}


@app.get("/gains", response_class=HTMLResponse)
async def gains_page(request: Request):
    return templates.TemplateResponse(request, "gains.html", {"request": request})


@app.post("/api/orders/{order_id}/supplier")
async def order_at_supplier(order_id: int, confirm: bool = False, db: Session = Depends(get_db)):
    """confirm=false : vérification sans dépense (BigBuy). confirm=true : passe réellement la commande fournisseur."""
    from fulfill import FulfillError, preview_or_order

    o = db.get(CustomerOrder, order_id)
    if o is None:
        raise HTTPException(status_code=404, detail="Commande introuvable")
    if confirm and o.supplier_order_ref:
        raise HTTPException(status_code=409, detail="Déjà commandée chez le fournisseur : " + o.supplier_order_ref)
    try:
        return await preview_or_order(db, o, get_channel_configs_map(db), confirm)
    except FulfillError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
