"""Module de publication multi-canaux (Shopify, WooCommerce, eBay, Amazon SP-API)."""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Literal, Optional
from urllib.parse import quote

import httpx

from models import ChannelOffer, Product


def is_valid_gtin(code: str) -> bool:
    """Valide un code EAN-8, UPC-A (12), EAN-13 ou GTIN-14 avec cle de controle GS1."""
    cleaned = re.sub(r"[\s-]+", "", (code or "").strip())
    if not cleaned.isdigit() or len(cleaned) not in (8, 12, 13, 14):
        return False

    digits = [int(ch) for ch in cleaned]
    check_digit = digits[-1]
    body = digits[:-1]

    # Ponderation GS1 de droite a gauche : x3, x1, x3, x1...
    total = 0
    for idx, val in enumerate(reversed(body)):
        weight = 3 if idx % 2 == 0 else 1
        total += val * weight

    expected = (10 - (total % 10)) % 10
    return check_digit == expected


@dataclass
class ValidationResult:
    """Resultat de validation pre-publication d'un produit."""

    is_valid: bool
    errors: list[str] = field(default_factory=list)

    @property
    def error_summary(self) -> str:
        return " | ".join(self.errors)


@dataclass
class PublishResult:
    """Resultat normalise d'une operation API sur un canal de vente."""

    success: bool
    channel: str
    action: str
    is_dry_run: bool
    message: str
    external_listing_id: str = ""
    external_inventory_id: str = ""
    external_url: str = ""
    endpoint: str = ""
    http_status: Optional[int] = None
    payload_sent: dict[str, Any] = field(default_factory=dict)
    raw_response: dict[str, Any] = field(default_factory=dict)


@dataclass
class ConnectionStatus:
    """Etat de sante / configuration d'une connexion API."""

    channel: str
    configured: bool
    connected: bool
    message: str


def _extract_api_error(response: httpx.Response) -> str:
    """Extrait un message d'erreur lisible depuis les reponses JSON des plateformes."""
    try:
        data = response.json()
    except ValueError:
        text = response.text.strip()
        return f"HTTP {response.status_code}: {text[:300] or 'Réponse vide'}"

    if isinstance(data, dict):
        # WooCommerce / generic
        if isinstance(data.get("message"), str) and data["message"].strip():
            code = data.get("code")
            prefix = f"[{code}] " if code else ""
            return f"HTTP {response.status_code} - {prefix}{data['message']}"

        # Shopify / eBay / Amazon
        errors = data.get("errors")
        if isinstance(errors, list) and errors:
            first = errors[0]
            if isinstance(first, dict):
                msg = first.get("message") or first.get("detail") or json.dumps(first, ensure_ascii=False)
                err_code = first.get("code") or first.get("errorId")
                prefix = f"[{err_code}] " if err_code else ""
                return f"HTTP {response.status_code} - {prefix}{msg}"
            return f"HTTP {response.status_code} - {first}"

        if isinstance(errors, dict):
            return f"HTTP {response.status_code} - {json.dumps(errors, ensure_ascii=False)}"

        if isinstance(data.get("error_description"), str):
            return f"HTTP {response.status_code} - {data['error_description']}"

    return f"HTTP {response.status_code} - {json.dumps(data, ensure_ascii=False)[:300]}"


class BasePublisher(ABC):
    """Classe abstraite commune a tous les connecteurs de publication."""

    channel_name: str = "base"
    requires_ean: bool = True

    def __init__(self, dry_run: bool = True, timeout: float = 20.0) -> None:
        self.dry_run = dry_run
        self.timeout = timeout

    def validate_product(self, product: Product) -> ValidationResult:
        """Validation pre-publication stricte avant appel API."""
        errors: list[str] = []

        title = (product.title or "").strip()
        if len(title) < 3 or len(title) > 255:
            errors.append("Titre invalide (3 à 255 caractères requis).")

        image_url = (product.image_url or "").strip()
        if not (image_url.startswith("http://") or image_url.startswith("https://")):
            errors.append("Au moins une image valide (URL http/https) est requise.")

        if int(product.stock or 0) <= 0:
            errors.append("Stock positif requis (stock > 0).")

        sell_price = float(product.sell_price or 0.0)
        total_cost = float(product.total_cost or 0.0)
        net_profit = float(product.net_profit or 0.0)
        if sell_price <= 0 or sell_price <= total_cost or net_profit <= 0:
            errors.append(
                f"Prix non rentable (vente {sell_price:.2f} € <= coût {total_cost:.2f} € ou profit net {net_profit:.2f} € <= 0)."
            )

        ean = (product.ean or "").strip()
        if self.requires_ean:
            if not ean:
                errors.append(f"Code EAN/UPC obligatoire pour {self.channel_name.upper()} (manquant).")
            elif not is_valid_gtin(ean):
                errors.append(f"Code EAN/UPC invalide ({ean}) pour {self.channel_name.upper()}.")
        elif ean and not is_valid_gtin(ean):
            errors.append(f"Code EAN/UPC fourni invalide ({ean}).")

        return ValidationResult(is_valid=len(errors) == 0, errors=errors)

    @abstractmethod
    async def publish_listing(
        self, product: Product, offer: Optional[ChannelOffer] = None
    ) -> PublishResult:
        """Cree ou met a jour une annonce sur la plateforme cible."""

    @abstractmethod
    async def update_stock_price(self, offer: ChannelOffer) -> PublishResult:
        """Met a jour le stock et le prix d'une annonce existante."""

    @abstractmethod
    async def unpublish_listing(self, offer: ChannelOffer) -> PublishResult:
        """Depublie ou passe en brouillon/stock nul une annonce existante."""

    @abstractmethod
    async def check_connection(self) -> ConnectionStatus:
        """Verifie que les identifiants API sont configures et valides."""

    @abstractmethod
    async def verify_listing(self, offer: ChannelOffer) -> PublishResult:
        """Verifie en direct aupres de l'API distante que l'annonce existe et recupere son URL/etat reel."""


class ShopifyPublisher(BasePublisher):
    """Connecteur officiel Shopify Admin REST API (2024-10)."""

    channel_name = "shopify"
    requires_ean = False

    def __init__(
        self,
        store_domain: Optional[str] = None,
        access_token: Optional[str] = None,
        api_version: Optional[str] = None,
        dry_run: bool = True,
        timeout: float = 20.0,
    ) -> None:
        super().__init__(dry_run=dry_run, timeout=timeout)
        self.store_domain = (store_domain or os.getenv("SHOPIFY_STORE_DOMAIN", "")).strip()
        self.store_domain = self.store_domain.replace("https://", "").replace("http://", "").rstrip("/")
        self.access_token = (access_token or os.getenv("SHOPIFY_ACCESS_TOKEN", "")).strip()
        self.api_version = (api_version or os.getenv("SHOPIFY_API_VERSION", "2024-10")).strip()

    @property
    def is_configured(self) -> bool:
        return bool(self.store_domain and self.access_token)

    def _base_url(self) -> str:
        return f"https://{self.store_domain}/admin/api/{self.api_version}"

    def _headers(self) -> dict[str, str]:
        return {
            "X-Shopify-Access-Token": self.access_token,
            "Content-Type": "application/json",
            "Accept": "application/json",
        }

    def _build_product_payload(self, product: Product) -> dict[str, Any]:
        variant: dict[str, Any] = {
            "sku": product.sku,
            "price": f"{product.sell_price:.2f}",
            "inventory_management": "shopify",
            "inventory_quantity": int(product.stock),
            "requires_shipping": True,
        }
        if product.ean:
            variant["barcode"] = product.ean.strip()

        return {
            "product": {
                "title": product.title.strip(),
                "body_html": product.description or product.title,
                "vendor": product.source_name or "Catalogue",
                "product_type": product.category or "Général",
                "status": "active",
                "images": [{"src": product.image_url.strip()}],
                "variants": [variant],
            }
        }

    async def check_connection(self) -> ConnectionStatus:
        if not self.is_configured:
            return ConnectionStatus(
                channel=self.channel_name,
                configured=False,
                connected=False,
                message="Clés manquantes (SHOPIFY_STORE_DOMAIN / SHOPIFY_ACCESS_TOKEN)",
            )
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.get(f"{self._base_url()}/shop.json", headers=self._headers())
            if resp.status_code == 200:
                shop_name = resp.json().get("shop", {}).get("name", self.store_domain)
                return ConnectionStatus(
                    channel=self.channel_name,
                    configured=True,
                    connected=True,
                    message=f"Connecté à {shop_name}",
                )
            return ConnectionStatus(
                channel=self.channel_name,
                configured=True,
                connected=False,
                message=_extract_api_error(resp),
            )
        except httpx.HTTPError as exc:
            return ConnectionStatus(
                channel=self.channel_name,
                configured=True,
                connected=False,
                message=f"Erreur réseau Shopify: {exc}",
            )

    async def publish_listing(
        self, product: Product, offer: Optional[ChannelOffer] = None
    ) -> PublishResult:
        validation = self.validate_product(product)
        if not validation.is_valid:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="publish",
                is_dry_run=self.dry_run,
                message=validation.error_summary,
            )

        payload = self._build_product_payload(product)

        if self.dry_run:
            fake_id = offer.external_listing_id if offer and offer.external_listing_id else f"sim-shp-{uuid.uuid4().hex[:8]}"
            fake_var = offer.external_inventory_id if offer and offer.external_inventory_id else f"sim-var-{uuid.uuid4().hex[:8]}"
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="publish",
                is_dry_run=True,
                external_listing_id=fake_id,
                external_inventory_id=fake_var,
                external_url="",
                message=f"[SIMULATION] Produit prêt pour Shopify (POST /admin/api/{self.api_version}/products.json)",
                payload_sent=payload,
            )

        if not self.is_configured:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="publish",
                is_dry_run=False,
                message="Shopify non configuré : renseignez SHOPIFY_STORE_DOMAIN et SHOPIFY_ACCESS_TOKEN.",
                payload_sent=payload,
            )

        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                if offer and offer.external_listing_id and not offer.external_listing_id.startswith("sim-"):
                    payload["product"]["id"] = int(offer.external_listing_id)
                    resp = await client.put(
                        f"{self._base_url()}/products/{offer.external_listing_id}.json",
                        headers=self._headers(),
                        json=payload,
                    )
                else:
                    resp = await client.post(
                        f"{self._base_url()}/products.json",
                        headers=self._headers(),
                        json=payload,
                    )

            if resp.status_code not in (200, 201):
                return PublishResult(
                    success=False,
                    channel=self.channel_name,
                    action="publish",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    message=f"Shopify API: {_extract_api_error(resp)}",
                    payload_sent=payload,
                )

            data = resp.json().get("product", {})
            variants = data.get("variants") or []
            variant_id = str(variants[0].get("id", "")) if variants else ""
            inventory_item_id = str(variants[0].get("inventory_item_id", "")) if variants else ""
            prod_id = str(data.get("id", ""))
            handle = data.get("handle", "")

            # Shopify 2024-10 : synchroniser explicitement le niveau de stock via InventoryLevel API
            if inventory_item_id:
                await self._set_shopify_inventory(inventory_item_id, int(product.stock))

            ext_inv = f"{variant_id}:{inventory_item_id}" if inventory_item_id else variant_id
            live_url = (
                f"https://{self.store_domain}/products/{handle}"
                if handle
                else f"https://{self.store_domain}/admin/products/{prod_id}"
            )
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="publish",
                is_dry_run=False,
                http_status=resp.status_code,
                external_listing_id=prod_id,
                external_inventory_id=ext_inv,
                external_url=live_url,
                message=f"Publié sur Shopify (ID {prod_id})",
                payload_sent=payload,
                raw_response=data,
            )
        except httpx.HTTPError as exc:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="publish",
                is_dry_run=False,
                message=f"Erreur réseau Shopify: {exc}",
                payload_sent=payload,
            )

    async def _set_shopify_inventory(self, inventory_item_id: str, quantity: int) -> Optional[str]:
        """Met a jour le stock reel sur le premier emplacement Shopify actif."""
        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                loc_resp = await client.get(
                    f"{self._base_url()}/locations.json",
                    headers=self._headers(),
                )
                if loc_resp.status_code != 200:
                    return _extract_api_error(loc_resp)
                locations = loc_resp.json().get("locations") or []
                if not locations:
                    return "Aucun emplacement (Location) Shopify trouvé."
                location_id = locations[0]["id"]
                set_resp = await client.post(
                    f"{self._base_url()}/inventory_levels/set.json",
                    headers=self._headers(),
                    json={
                        "location_id": location_id,
                        "inventory_item_id": int(inventory_item_id),
                        "available": int(quantity),
                    },
                )
                if set_resp.status_code not in (200, 201):
                    return _extract_api_error(set_resp)
        except httpx.HTTPError as exc:
            return str(exc)
        return None

    async def update_stock_price(self, offer: ChannelOffer) -> PublishResult:
        product = offer.product
        raw_inv = offer.external_inventory_id or ""
        variant_id, _, inventory_item_id = raw_inv.partition(":")
        payload = {
            "variant": {
                "id": variant_id or None,
                "sku": product.sku,
                "price": f"{product.sell_price:.2f}",
            }
        }
        if self.dry_run or offer.external_listing_id.startswith("sim-"):
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="stock_sync",
                is_dry_run=True,
                external_listing_id=offer.external_listing_id,
                message=f"[SIMULATION] Stock ({product.stock}) & prix ({product.sell_price:.2f} €) mis à jour sur Shopify.",
                payload_sent=payload,
            )

        if not self.is_configured or not offer.external_listing_id:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="stock_sync",
                is_dry_run=False,
                message="Impossible de synchroniser Shopify : configuration ou ID produit manquant.",
            )

        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                if variant_id:
                    resp = await client.put(
                        f"{self._base_url()}/variants/{variant_id}.json",
                        headers=self._headers(),
                        json=payload,
                    )
                else:
                    resp = await client.put(
                        f"{self._base_url()}/products/{offer.external_listing_id}.json",
                        headers=self._headers(),
                        json={"product": {"id": offer.external_listing_id, "variants": [payload["variant"]]}},
                    )
            if resp.status_code not in (200, 201):
                return PublishResult(
                    success=False,
                    channel=self.channel_name,
                    action="stock_sync",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    message=f"Shopify sync: {_extract_api_error(resp)}",
                    payload_sent=payload,
                )

            if inventory_item_id:
                inv_err = await self._set_shopify_inventory(inventory_item_id, int(product.stock))
                if inv_err:
                    return PublishResult(
                        success=False,
                        channel=self.channel_name,
                        action="stock_sync",
                        is_dry_run=False,
                        message=f"Shopify stock sync: {inv_err}",
                    )

            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="stock_sync",
                is_dry_run=False,
                http_status=resp.status_code,
                external_listing_id=offer.external_listing_id,
                message=f"Stock Shopify mis à jour ({product.stock})",
                payload_sent=payload,
            )
        except httpx.HTTPError as exc:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="stock_sync",
                is_dry_run=False,
                message=f"Erreur réseau Shopify sync: {exc}",
            )

    async def unpublish_listing(self, offer: ChannelOffer) -> PublishResult:
        payload = {"product": {"id": offer.external_listing_id, "status": "draft"}}
        if self.dry_run or not offer.external_listing_id or offer.external_listing_id.startswith("sim-"):
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="unpublish",
                is_dry_run=True,
                external_listing_id=offer.external_listing_id,
                message="[SIMULATION] Annonce passée en brouillon sur Shopify.",
                payload_sent=payload,
            )

        if not self.is_configured:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="unpublish",
                is_dry_run=False,
                message="Shopify non configuré.",
            )

        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                resp = await client.put(
                    f"{self._base_url()}/products/{offer.external_listing_id}.json",
                    headers=self._headers(),
                    json=payload,
                )
            if resp.status_code not in (200, 201):
                return PublishResult(
                    success=False,
                    channel=self.channel_name,
                    action="unpublish",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    message=f"Shopify dépublication: {_extract_api_error(resp)}",
                )
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="unpublish",
                is_dry_run=False,
                http_status=resp.status_code,
                external_listing_id=offer.external_listing_id,
                message="Annonce dépubliée (brouillon) sur Shopify.",
                payload_sent=payload,
            )
        except httpx.HTTPError as exc:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="unpublish",
                is_dry_run=False,
                message=f"Erreur réseau Shopify dépublication: {exc}",
            )

    async def verify_listing(self, offer: ChannelOffer) -> PublishResult:
        if not offer.external_listing_id or offer.external_listing_id.startswith("sim-"):
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="verify",
                is_dry_run=offer.is_dry_run,
                message="Aucune annonce réelle Shopify associée (publiez d'abord en mode Publication Réelle).",
            )
        if not self.is_configured:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="verify",
                is_dry_run=False,
                message="Shopify non configuré.",
            )
        endpoint = f"{self._base_url()}/products/{offer.external_listing_id}.json"
        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                resp = await client.get(endpoint, headers=self._headers())
            if resp.status_code != 200:
                return PublishResult(
                    success=False,
                    channel=self.channel_name,
                    action="verify",
                    is_dry_run=False,
                    endpoint=f"GET {endpoint}",
                    http_status=resp.status_code,
                    message=f"Vérification Shopify: {_extract_api_error(resp)}",
                )
            data = resp.json().get("product", {})
            handle = data.get("handle", "")
            prod_id = str(data.get("id", offer.external_listing_id))
            live_url = (
                f"https://{self.store_domain}/products/{handle}"
                if handle
                else f"https://{self.store_domain}/admin/products/{prod_id}"
            )
            status_val = data.get("status", "unknown")
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="verify",
                is_dry_run=False,
                endpoint=f"GET {endpoint}",
                http_status=resp.status_code,
                external_listing_id=prod_id,
                external_url=live_url,
                message=f"Vérifié en direct sur Shopify (ID {prod_id}, statut={status_val})",
                raw_response=data,
            )
        except httpx.HTTPError as exc:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="verify",
                is_dry_run=False,
                endpoint=f"GET {endpoint}",
                message=f"Erreur réseau vérification Shopify: {exc}",
            )


class WooCommercePublisher(BasePublisher):
    """Connecteur officiel WooCommerce REST API v3."""

    channel_name = "woocommerce"
    requires_ean = False

    def __init__(
        self,
        site_url: Optional[str] = None,
        consumer_key: Optional[str] = None,
        consumer_secret: Optional[str] = None,
        dry_run: bool = True,
        timeout: float = 20.0,
    ) -> None:
        super().__init__(dry_run=dry_run, timeout=timeout)
        self.site_url = (site_url or os.getenv("WOOCOMMERCE_SITE_URL", "")).strip().rstrip("/")
        self.consumer_key = (consumer_key or os.getenv("WOOCOMMERCE_CONSUMER_KEY", "")).strip()
        self.consumer_secret = (consumer_secret or os.getenv("WOOCOMMERCE_CONSUMER_SECRET", "")).strip()

    @property
    def is_configured(self) -> bool:
        return bool(self.site_url and self.consumer_key and self.consumer_secret)

    def _endpoint(self, path: str) -> str:
        return f"{self.site_url}/wp-json/wc/v3/{path.lstrip('/')}"

    def _auth(self) -> tuple[str, str]:
        return (self.consumer_key, self.consumer_secret)

    def _build_payload(self, product: Product) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "name": product.title.strip(),
            "type": "simple",
            "regular_price": f"{product.sell_price:.2f}",
            "description": product.description or product.title,
            "short_description": product.category or "",
            "sku": product.sku,
            "manage_stock": True,
            "stock_quantity": int(product.stock),
            "stock_status": "instock" if product.stock > 0 else "outofstock",
            "status": "publish",
            "images": [{"src": product.image_url.strip()}],
        }
        if product.ean:
            payload["meta_data"] = [{"key": "_ean", "value": product.ean.strip()}]
        return payload

    async def check_connection(self) -> ConnectionStatus:
        if not self.is_configured:
            return ConnectionStatus(
                channel=self.channel_name,
                configured=False,
                connected=False,
                message="Clés manquantes (WOOCOMMERCE_SITE_URL / CONSUMER_KEY / CONSUMER_SECRET)",
            )
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                resp = await client.get(
                    self._endpoint("products"),
                    params={"per_page": 1},
                    auth=self._auth(),
                )
            if resp.status_code == 200:
                return ConnectionStatus(
                    channel=self.channel_name,
                    configured=True,
                    connected=True,
                    message=f"Connecté à {self.site_url}",
                )
            return ConnectionStatus(
                channel=self.channel_name,
                configured=True,
                connected=False,
                message=_extract_api_error(resp),
            )
        except httpx.HTTPError as exc:
            return ConnectionStatus(
                channel=self.channel_name,
                configured=True,
                connected=False,
                message=f"Erreur réseau WooCommerce: {exc}",
            )

    async def publish_listing(
        self, product: Product, offer: Optional[ChannelOffer] = None
    ) -> PublishResult:
        validation = self.validate_product(product)
        if not validation.is_valid:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="publish",
                is_dry_run=self.dry_run,
                message=validation.error_summary,
            )

        payload = self._build_payload(product)

        if self.dry_run:
            fake_id = offer.external_listing_id if offer and offer.external_listing_id else f"sim-woo-{uuid.uuid4().hex[:8]}"
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="publish",
                is_dry_run=True,
                external_listing_id=fake_id,
                external_url="",
                message="[SIMULATION] Produit prêt pour WooCommerce (POST /wp-json/wc/v3/products)",
                payload_sent=payload,
            )

        if not self.is_configured:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="publish",
                is_dry_run=False,
                message="WooCommerce non configuré : renseignez SITE_URL, CONSUMER_KEY et CONSUMER_SECRET.",
                payload_sent=payload,
            )

        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                if offer and offer.external_listing_id and not offer.external_listing_id.startswith("sim-"):
                    resp = await client.put(
                        self._endpoint(f"products/{offer.external_listing_id}"),
                        auth=self._auth(),
                        json=payload,
                    )
                else:
                    resp = await client.post(
                        self._endpoint("products"),
                        auth=self._auth(),
                        json=payload,
                    )

            if resp.status_code not in (200, 201):
                return PublishResult(
                    success=False,
                    channel=self.channel_name,
                    action="publish",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    message=f"WooCommerce API: {_extract_api_error(resp)}",
                    payload_sent=payload,
                )

            data = resp.json()
            prod_id = str(data.get("id", ""))
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="publish",
                is_dry_run=False,
                http_status=resp.status_code,
                external_listing_id=prod_id,
                external_url=str(data.get("permalink", "")),
                message=f"Publié sur WooCommerce (ID {prod_id})",
                payload_sent=payload,
                raw_response=data,
            )
        except httpx.HTTPError as exc:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="publish",
                is_dry_run=False,
                message=f"Erreur réseau WooCommerce: {exc}",
                payload_sent=payload,
            )

    async def update_stock_price(self, offer: ChannelOffer) -> PublishResult:
        product = offer.product
        payload = {
            "regular_price": f"{product.sell_price:.2f}",
            "manage_stock": True,
            "stock_quantity": int(product.stock),
            "stock_status": "instock" if product.stock > 0 else "outofstock",
        }
        if self.dry_run or offer.external_listing_id.startswith("sim-"):
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="stock_sync",
                is_dry_run=True,
                external_listing_id=offer.external_listing_id,
                message=f"[SIMULATION] Stock ({product.stock}) & prix ({product.sell_price:.2f} €) mis à jour sur WooCommerce.",
                payload_sent=payload,
            )

        if not self.is_configured or not offer.external_listing_id:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="stock_sync",
                is_dry_run=False,
                message="WooCommerce non configuré ou ID produit manquant.",
            )

        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                resp = await client.put(
                    self._endpoint(f"products/{offer.external_listing_id}"),
                    auth=self._auth(),
                    json=payload,
                )
            if resp.status_code not in (200, 201):
                return PublishResult(
                    success=False,
                    channel=self.channel_name,
                    action="stock_sync",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    message=f"WooCommerce sync: {_extract_api_error(resp)}",
                    payload_sent=payload,
                )
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="stock_sync",
                is_dry_run=False,
                http_status=resp.status_code,
                external_listing_id=offer.external_listing_id,
                message=f"Stock WooCommerce mis à jour ({product.stock})",
                payload_sent=payload,
            )
        except httpx.HTTPError as exc:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="stock_sync",
                is_dry_run=False,
                message=f"Erreur réseau WooCommerce sync: {exc}",
            )

    async def unpublish_listing(self, offer: ChannelOffer) -> PublishResult:
        payload = {"status": "draft", "stock_quantity": 0, "stock_status": "outofstock"}
        if self.dry_run or not offer.external_listing_id or offer.external_listing_id.startswith("sim-"):
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="unpublish",
                is_dry_run=True,
                external_listing_id=offer.external_listing_id,
                message="[SIMULATION] Annonce passée en brouillon sur WooCommerce.",
                payload_sent=payload,
            )

        if not self.is_configured:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="unpublish",
                is_dry_run=False,
                message="WooCommerce non configuré.",
            )

        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                resp = await client.put(
                    self._endpoint(f"products/{offer.external_listing_id}"),
                    auth=self._auth(),
                    json=payload,
                )
            if resp.status_code not in (200, 201):
                return PublishResult(
                    success=False,
                    channel=self.channel_name,
                    action="unpublish",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    message=f"WooCommerce dépublication: {_extract_api_error(resp)}",
                )
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="unpublish",
                is_dry_run=False,
                http_status=resp.status_code,
                external_listing_id=offer.external_listing_id,
                message="Annonce dépubliée (brouillon) sur WooCommerce.",
                payload_sent=payload,
            )
        except httpx.HTTPError as exc:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="unpublish",
                is_dry_run=False,
                message=f"Erreur réseau WooCommerce dépublication: {exc}",
            )

    async def verify_listing(self, offer: ChannelOffer) -> PublishResult:
        if not offer.external_listing_id or offer.external_listing_id.startswith("sim-"):
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="verify",
                is_dry_run=offer.is_dry_run,
                message="Aucune annonce réelle WooCommerce associée (publiez d'abord en mode Publication Réelle).",
            )
        if not self.is_configured:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="verify",
                is_dry_run=False,
                message="WooCommerce non configuré.",
            )
        endpoint = self._endpoint(f"products/{offer.external_listing_id}")
        try:
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                resp = await client.get(endpoint, auth=self._auth())
            if resp.status_code != 200:
                return PublishResult(
                    success=False,
                    channel=self.channel_name,
                    action="verify",
                    is_dry_run=False,
                    endpoint=f"GET {endpoint}",
                    http_status=resp.status_code,
                    message=f"Vérification WooCommerce: {_extract_api_error(resp)}",
                )
            data = resp.json()
            prod_id = str(data.get("id", offer.external_listing_id))
            permalink = str(data.get("permalink", ""))
            status_val = data.get("status", "unknown")
            return PublishResult(
                success=True,
                channel=self.channel_name,
                action="verify",
                is_dry_run=False,
                endpoint=f"GET {endpoint}",
                http_status=resp.status_code,
                external_listing_id=prod_id,
                external_url=permalink,
                message=f"Vérifié en direct sur WooCommerce (ID {prod_id}, statut={status_val})",
                raw_response=data,
            )
        except httpx.HTTPError as exc:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="verify",
                is_dry_run=False,
                endpoint=f"GET {endpoint}",
                message=f"Erreur réseau vérification WooCommerce: {exc}",
            )


class MarketplaceApiPublisher(BasePublisher):
    """Connecteur officiel unifie pour eBay Inventory API et Amazon SP-API (OAuth2 + refresh)."""

    requires_ean = True

    def __init__(
        self,
        marketplace: Literal["ebay", "amazon"] = "ebay",
        dry_run: bool = True,
        timeout: float = 25.0,
        config_overrides: Optional[dict[str, str]] = None,
    ) -> None:
        super().__init__(dry_run=dry_run, timeout=timeout)
        if marketplace not in ("ebay", "amazon"):
            raise ValueError(f"Marketplace non supportée : {marketplace}")
        self.marketplace: Literal["ebay", "amazon"] = marketplace
        self.channel_name = marketplace
        self.overrides = config_overrides or {}

        self._access_token: str = ""
        self._token_expires_at: float = 0.0
        self._token_lock = asyncio.Lock()

    def _cfg(self, key: str, default: str = "") -> str:
        if key in self.overrides and self.overrides[key] is not None:
            return str(self.overrides[key]).strip()
        return os.getenv(key, default).strip()

    @property
    def is_configured(self) -> bool:
        if self.marketplace == "ebay":
            return bool(
                self._cfg("EBAY_CLIENT_ID")
                and self._cfg("EBAY_CLIENT_SECRET")
                and self._cfg("EBAY_REFRESH_TOKEN")
            )
        return bool(
            self._cfg("AMAZON_SELLER_ID")
            and self._cfg("AMAZON_LWA_CLIENT_ID")
            and self._cfg("AMAZON_LWA_CLIENT_SECRET")
            and self._cfg("AMAZON_LWA_REFRESH_TOKEN")
        )

    def _ebay_base_url(self) -> str:
        env = self._cfg("EBAY_ENV", "sandbox").lower()
        return "https://api.ebay.com" if env == "production" else "https://api.sandbox.ebay.com"

    def _amazon_base_url(self) -> str:
        region = self._cfg("AMAZON_REGION", "eu").lower()
        sandbox = self._cfg("AMAZON_SANDBOX", "true").lower() == "true"
        hosts = {
            "na": "sellingpartnerapi-na.amazon.com",
            "eu": "sellingpartnerapi-eu.amazon.com",
            "fe": "sellingpartnerapi-fe.amazon.com",
        }
        host = hosts.get(region, hosts["eu"])
        if sandbox:
            host = f"sandbox.{host}"
        return f"https://{host}"

    async def ensure_access_token(self, force_refresh: bool = False) -> str:
        """Rafraichit automatiquement le token OAuth2 si expire ou manquant."""
        async with self._token_lock:
            now = time.time()
            if not force_refresh and self._access_token and now < (self._token_expires_at - 60):
                return self._access_token

            if self.marketplace == "ebay":
                return await self._refresh_ebay_token()
            return await self._refresh_amazon_lwa_token()

    async def _refresh_ebay_token(self) -> str:
        token_url = f"{self._ebay_base_url()}/identity/v1/oauth2/token"
        scopes = "https://api.ebay.com/oauth/api_scope/sell.inventory https://api.ebay.com/oauth/api_scope/sell.account"
        async with httpx.AsyncClient(timeout=self.timeout) as client:
            resp = await client.post(
                token_url,
                auth=(self._cfg("EBAY_CLIENT_ID"), self._cfg("EBAY_CLIENT_SECRET")),
                data={
                    "grant_type": "refresh_token",
                    "refresh_token": self._cfg("EBAY_REFRESH_TOKEN"),
                    "scope": scopes,
                },
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
        if resp.status_code != 200:
            raise RuntimeError(f"OAuth2 eBay refresh échoué : {_extract_api_error(resp)}")

        payload = resp.json()
        self._access_token = payload["access_token"]
        self._token_expires_at = time.time() + float(payload.get("expires_in", 7200))
        return self._access_token

    async def _refresh_amazon_lwa_token(self) -> str:
        lwa_url = "https://api.amazon.com/auth/o2/token"
        async with httpx.AsyncClient(timeout=self.timeout) as client:
            resp = await client.post(
                lwa_url,
                data={
                    "grant_type": "refresh_token",
                    "refresh_token": self._cfg("AMAZON_LWA_REFRESH_TOKEN"),
                    "client_id": self._cfg("AMAZON_LWA_CLIENT_ID"),
                    "client_secret": self._cfg("AMAZON_LWA_CLIENT_SECRET"),
                },
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
        if resp.status_code != 200:
            raise RuntimeError(f"OAuth2 Amazon LWA refresh échoué : {_extract_api_error(resp)}")

        payload = resp.json()
        self._access_token = payload["access_token"]
        self._token_expires_at = time.time() + float(payload.get("expires_in", 3600))
        return self._access_token

    def _build_ebay_payloads(self, product: Product) -> tuple[dict[str, Any], dict[str, Any]]:
        ean_clean = re.sub(r"[\s-]+", "", product.ean.strip())
        inventory_item_payload = {
            "availability": {
                "shipToLocationAvailability": {
                    "quantity": int(product.stock),
                }
            },
            "condition": "NEW",
            "product": {
                "title": product.title.strip()[:80],
                "description": product.description or product.title,
                "imageUrls": [product.image_url.strip()],
                "ean": [ean_clean],
            },
        }
        offer_payload: dict[str, Any] = {
            "sku": product.sku,
            "marketplaceId": self._cfg("EBAY_MARKETPLACE_ID", "EBAY_FR"),
            "format": "FIXED_PRICE",
            "availableQuantity": int(product.stock),
            "listingDescription": product.description or product.title,
            "pricingSummary": {
                "price": {
                    "value": f"{product.sell_price:.2f}",
                    "currency": "EUR",
                }
            },
            "merchantLocationKey": self._cfg("EBAY_MERCHANT_LOCATION_KEY", "default_warehouse"),
            "listingPolicies": {
                "paymentPolicyId": self._cfg("EBAY_PAYMENT_POLICY_ID"),
                "returnPolicyId": self._cfg("EBAY_RETURN_POLICY_ID"),
                "fulfillmentPolicyId": self._cfg("EBAY_FULFILLMENT_POLICY_ID"),
            },
        }
        cat_id = self._cfg("EBAY_CATEGORY_ID")
        if cat_id:
            offer_payload["categoryId"] = cat_id
        elif (product.category or "").strip().isdigit():
            offer_payload["categoryId"] = product.category.strip()
        return inventory_item_payload, offer_payload

    def _ebay_listing_url(self, listing_id: str) -> str:
        if not listing_id:
            return ""
        if self._cfg("EBAY_ENV", "sandbox").lower() != "production":
            return f"https://www.sandbox.ebay.com/itm/{listing_id}"
        domains = {
            "EBAY_FR": "www.ebay.fr",
            "EBAY_DE": "www.ebay.de",
            "EBAY_GB": "www.ebay.co.uk",
            "EBAY_UK": "www.ebay.co.uk",
            "EBAY_ES": "www.ebay.es",
            "EBAY_IT": "www.ebay.it",
            "EBAY_US": "www.ebay.com",
        }
        domain = domains.get(self._cfg("EBAY_MARKETPLACE_ID", "EBAY_FR").upper(), "www.ebay.fr")
        return f"https://{domain}/itm/{listing_id}"

    def _amazon_domain(self) -> str:
        domains = {
            "A13V1IB3VIYZZH": "www.amazon.fr",
            "A1PA6795UKMFR9": "www.amazon.de",
            "A1F83G8C2ARO7P": "www.amazon.co.uk",
            "APJ6JRA9NG5V4": "www.amazon.it",
            "A1RKKUPIHCS9HS": "www.amazon.es",
            "ATVPDKIKX0DER": "www.amazon.com",
        }
        return domains.get(self._cfg("AMAZON_MARKETPLACE_ID", "A13V1IB3VIYZZH").upper(), "www.amazon.fr")

    async def _resolve_ebay_policies_and_category(
        self,
        client: httpx.AsyncClient,
        base: str,
        headers: dict[str, str],
        offer_payload: dict[str, Any],
        product_title: str,
    ) -> Optional[str]:
        """Complete automatiquement les Policy IDs et CategoryId eBay si non renseignes."""
        marketplace_id = offer_payload["marketplaceId"]
        policies = offer_payload["listingPolicies"]
        policy_endpoints = {
            "paymentPolicyId": ("payment_policy", "paymentPolicies", "paymentPolicyId"),
            "returnPolicyId": ("return_policy", "returnPolicies", "returnPolicyId"),
            "fulfillmentPolicyId": ("fulfillment_policy", "fulfillmentPolicies", "fulfillmentPolicyId"),
        }

        for field_key, (endpoint, list_key, id_key) in policy_endpoints.items():
            if not policies.get(field_key):
                r = await client.get(
                    f"{base}/sell/account/v1/{endpoint}",
                    params={"marketplace_id": marketplace_id},
                    headers=headers,
                )
                if r.status_code == 200:
                    items = r.json().get(list_key) or []
                    if items and items[0].get(id_key):
                        policies[field_key] = str(items[0][id_key])

        missing = [k for k, v in policies.items() if not v]
        if missing:
            return f"Politiques vendeur eBay manquantes ({', '.join(missing)}). Configurez-les dans Clés API."

        if not offer_payload.get("categoryId"):
            tree_ids = {
                "EBAY_FR": "71",
                "EBAY_DE": "77",
                "EBAY_GB": "3",
                "EBAY_ES": "186",
                "EBAY_IT": "101",
                "EBAY_US": "0",
            }
            tree_id = tree_ids.get(marketplace_id.upper(), "71")
            cat_resp = await client.get(
                f"{base}/commerce/taxonomy/v1/category_tree/{tree_id}/get_category_suggestions",
                params={"q": product_title[:100]},
                headers=headers,
            )
            if cat_resp.status_code == 200:
                suggestions = cat_resp.json().get("categorySuggestions") or []
                if suggestions and suggestions[0].get("category", {}).get("categoryId"):
                    offer_payload["categoryId"] = str(suggestions[0]["category"]["categoryId"])

        return None

    def _build_amazon_payload(self, product: Product) -> dict[str, Any]:
        ean_clean = re.sub(r"[\s-]+", "", product.ean.strip())
        marketplace_id = self._cfg("AMAZON_MARKETPLACE_ID", "A13V1IB3VIYZZH")
        id_type = "upc" if len(ean_clean) == 12 else "ean"
        return {
            "productType": self._cfg("AMAZON_PRODUCT_TYPE", "PRODUCT"),
            "requirements": "LISTING_OFFER_ONLY",
            "attributes": {
                "condition_type": [{"value": "new_new", "marketplace_id": marketplace_id}],
                "externally_assigned_product_identifier": [
                    {
                        "type": id_type,
                        "value": ean_clean,
                        "marketplace_id": marketplace_id,
                    }
                ],
                "purchasable_offer": [
                    {
                        "currency": "EUR",
                        "audience": "ALL",
                        "our_price": [{"schedule": [{"value_with_tax": round(product.sell_price, 2)}]}],
                        "marketplace_id": marketplace_id,
                    }
                ],
                "fulfillment_availability": [
                    {
                        "fulfillment_channel_code": "DEFAULT",
                        "quantity": int(product.stock),
                        "marketplace_id": marketplace_id,
                    }
                ],
            },
        }

    async def check_connection(self) -> ConnectionStatus:
        if not self.is_configured:
            env_hint = (
                "EBAY_CLIENT_ID / SECRET / REFRESH_TOKEN"
                if self.marketplace == "ebay"
                else "AMAZON_SELLER_ID / LWA_CLIENT_ID / SECRET / REFRESH_TOKEN"
            )
            return ConnectionStatus(
                channel=self.channel_name,
                configured=False,
                connected=False,
                message=f"Clés OAuth2 manquantes ({env_hint})",
            )
        try:
            await self.ensure_access_token(force_refresh=True)
            label = "eBay OAuth2" if self.marketplace == "ebay" else "Amazon SP-API LWA"
            return ConnectionStatus(
                channel=self.channel_name,
                configured=True,
                connected=True,
                message=f"Token {label} valide et rafraîchi",
            )
        except Exception as exc:
            return ConnectionStatus(
                channel=self.channel_name,
                configured=True,
                connected=False,
                message=str(exc),
            )

    async def publish_listing(
        self, product: Product, offer: Optional[ChannelOffer] = None
    ) -> PublishResult:
        validation = self.validate_product(product)
        if not validation.is_valid:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="publish",
                is_dry_run=self.dry_run,
                message=validation.error_summary,
            )

        if self.marketplace == "ebay":
            return await self._publish_ebay(product, offer)
        return await self._publish_amazon(product, offer)

    async def _publish_ebay(
        self, product: Product, offer: Optional[ChannelOffer]
    ) -> PublishResult:
        inv_payload, offer_payload = self._build_ebay_payloads(product)
        combined_payload = {"inventoryItem": inv_payload, "offer": offer_payload}

        if self.dry_run:
            fake_offer_id = offer.external_listing_id if offer and offer.external_listing_id else f"sim-ebay-{uuid.uuid4().hex[:8]}"
            return PublishResult(
                success=True,
                channel="ebay",
                action="publish",
                is_dry_run=True,
                external_listing_id=fake_offer_id,
                external_inventory_id=product.sku,
                external_url="",
                message="[SIMULATION] Pipeline eBay Inventory API prêt (createOrReplaceInventoryItem -> createOffer -> publishOffer)",
                payload_sent=combined_payload,
            )

        if not self.is_configured:
            return PublishResult(
                success=False,
                channel="ebay",
                action="publish",
                is_dry_run=False,
                message="eBay non configuré : renseignez EBAY_CLIENT_ID, EBAY_CLIENT_SECRET et EBAY_REFRESH_TOKEN.",
                payload_sent=combined_payload,
            )

        try:
            token = await self.ensure_access_token()
            headers = {
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
                "Content-Language": "fr-FR",
            }
            base = self._ebay_base_url()
            sku_enc = quote(product.sku, safe="")

            async with httpx.AsyncClient(timeout=self.timeout) as client:
                resolve_err = await self._resolve_ebay_policies_and_category(
                    client, base, headers, offer_payload, product.title
                )
                if resolve_err:
                    return PublishResult(
                        success=False,
                        channel="ebay",
                        action="publish",
                        is_dry_run=False,
                        message=resolve_err,
                        payload_sent=combined_payload,
                    )

                # Etape 1 : createOrReplaceInventoryItem
                r1 = await client.put(
                    f"{base}/sell/inventory/v1/inventory_item/{sku_enc}",
                    headers=headers,
                    json=inv_payload,
                )
                if r1.status_code not in (200, 201, 204):
                    return PublishResult(
                        success=False,
                        channel="ebay",
                        action="publish",
                        is_dry_run=False,
                        http_status=r1.status_code,
                        message=f"eBay createOrReplaceInventoryItem: {_extract_api_error(r1)}",
                        payload_sent=combined_payload,
                    )

                # Etape 2 : createOffer (ou updateOffer si deja existant)
                offer_id = offer.external_listing_id if offer and offer.external_listing_id and not offer.external_listing_id.startswith("sim-") else ""
                if offer_id:
                    r2 = await client.put(
                        f"{base}/sell/inventory/v1/offer/{offer_id}",
                        headers=headers,
                        json=offer_payload,
                    )
                else:
                    r2 = await client.post(
                        f"{base}/sell/inventory/v1/offer",
                        headers=headers,
                        json=offer_payload,
                    )

                if r2.status_code not in (200, 201, 204):
                    return PublishResult(
                        success=False,
                        channel="ebay",
                        action="publish",
                        is_dry_run=False,
                        http_status=r2.status_code,
                        message=f"eBay createOffer: {_extract_api_error(r2)}",
                        payload_sent=combined_payload,
                    )

                if not offer_id and r2.content:
                    offer_id = str(r2.json().get("offerId", ""))

                # Etape 3 : publishOffer
                r3 = await client.post(
                    f"{base}/sell/inventory/v1/offer/{offer_id}/publish",
                    headers=headers,
                )
                if r3.status_code not in (200, 201):
                    return PublishResult(
                        success=False,
                        channel="ebay",
                        action="publish",
                        is_dry_run=False,
                        http_status=r3.status_code,
                        message=f"eBay publishOffer: {_extract_api_error(r3)}",
                        payload_sent=combined_payload,
                    )

                pub_data = r3.json() if r3.content else {}
                listing_id = str(pub_data.get("listingId", ""))
                return PublishResult(
                    success=True,
                    channel="ebay",
                    action="publish",
                    is_dry_run=False,
                    http_status=r3.status_code,
                    external_listing_id=offer_id,
                    external_inventory_id=product.sku,
                    external_url=self._ebay_listing_url(listing_id),
                    message=f"Publié sur eBay (Offer {offer_id} / Listing {listing_id})",
                    payload_sent=combined_payload,
                    raw_response=pub_data,
                )
        except Exception as exc:
            return PublishResult(
                success=False,
                channel="ebay",
                action="publish",
                is_dry_run=False,
                message=f"Erreur eBay API: {exc}",
                payload_sent=combined_payload,
            )

    async def _publish_amazon(
        self, product: Product, offer: Optional[ChannelOffer]
    ) -> PublishResult:
        payload = self._build_amazon_payload(product)
        seller_id = self._cfg("AMAZON_SELLER_ID")
        marketplace_id = self._cfg("AMAZON_MARKETPLACE_ID", "A13V1IB3VIYZZH")

        if self.dry_run:
            fake_id = offer.external_listing_id if offer and offer.external_listing_id else f"sim-amz-{uuid.uuid4().hex[:8]}"
            return PublishResult(
                success=True,
                channel="amazon",
                action="publish",
                is_dry_run=True,
                external_listing_id=fake_id,
                external_inventory_id=product.sku,
                external_url="",
                message="[SIMULATION] Offre Amazon SP-API prête (PUT /listings/2021-08-01/items/{sellerId}/{sku})",
                payload_sent=payload,
            )

        if not self.is_configured:
            return PublishResult(
                success=False,
                channel="amazon",
                action="publish",
                is_dry_run=False,
                message="Amazon SP-API non configuré : renseignez AMAZON_SELLER_ID et les identifiants LWA.",
                payload_sent=payload,
            )

        try:
            token = await self.ensure_access_token()
            headers = {
                "x-amz-access-token": token,
                "Content-Type": "application/json",
                "Accept": "application/json",
            }
            sku_enc = quote(product.sku, safe="")
            url = f"{self._amazon_base_url()}/listings/2021-08-01/items/{seller_id}/{sku_enc}"

            async with httpx.AsyncClient(timeout=self.timeout) as client:
                resp = await client.put(
                    url,
                    params={"marketplaceIds": marketplace_id},
                    headers=headers,
                    json=payload,
                )

            if resp.status_code not in (200, 201, 202):
                return PublishResult(
                    success=False,
                    channel="amazon",
                    action="publish",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    message=f"Amazon SP-API: {_extract_api_error(resp)}",
                    payload_sent=payload,
                )

            data = resp.json() if resp.content else {}
            issues = data.get("issues") or []
            if data.get("status") == "INVALID" or any(i.get("severity") == "ERROR" for i in issues):
                err_txt = "; ".join(i.get("message", "") for i in issues if i.get("message"))
                return PublishResult(
                    success=False,
                    channel="amazon",
                    action="publish",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    message=f"Amazon SP-API rejeté: {err_txt or 'INVALID'}",
                    payload_sent=payload,
                    raw_response=data,
                )

            submission_id = str(data.get("submissionId") or product.sku)
            asin = ""
            try:
                async with httpx.AsyncClient(timeout=10.0) as client:
                    info_resp = await client.get(
                        url,
                        params={"marketplaceIds": marketplace_id, "includedData": "summaries"},
                        headers=headers,
                    )
                if info_resp.status_code == 200:
                    summaries = info_resp.json().get("summaries") or []
                    if summaries and summaries[0].get("asin"):
                        asin = str(summaries[0]["asin"])
            except Exception:
                asin = ""

            amz_domain = self._amazon_domain()
            live_url = (
                f"https://{amz_domain}/dp/{asin}"
                if asin
                else f"https://{amz_domain}/s?k={product.ean}"
            )
            return PublishResult(
                success=True,
                channel="amazon",
                action="publish",
                is_dry_run=False,
                http_status=resp.status_code,
                external_listing_id=submission_id,
                external_inventory_id=product.sku,
                external_url=live_url,
                message=f"Soumis sur Amazon SP-API (SKU {product.sku}, statut {data.get('status', 'ACCEPTED')})",
                payload_sent=payload,
                raw_response=data,
            )
        except Exception as exc:
            return PublishResult(
                success=False,
                channel="amazon",
                action="publish",
                is_dry_run=False,
                message=f"Erreur Amazon SP-API: {exc}",
                payload_sent=payload,
            )

    async def update_stock_price(self, offer: ChannelOffer) -> PublishResult:
        product = offer.product
        if self.marketplace == "ebay":
            payload = {
                "requests": [
                    {
                        "sku": product.sku,
                        "shipToLocationAvailability": {"quantity": int(product.stock)},
                        "offers": [
                            {
                                "offerId": offer.external_listing_id,
                                "availableQuantity": int(product.stock),
                                "price": {"value": f"{product.sell_price:.2f}", "currency": "EUR"},
                            }
                        ],
                    }
                ]
            }
            if self.dry_run or offer.external_listing_id.startswith("sim-"):
                return PublishResult(
                    success=True,
                    channel="ebay",
                    action="stock_sync",
                    is_dry_run=True,
                    external_listing_id=offer.external_listing_id,
                    message=f"[SIMULATION] Stock ({product.stock}) & prix ({product.sell_price:.2f} €) synchronisés sur eBay.",
                    payload_sent=payload,
                )
            if not self.is_configured:
                return PublishResult(
                    success=False,
                    channel="ebay",
                    action="stock_sync",
                    is_dry_run=False,
                    message="eBay non configuré.",
                )
            try:
                token = await self.ensure_access_token()
                async with httpx.AsyncClient(timeout=self.timeout) as client:
                    resp = await client.post(
                        f"{self._ebay_base_url()}/sell/inventory/v1/bulk_update_price_quantity",
                        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                        json=payload,
                    )
                if resp.status_code not in (200, 207):
                    return PublishResult(
                        success=False,
                        channel="ebay",
                        action="stock_sync",
                        is_dry_run=False,
                        http_status=resp.status_code,
                        message=f"eBay sync: {_extract_api_error(resp)}",
                    )
                return PublishResult(
                    success=True,
                    channel="ebay",
                    action="stock_sync",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    external_listing_id=offer.external_listing_id,
                    message=f"Stock eBay mis à jour ({product.stock})",
                    payload_sent=payload,
                )
            except Exception as exc:
                return PublishResult(
                    success=False,
                    channel="ebay",
                    action="stock_sync",
                    is_dry_run=False,
                    message=f"Erreur eBay sync: {exc}",
                )

        # Amazon SP-API PATCH
        marketplace_id = self._cfg("AMAZON_MARKETPLACE_ID", "A13V1IB3VIYZZH")
        seller_id = self._cfg("AMAZON_SELLER_ID")
        patch_payload = {
            "productType": "PRODUCT",
            "patches": [
                {
                    "op": "replace",
                    "path": "/attributes/fulfillment_availability",
                    "value": [
                        {
                            "fulfillment_channel_code": "DEFAULT",
                            "quantity": int(product.stock),
                            "marketplace_id": marketplace_id,
                        }
                    ],
                },
                {
                    "op": "replace",
                    "path": "/attributes/purchasable_offer",
                    "value": [
                        {
                            "currency": "EUR",
                            "audience": "ALL",
                            "our_price": [{"schedule": [{"value_with_tax": round(product.sell_price, 2)}]}],
                            "marketplace_id": marketplace_id,
                        }
                    ],
                },
            ],
        }
        if self.dry_run or offer.external_listing_id.startswith("sim-"):
            return PublishResult(
                success=True,
                channel="amazon",
                action="stock_sync",
                is_dry_run=True,
                external_listing_id=offer.external_listing_id,
                message=f"[SIMULATION] Stock ({product.stock}) & prix ({product.sell_price:.2f} €) PATCHés sur Amazon SP-API.",
                payload_sent=patch_payload,
            )
        if not self.is_configured:
            return PublishResult(
                success=False,
                channel="amazon",
                action="stock_sync",
                is_dry_run=False,
                message="Amazon SP-API non configuré.",
            )
        try:
            token = await self.ensure_access_token()
            sku_enc = quote(product.sku, safe="")
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                resp = await client.patch(
                    f"{self._amazon_base_url()}/listings/2021-08-01/items/{seller_id}/{sku_enc}",
                    params={"marketplaceIds": marketplace_id},
                    headers={"x-amz-access-token": token, "Content-Type": "application/json"},
                    json=patch_payload,
                )
            if resp.status_code not in (200, 202):
                return PublishResult(
                    success=False,
                    channel="amazon",
                    action="stock_sync",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    message=f"Amazon sync: {_extract_api_error(resp)}",
                )
            return PublishResult(
                success=True,
                channel="amazon",
                action="stock_sync",
                is_dry_run=False,
                http_status=resp.status_code,
                external_listing_id=offer.external_listing_id,
                message=f"Stock Amazon SP-API mis à jour ({product.stock})",
                payload_sent=patch_payload,
            )
        except Exception as exc:
            return PublishResult(
                success=False,
                channel="amazon",
                action="stock_sync",
                is_dry_run=False,
                message=f"Erreur Amazon sync: {exc}",
            )

    async def unpublish_listing(self, offer: ChannelOffer) -> PublishResult:
        if self.marketplace == "ebay":
            if self.dry_run or not offer.external_listing_id or offer.external_listing_id.startswith("sim-"):
                return PublishResult(
                    success=True,
                    channel="ebay",
                    action="unpublish",
                    is_dry_run=True,
                    external_listing_id=offer.external_listing_id,
                    message="[SIMULATION] Offre retirée sur eBay (withdrawOffer).",
                )
            if not self.is_configured:
                return PublishResult(
                    success=False,
                    channel="ebay",
                    action="unpublish",
                    is_dry_run=False,
                    message="eBay non configuré.",
                )
            try:
                token = await self.ensure_access_token()
                async with httpx.AsyncClient(timeout=self.timeout) as client:
                    resp = await client.post(
                        f"{self._ebay_base_url()}/sell/inventory/v1/offer/{offer.external_listing_id}/withdraw",
                        headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
                    )
                if resp.status_code not in (200, 204):
                    return PublishResult(
                        success=False,
                        channel="ebay",
                        action="unpublish",
                        is_dry_run=False,
                        http_status=resp.status_code,
                        message=f"eBay withdraw: {_extract_api_error(resp)}",
                    )
                return PublishResult(
                    success=True,
                    channel="ebay",
                    action="unpublish",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    external_listing_id=offer.external_listing_id,
                    message="Annonce retirée sur eBay.",
                )
            except Exception as exc:
                return PublishResult(
                    success=False,
                    channel="ebay",
                    action="unpublish",
                    is_dry_run=False,
                    message=f"Erreur eBay withdraw: {exc}",
                )

        # Amazon SP-API DELETE
        if self.dry_run or not offer.external_listing_id or offer.external_listing_id.startswith("sim-"):
            return PublishResult(
                success=True,
                channel="amazon",
                action="unpublish",
                is_dry_run=True,
                external_listing_id=offer.external_listing_id,
                message="[SIMULATION] Offre supprimée sur Amazon SP-API (DELETE Listings Items).",
            )
        if not self.is_configured:
            return PublishResult(
                success=False,
                channel="amazon",
                action="unpublish",
                is_dry_run=False,
                message="Amazon SP-API non configuré.",
            )
        try:
            token = await self.ensure_access_token()
            seller_id = self._cfg("AMAZON_SELLER_ID")
            marketplace_id = self._cfg("AMAZON_MARKETPLACE_ID", "A13V1IB3VIYZZH")
            sku_enc = quote(offer.product.sku, safe="")
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                resp = await client.delete(
                    f"{self._amazon_base_url()}/listings/2021-08-01/items/{seller_id}/{sku_enc}",
                    params={"marketplaceIds": marketplace_id},
                    headers={"x-amz-access-token": token},
                )
            if resp.status_code not in (200, 202, 204):
                return PublishResult(
                    success=False,
                    channel="amazon",
                    action="unpublish",
                    is_dry_run=False,
                    http_status=resp.status_code,
                    message=f"Amazon DELETE: {_extract_api_error(resp)}",
                )
            return PublishResult(
                success=True,
                channel="amazon",
                action="unpublish",
                is_dry_run=False,
                http_status=resp.status_code,
                external_listing_id=offer.external_listing_id,
                message="Offre retirée sur Amazon SP-API.",
            )
        except Exception as exc:
            return PublishResult(
                success=False,
                channel="amazon",
                action="unpublish",
                is_dry_run=False,
                message=f"Erreur Amazon DELETE: {exc}",
            )

    async def verify_listing(self, offer: ChannelOffer) -> PublishResult:
        if not offer.external_listing_id or offer.external_listing_id.startswith("sim-"):
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="verify",
                is_dry_run=offer.is_dry_run,
                message=f"Aucune annonce réelle {self.channel_name.upper()} associée (publiez d'abord en mode Publication Réelle).",
            )
        if not self.is_configured:
            return PublishResult(
                success=False,
                channel=self.channel_name,
                action="verify",
                is_dry_run=False,
                message=f"{self.channel_name.upper()} non configuré.",
            )

        if self.marketplace == "ebay":
            endpoint = f"{self._ebay_base_url()}/sell/inventory/v1/offer/{offer.external_listing_id}"
            try:
                token = await self.ensure_access_token()
                async with httpx.AsyncClient(timeout=self.timeout) as client:
                    resp = await client.get(
                        endpoint,
                        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
                    )
                if resp.status_code != 200:
                    return PublishResult(
                        success=False,
                        channel="ebay",
                        action="verify",
                        is_dry_run=False,
                        endpoint=f"GET {endpoint}",
                        http_status=resp.status_code,
                        message=f"Vérification eBay: {_extract_api_error(resp)}",
                    )
                data = resp.json()
                listing_id = str((data.get("listing") or {}).get("listingId", ""))
                status_val = data.get("status", "UNKNOWN")
                return PublishResult(
                    success=True,
                    channel="ebay",
                    action="verify",
                    is_dry_run=False,
                    endpoint=f"GET {endpoint}",
                    http_status=resp.status_code,
                    external_listing_id=offer.external_listing_id,
                    external_url=self._ebay_listing_url(listing_id) if listing_id else offer.external_url,
                    message=f"Vérifié en direct sur eBay (Offer {offer.external_listing_id}, statut={status_val})",
                    raw_response=data,
                )
            except Exception as exc:
                return PublishResult(
                    success=False,
                    channel="ebay",
                    action="verify",
                    is_dry_run=False,
                    endpoint=f"GET {endpoint}",
                    message=f"Erreur vérification eBay: {exc}",
                )

        # Amazon SP-API GET Listings Items
        seller_id = self._cfg("AMAZON_SELLER_ID")
        marketplace_id = self._cfg("AMAZON_MARKETPLACE_ID", "A13V1IB3VIYZZH")
        sku_enc = quote(offer.product.sku, safe="")
        endpoint = f"{self._amazon_base_url()}/listings/2021-08-01/items/{seller_id}/{sku_enc}"
        try:
            token = await self.ensure_access_token()
            async with httpx.AsyncClient(timeout=self.timeout) as client:
                resp = await client.get(
                    endpoint,
                    params={"marketplaceIds": marketplace_id, "includedData": "summaries,offers,fulfillmentAvailability"},
                    headers={"x-amz-access-token": token, "Accept": "application/json"},
                )
            if resp.status_code != 200:
                return PublishResult(
                    success=False,
                    channel="amazon",
                    action="verify",
                    is_dry_run=False,
                    endpoint=f"GET {endpoint}",
                    http_status=resp.status_code,
                    message=f"Vérification Amazon SP-API: {_extract_api_error(resp)}",
                )
            data = resp.json()
            summaries = data.get("summaries") or []
            asin = str(summaries[0].get("asin", "")) if summaries else ""
            status_list = summaries[0].get("status", []) if summaries else []
            live_url = f"https://{self._amazon_domain()}/dp/{asin}" if asin else offer.external_url
            return PublishResult(
                success=True,
                channel="amazon",
                action="verify",
                is_dry_run=False,
                endpoint=f"GET {endpoint}",
                http_status=resp.status_code,
                external_listing_id=offer.external_listing_id,
                external_url=live_url,
                message=f"Vérifié en direct sur Amazon SP-API (ASIN={asin or 'en indexation'}, statut={status_list or 'OK'})",
                raw_response=data,
            )
        except Exception as exc:
            return PublishResult(
                success=False,
                channel="amazon",
                action="verify",
                is_dry_run=False,
                endpoint=f"GET {endpoint}",
                message=f"Erreur vérification Amazon SP-API: {exc}",
            )


def build_publisher(
    channel: str,
    dry_run: bool,
    channel_configs: Optional[dict[str, dict[str, str]]] = None,
) -> BasePublisher:
    """Fabrique le publisher adapte au canal avec configuration .env + surcharges UI."""
    cfg = (channel_configs or {}).get(channel, {})

    if channel == "shopify":
        return ShopifyPublisher(
            store_domain=cfg.get("SHOPIFY_STORE_DOMAIN"),
            access_token=cfg.get("SHOPIFY_ACCESS_TOKEN"),
            api_version=cfg.get("SHOPIFY_API_VERSION"),
            dry_run=dry_run,
        )
    if channel == "woocommerce":
        return WooCommercePublisher(
            site_url=cfg.get("WOOCOMMERCE_SITE_URL"),
            consumer_key=cfg.get("WOOCOMMERCE_CONSUMER_KEY"),
            consumer_secret=cfg.get("WOOCOMMERCE_CONSUMER_SECRET"),
            dry_run=dry_run,
        )
    if channel in ("ebay", "amazon"):
        return MarketplaceApiPublisher(
            marketplace=channel,
            dry_run=dry_run,
            config_overrides=cfg,
        )
    raise ValueError(f"Canal inconnu : {channel}")
