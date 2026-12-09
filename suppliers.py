"""Fournisseurs : récupération automatique des produits (BigBuy, CJ Dropshipping, flux JSON, CSV distant).

Chaque fournisseur lit sa configuration dans la table ChannelConfig (clé ``supplier_<key>``,
saisie depuis l'interface) avec repli sur les variables d'environnement du fichier .env.
Aucune donnée n'est inventée : si un fournisseur n'est pas configuré ou répond en erreur,
il est ignoré et l'erreur est journalisée.
"""

from __future__ import annotations

import asyncio
import os
import re
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Optional
from urllib.parse import urlparse

import httpx

from connectors import (
    JsonFeedSupplierConnector,
    SupplierProductRecord,
    _to_float,
    _to_int,
    parse_csv_products,
)


class SupplierError(Exception):
    """Erreur lisible remontée à l'utilisateur lors d'un appel fournisseur."""


@dataclass(frozen=True)
class FieldSpec:
    """Champ de configuration d'un fournisseur affiché dans l'interface."""

    key: str
    label: str
    is_secret: bool = False
    default: str = ""


def _first_number(value: Any) -> float:
    """Extrait le premier nombre d'une valeur (ex: '2.5 -- 4.1' -> 2.5)."""
    if isinstance(value, (int, float)):
        return float(value)
    match = re.search(r"\d+(?:[.,]\d+)?", str(value or ""))
    return float(match.group(0).replace(",", ".")) if match else 0.0


class SupplierProvider(ABC):
    """Interface commune des fournisseurs."""

    key: str = ""
    label: str = ""
    fields: tuple[FieldSpec, ...] = ()
    required: tuple[str, ...] = ()

    def __init__(self, cfg: Optional[dict[str, str]] = None) -> None:
        self.cfg = cfg or {}

    def get(self, key: str) -> str:
        spec = next((f for f in self.fields if f.key == key), None)
        value = self.cfg.get(key) or os.getenv(key, "") or (spec.default if spec else "")
        return str(value).strip()

    @property
    def is_configured(self) -> bool:
        return all(self.get(k) for k in self.required)

    @abstractmethod
    async def fetch_products(self, limit: int) -> list[SupplierProductRecord]:
        """Retourne au plus `limit` produits normalisés, tous réellement lus chez le fournisseur."""

    async def check(self) -> tuple[bool, str]:
        """Teste réellement l'accès au fournisseur (appel réseau)."""
        if not self.is_configured:
            return False, "Non configuré : " + ", ".join(self.required)
        try:
            return True, await self._check()
        except SupplierError as exc:
            return False, str(exc)
        except httpx.HTTPError as exc:
            return False, f"Erreur réseau : {exc}"

    @abstractmethod
    async def _check(self) -> str:
        """Appel léger prouvant que les identifiants fonctionnent. Retourne un message de succès."""


async def _request_json(
    client: httpx.AsyncClient,
    method: str,
    url: str,
    *,
    params: Optional[dict[str, Any]] = None,
    json_body: Optional[dict[str, Any]] = None,
    retries: int = 3,
) -> Any:
    """Appel HTTP avec reprise sur 429 / 5xx et messages d'erreur explicites."""
    last_error = ""
    for attempt in range(retries):
        resp = await client.request(method, url, params=params, json=json_body)
        if resp.status_code in (401, 403):
            raise SupplierError(f"Accès refusé par le fournisseur (HTTP {resp.status_code}) : vérifiez la clé API.")
        if resp.status_code == 429 or resp.status_code >= 500:
            last_error = f"HTTP {resp.status_code}"
            wait = float(resp.headers.get("Retry-After", 0) or 0) or (2.0 * (attempt + 1))
            await asyncio.sleep(min(wait, 30.0))
            continue
        if resp.status_code >= 400:
            raise SupplierError(f"Erreur fournisseur HTTP {resp.status_code} : {resp.text[:200]}")
        try:
            return resp.json()
        except ValueError as exc:
            raise SupplierError(f"Réponse non JSON du fournisseur : {resp.text[:200]}") from exc
    raise SupplierError(f"Fournisseur indisponible après {retries} essais ({last_error}).")


# ---------------------------------------------------------------------------
# BigBuy
# ---------------------------------------------------------------------------
class BigBuyProvider(SupplierProvider):
    """BigBuy : catalogue, fiches, images et stock en temps réel (API REST, clé Bearer)."""

    key = "bigbuy"
    label = "BigBuy"
    required = ("BIGBUY_API_KEY",)
    fields = (
        FieldSpec("BIGBUY_API_KEY", "Clé API BigBuy", True),
        FieldSpec("BIGBUY_PAYMENT_METHOD", "Paiement des commandes (moneybox = solde prépayé, paypal, bankwire)", False, "moneybox"),
        FieldSpec("BIGBUY_CARRIERS", "Transporteurs autorisés pour les commandes (séparés par virgules ; BigBuy prend le moins cher)", False, "correos,gls,chrono,dhl,ups,seur"),
        FieldSpec("BIGBUY_BASE_URL", "URL de l'API (défaut : https://api.bigbuy.eu)", False, "https://api.bigbuy.eu"),
        FieldSpec("BIGBUY_LANG", "Langue des fiches produit (code ISO, défaut : fr)", False, "fr"),
        FieldSpec("BIGBUY_TAXONOMY_IDS", "Catégories de premier niveau à importer (IDs séparés par des virgules, vide = toutes)"),
        FieldSpec("BIGBUY_DEFAULT_SHIPPING", "Frais de port moyens par produit en € (estimation à ajuster)", False, "5.00"),
    )

    def _client(self) -> httpx.AsyncClient:
        base = self.get("BIGBUY_BASE_URL").rstrip("/")
        return httpx.AsyncClient(
            base_url=base,
            headers={"Authorization": f"Bearer {self.get('BIGBUY_API_KEY')}", "Accept": "application/json"},
            timeout=90.0,
        )

    async def _check(self) -> str:
        async with self._client() as client:
            roots = await self._root_taxonomies(client)
        return f"Connecté à BigBuy ({len(roots)} catégories principales)"

    async def _root_taxonomies(self, client: httpx.AsyncClient) -> list[dict[str, Any]]:
        data = await _request_json(
            client, "GET", "/rest/catalog/taxonomies.json",
            params={"firstLevel": "true", "isoCode": self.get("BIGBUY_LANG")},
        )
        if not isinstance(data, list):
            raise SupplierError("Réponse inattendue de BigBuy pour les catégories.")
        roots = [t for t in data if isinstance(t, dict) and t.get("id") is not None and not t.get("parentTaxonomy")]
        wanted = {x.strip() for x in self.get("BIGBUY_TAXONOMY_IDS").split(",") if x.strip()}
        if wanted:
            roots = [t for t in roots if str(t["id"]) in wanted]
        return roots

    @staticmethod
    async def _get_all(client: httpx.AsyncClient, path: str, params: dict[str, Any], page_size: int = 500) -> list[dict[str, Any]]:
        """Lit toutes les pages d'une ressource (s'arrête si l'API ignore la pagination)."""
        items: list[dict[str, Any]] = []
        first_seen: Any = None
        for page in range(1, 400):
            data = await _request_json(client, "GET", path, params={**params, "page": page, "pageSize": page_size})
            if isinstance(data, dict):
                data = data.get("items") or data.get("products") or []
            if not isinstance(data, list) or not data:
                break
            first = data[0].get("id") if isinstance(data[0], dict) else None
            if page > 1 and first is not None and first == first_seen:
                break
            if page == 1:
                first_seen = first
            items.extend(x for x in data if isinstance(x, dict))
            if len(data) < page_size:
                break
        return items

    async def fetch_products(self, limit: int) -> list[SupplierProductRecord]:
        lang = self.get("BIGBUY_LANG") or "fr"
        shipping = _to_float(self.get("BIGBUY_DEFAULT_SHIPPING"), 0.0)
        records: list[SupplierProductRecord] = []

        async with self._client() as client:
            for tax in await self._root_taxonomies(client):
                if len(records) >= limit:
                    break
                tid = tax["id"]
                products = await self._get_all(client, "/rest/catalog/products.json", {"parentTaxonomy": tid})
                if not products:
                    continue
                infos = {
                    i["id"]: i
                    for i in await self._get_all(
                        client, "/rest/catalog/productsinformation.json", {"parentTaxonomy": tid, "isoCode": lang}
                    )
                    if "id" in i
                }
                stocks = {
                    s["id"]: s
                    for s in await self._get_all(
                        client, "/rest/catalog/productsstockbyhandlingdays.json", {"parentTaxonomy": tid}
                    )
                    if "id" in s
                }
                images = {
                    im["id"]: im
                    for im in await self._get_all(client, "/rest/catalog/productsimages.json", {"parentTaxonomy": tid})
                    if "id" in im
                }

                for p in products:
                    if len(records) >= limit:
                        break
                    pid = p.get("id")
                    sku = str(p.get("sku") or "").strip()
                    info = infos.get(pid, {})
                    title = str(info.get("name") or "").strip()
                    wholesale = _first_number(p.get("wholesalePrice"))
                    stock = sum(_to_int(s.get("quantity")) for s in (stocks.get(pid, {}).get("stocks") or []))
                    imgs = images.get(pid, {}).get("images") or []
                    cover = next((i for i in imgs if i.get("isCover")), imgs[0] if imgs else None)
                    image_url = str(cover.get("url") or "") if cover else ""
                    if not (sku and title and wholesale > 0 and stock > 0 and image_url):
                        continue
                    records.append(
                        SupplierProductRecord(
                            sku=f"BB-{sku}",
                            ean=str(p.get("ean13") or "").strip(),
                            title=title[:255],
                            description=str(info.get("description") or "").strip(),
                            category=str(tax.get("name") or "Général").strip(),
                            image_url=image_url,
                            source_name="BigBuy",
                            source_url=str(info.get("url") or "").strip(),
                            buy_price=wholesale,
                            shipping_cost=shipping,
                            other_fees=0.0,
                            suggested_sell_price=None,
                            stock=stock,
                        )
                    )
        return records


# ---------------------------------------------------------------------------
# CJ Dropshipping
# ---------------------------------------------------------------------------
_CJ_BASE = "https://developers.cjdropshipping.com/api2.0/v1"
_cj_token_cache: dict[str, tuple[str, float]] = {}


async def usd_to_eur_rate(override: str = "") -> float:
    """Taux USD -> EUR : valeur saisie, sinon taux de référence BCE (frankfurter.dev)."""
    if override.strip():
        rate = _to_float(override, 0.0)
        if rate <= 0:
            raise SupplierError("CJ_USD_EUR_RATE invalide.")
        return rate
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            resp = await client.get("https://api.frankfurter.dev/v1/latest", params={"base": "USD", "symbols": "EUR"})
        resp.raise_for_status()
        return float(resp.json()["rates"]["EUR"])
    except (httpx.HTTPError, KeyError, ValueError) as exc:
        raise SupplierError(
            "Taux USD/EUR indisponible : renseignez CJ_USD_EUR_RATE pour continuer."
        ) from exc


class CJDropshippingProvider(SupplierProvider):
    """CJ Dropshipping : catalogue, variantes (code-barres) et stock (API 2.0, jeton CJ-Access-Token)."""

    key = "cj"
    label = "CJ Dropshipping"
    required = ("CJ_API_KEY",)
    fields = (
        FieldSpec("CJ_API_KEY", "Clé API CJ (My CJ > Authorization > API)", True),
        FieldSpec("CJ_KEYWORD", "Mot-clé de recherche (optionnel)"),
        FieldSpec("CJ_CATEGORY_ID", "ID de catégorie CJ (optionnel)"),
        FieldSpec("CJ_LOGISTIC_NAME", "Nom EXACT du transporteur CJ pour vos commandes (voir votre compte CJ)"),
        FieldSpec("CJ_COUNTRY_CODE", "Pays de l'entrepôt pour le stock, ex : FR (vide = tous)"),
        FieldSpec("CJ_DEFAULT_SHIPPING", "Frais de port moyens par produit en € (estimation à ajuster)", False, "5.00"),
        FieldSpec("CJ_USD_EUR_RATE", "Taux USD vers EUR (vide = taux BCE automatique)"),
    )

    async def _token(self, client: httpx.AsyncClient) -> str:
        api_key = self.get("CJ_API_KEY")
        cached = _cj_token_cache.get(api_key)
        if cached and cached[1] > time.time():
            return cached[0]
        data = await _request_json(client, "POST", f"{_CJ_BASE}/authentication/getAccessToken", json_body={"apiKey": api_key})
        token = ((data or {}).get("data") or {}).get("accessToken")
        if not (data or {}).get("result") or not token:
            raise SupplierError(f"Authentification CJ refusée : {(data or {}).get('message', 'réponse vide')}")
        _cj_token_cache[api_key] = (token, time.time() + 12 * 3600)
        return token

    async def _call(self, client: httpx.AsyncClient, path: str, params: dict[str, Any]) -> dict[str, Any]:
        token = await self._token(client)
        client.headers["CJ-Access-Token"] = token
        for attempt in range(3):
            data = await _request_json(client, "GET", f"{_CJ_BASE}{path}", params=params)
            code = (data or {}).get("code")
            if code == 200 and (data or {}).get("result", True):
                return data
            if code in (1600200, 429):  # limite de débit CJ
                await asyncio.sleep(2.0 * (attempt + 1))
                continue
            raise SupplierError(f"Erreur CJ ({code}) : {(data or {}).get('message', 'inconnue')}")
        raise SupplierError("CJ : limite de débit atteinte, réessayez plus tard.")

    async def _check(self) -> str:
        async with httpx.AsyncClient(timeout=30.0) as client:
            await self._token(client)
        return "Connecté à CJ Dropshipping"

    async def fetch_products(self, limit: int) -> list[SupplierProductRecord]:
        rate = await usd_to_eur_rate(self.get("CJ_USD_EUR_RATE"))
        shipping = _to_float(self.get("CJ_DEFAULT_SHIPPING"), 0.0)
        country = self.get("CJ_COUNTRY_CODE").upper()
        records: list[SupplierProductRecord] = []

        async with httpx.AsyncClient(timeout=45.0) as client:
            page = 1
            while len(records) < limit and page <= 50:
                params: dict[str, Any] = {"page": page, "size": 50}
                if self.get("CJ_KEYWORD"):
                    params["keyWord"] = self.get("CJ_KEYWORD")
                if self.get("CJ_CATEGORY_ID"):
                    params["categoryId"] = self.get("CJ_CATEGORY_ID")
                if country:
                    params["countryCode"] = country
                data = await self._call(client, "/product/listV2", params)
                block = data.get("data") or {}
                listed: list[dict[str, Any]] = []
                for content in block.get("content") or []:
                    listed.extend(content.get("productList") or [])
                if not listed:
                    break

                for item in listed:
                    if len(records) >= limit:
                        break
                    pid = item.get("id")
                    if not pid:
                        continue
                    await asyncio.sleep(1.1)  # CJ limite à ~1 requête/seconde
                    detail = (await self._call(client, "/product/query", {"pid": pid})).get("data") or {}
                    record = self._to_record(detail, rate, shipping, country)
                    if record:
                        records.append(record)

                if page >= int(block.get("totalPages") or 1):
                    break
                page += 1
        return records

    @staticmethod
    def _variant_stock(variant: dict[str, Any], country: str) -> int:
        total = 0
        for inv in variant.get("inventories") or []:
            if country and str(inv.get("countryCode", "")).upper() != country:
                continue
            total += _to_int(inv.get("totalInventory"))
        return total

    def _to_record(
        self, detail: dict[str, Any], rate: float, shipping: float, country: str
    ) -> Optional[SupplierProductRecord]:
        candidates = []
        for v in detail.get("variants") or []:
            price_usd = _first_number(v.get("variantSellPrice"))
            stock = self._variant_stock(v, country)
            sku = str(v.get("variantSku") or "").strip()
            if sku and price_usd > 0 and stock > 0:
                candidates.append((price_usd, stock, v))
        if not candidates:
            return None
        price_usd, stock, variant = min(candidates, key=lambda c: c[0])

        images = detail.get("productImageSet") or []
        image_url = str(detail.get("bigImage") or (images[0] if images else "")).strip()
        title = str(detail.get("productNameEn") or detail.get("productName") or "").strip()
        if not (image_url and title):
            return None
        return SupplierProductRecord(
            sku=f"CJ-{str(variant.get('variantSku')).strip()}",
            ean=str(variant.get("barcode") or "").strip(),
            title=title[:255],
            description=str(detail.get("description") or "").strip(),
            category=str(detail.get("categoryName") or "Général").strip(),
            image_url=image_url,
            source_name="CJ Dropshipping",
            source_url="",
            buy_price=round(price_usd * rate, 2),
            shipping_cost=shipping,
            other_fees=0.0,
            suggested_sell_price=None,
            stock=stock,
        )


# ---------------------------------------------------------------------------
# Flux JSON et CSV distants
# ---------------------------------------------------------------------------
class JsonFeedProvider(SupplierProvider):
    """Flux JSON REST d'un fournisseur (liste de produits ou objet {items|products: [...]})."""

    key = "jsonfeed"
    label = "Flux JSON"
    required = ("SUPPLIER_FEED_URL",)
    fields = (
        FieldSpec("SUPPLIER_FEED_URL", "URL du flux JSON"),
        FieldSpec("SUPPLIER_FEED_TOKEN", "Bearer token (optionnel)", True),
    )

    async def fetch_products(self, limit: int) -> list[SupplierProductRecord]:
        connector = JsonFeedSupplierConnector(self.get("SUPPLIER_FEED_URL"), self.get("SUPPLIER_FEED_TOKEN"), timeout=60.0)
        try:
            records = await connector.fetch_products()
        except httpx.HTTPStatusError as exc:
            raise SupplierError(f"Flux JSON : HTTP {exc.response.status_code}") from exc
        return records[:limit]

    async def _check(self) -> str:
        records = await JsonFeedSupplierConnector(
            self.get("SUPPLIER_FEED_URL"), self.get("SUPPLIER_FEED_TOKEN"), timeout=60.0
        ).fetch_products()
        return f"Flux lu : {len(records)} produit(s)"


class CsvFeedProvider(SupplierProvider):
    """Fichier CSV hébergé à une URL (colonnes : sku, ean, title, buy_price, stock, image_url...)."""

    key = "csvfeed"
    label = "CSV distant"
    required = ("SUPPLIER_CSV_URL",)
    fields = (
        FieldSpec("SUPPLIER_CSV_URL", "URL du fichier CSV"),
        FieldSpec("SUPPLIER_CSV_TOKEN", "Bearer token (optionnel)", True),
    )

    async def _download(self) -> list[SupplierProductRecord]:
        headers = {"Accept": "text/csv,*/*"}
        if self.get("SUPPLIER_CSV_TOKEN"):
            headers["Authorization"] = f"Bearer {self.get('SUPPLIER_CSV_TOKEN')}"
        url = self.get("SUPPLIER_CSV_URL")
        async with httpx.AsyncClient(timeout=60.0, follow_redirects=True) as client:
            resp = await client.get(url, headers=headers)
        if resp.status_code >= 400:
            raise SupplierError(f"CSV distant : HTTP {resp.status_code}")
        host = urlparse(url).netloc or "CSV distant"
        return parse_csv_products(resp.content.decode("utf-8", errors="replace"), source_name=host)

    async def fetch_products(self, limit: int) -> list[SupplierProductRecord]:
        return (await self._download())[:limit]

    async def _check(self) -> str:
        return f"CSV lu : {len(await self._download())} produit(s)"


PROVIDERS: dict[str, type[SupplierProvider]] = {
    cls.key: cls for cls in (BigBuyProvider, CJDropshippingProvider, JsonFeedProvider, CsvFeedProvider)
}


def supplier_config_key(provider_key: str) -> str:
    """Clé de ligne ChannelConfig pour un fournisseur."""
    return f"supplier_{provider_key}"
