"""Mode affiliation : vitrine de liens affiliés (eBay Partner Network, Amazon Partenaires, autres réseaux).

Aucun paiement ni stock : le client achète chez le vendeur et le réseau d'affiliation verse la commission.
"""

from __future__ import annotations

import os
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import httpx

AFFILIATE_CONFIG_KEY = "affiliate"
EBAY_API = "https://api.ebay.com"


class AffiliateError(Exception):
    """Erreur lisible renvoyée à l'utilisateur."""


def is_http_url(url: str) -> bool:
    p = urlparse((url or "").strip())
    return p.scheme in ("http", "https") and bool(p.netloc)


def tag_amazon_url(url: str, tag: str) -> str:
    """Ajoute/remplace le paramètre tag= (identifiant Partenaires) sur un lien Amazon."""
    p = urlparse(url.strip())
    if "amazon." not in p.netloc.lower() and "amzn." not in p.netloc.lower():
        return url.strip()
    if not tag:
        return url.strip()
    q = [(k, v) for k, v in parse_qsl(p.query, keep_blank_values=True) if k != "tag"]
    q.append(("tag", tag))
    return urlunparse(p._replace(query=urlencode(q)))


def detect_source(url: str) -> str:
    host = urlparse(url).netloc.lower()
    if "amazon." in host or "amzn." in host:
        return "amazon"
    if "ebay." in host:
        return "ebay"
    return "autre"


def build_link(url: str, cfg: dict[str, str]) -> str:
    """Construit le lien final : tag Amazon automatique, les autres liens sont gardés tels quels."""
    if not is_http_url(url):
        raise AffiliateError("Le lien doit commencer par http:// ou https://")
    return tag_amazon_url(url, cfg.get("AMAZON_ASSOCIATE_TAG", ""))


async def ebay_search(query: str, cfg: dict[str, str], ebay_cfg: dict[str, str], limit: int = 20) -> list[dict[str, Any]]:
    """Recherche de vrais articles via l'API eBay Browse ; liens affiliés si l'identifiant de campagne est renseigné."""
    cid = ebay_cfg.get("EBAY_CLIENT_ID") or os.getenv("EBAY_CLIENT_ID", "")
    secret = ebay_cfg.get("EBAY_CLIENT_SECRET") or os.getenv("EBAY_CLIENT_SECRET", "")
    if not (cid and secret):
        raise AffiliateError("Renseignez d'abord le Client ID et le Client Secret eBay dans « Clés API > eBay ».")
    campaign = cfg.get("EBAY_CAMPAIGN_ID", "")
    marketplace = ebay_cfg.get("EBAY_MARKETPLACE_ID") or "EBAY_FR"
    async with httpx.AsyncClient(timeout=20.0) as client:
        tok = await client.post(
            f"{EBAY_API}/identity/v1/oauth2/token",
            auth=(cid, secret),
            data={"grant_type": "client_credentials", "scope": f"{EBAY_API}/oauth/api_scope"},
        )
        if tok.status_code >= 400:
            raise AffiliateError(f"eBay refuse les identifiants (HTTP {tok.status_code}).")
        token = tok.json().get("access_token", "")
        headers = {"Authorization": f"Bearer {token}", "X-EBAY-C-MARKETPLACE-ID": marketplace}
        if campaign:
            headers["X-EBAY-C-ENDUSERCTX"] = f"affiliateCampaignId={campaign}"
        resp = await client.get(
            f"{EBAY_API}/buy/browse/v1/item_summary/search",
            params={"q": query, "limit": str(max(1, min(limit, 50)))},
            headers=headers,
        )
    if resp.status_code >= 400:
        raise AffiliateError(f"Recherche eBay refusée (HTTP {resp.status_code}) : {resp.text[:200]}")
    items = []
    for it in resp.json().get("itemSummaries", []) or []:
        link = it.get("itemAffiliateWebUrl") or it.get("itemWebUrl") or ""
        if not is_http_url(link):
            continue
        price = it.get("price") or {}
        try:
            value = float(price.get("value")) if price.get("value") is not None else None
        except (TypeError, ValueError):
            value = None
        items.append(
            {
                "external_id": str(it.get("itemId", "")),
                "title": it.get("title", "")[:500],
                "url": link,
                "image_url": (it.get("image") or {}).get("imageUrl", ""),
                "price": value,
                "currency": price.get("currency", "EUR"),
                "source": "ebay",
                "affiliated": bool(it.get("itemAffiliateWebUrl")),
            }
        )
    return items
