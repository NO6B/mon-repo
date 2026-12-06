"""Connecteurs fournisseurs (CSV, flux JSON REST et catalogue de demonstration)."""

from __future__ import annotations

import csv
import io
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Optional

import httpx


@dataclass
class SupplierProductRecord:
    """Structure normalisee d'un produit provenant d'un fournisseur."""

    sku: str
    ean: str
    title: str
    description: str
    category: str
    image_url: str
    source_name: str
    source_url: str
    buy_price: float
    shipping_cost: float
    other_fees: float
    suggested_sell_price: Optional[float]
    stock: int


def _to_float(value: Any, default: float = 0.0) -> float:
    if value is None or value == "":
        return default
    try:
        return float(str(value).replace(",", ".").strip())
    except (TypeError, ValueError):
        return default


def _to_int(value: Any, default: int = 0) -> int:
    if value is None or value == "":
        return default
    try:
        return int(float(str(value).strip()))
    except (TypeError, ValueError):
        return default


def parse_csv_products(csv_text: str, source_name: str = "CSV Import") -> list[SupplierProductRecord]:
    """Parse un contenu CSV UTF-8 en liste de produits normalises."""
    reader = csv.DictReader(io.StringIO(csv_text.lstrip("\ufeff")))
    records: list[SupplierProductRecord] = []
    for row in reader:
        sku = (row.get("sku") or row.get("SKU") or "").strip()
        title = (row.get("title") or row.get("titre") or "").strip()
        if not sku or not title:
            continue

        suggested = row.get("sell_price") or row.get("prix_vente") or row.get("retail_price")
        records.append(
            SupplierProductRecord(
                sku=sku,
                ean=(row.get("ean") or row.get("upc") or row.get("gtin") or "").strip(),
                title=title,
                description=(row.get("description") or "").strip(),
                category=(row.get("category") or row.get("categorie") or "Général").strip(),
                image_url=(row.get("image_url") or row.get("image") or "").strip(),
                source_name=(row.get("source_name") or row.get("source") or source_name).strip(),
                source_url=(row.get("source_url") or "").strip(),
                buy_price=_to_float(row.get("buy_price") or row.get("prix_achat"), 0.0),
                shipping_cost=_to_float(row.get("shipping_cost") or row.get("frais_port"), 0.0),
                other_fees=_to_float(row.get("other_fees") or row.get("autres_frais"), 0.0),
                suggested_sell_price=_to_float(suggested) if suggested not in (None, "") else None,
                stock=max(0, _to_int(row.get("stock") or row.get("quantity"), 0)),
            )
        )
    return records


class CsvSupplierConnector:
    """Charge des produits et mises a jour de stock depuis un fichier CSV local."""

    def __init__(self, csv_path: Path) -> None:
        self.csv_path = csv_path

    def load_products(self) -> list[SupplierProductRecord]:
        if not self.csv_path.exists():
            return []
        content = self.csv_path.read_text(encoding="utf-8")
        return parse_csv_products(content, source_name=self.csv_path.name)


class JsonFeedSupplierConnector:
    """Client asynchrone pour interroger un flux fournisseur JSON structure."""

    def __init__(self, feed_url: str, bearer_token: str = "", timeout: float = 15.0) -> None:
        self.feed_url = feed_url.strip()
        self.bearer_token = bearer_token.strip()
        self.timeout = timeout

    async def fetch_products(self) -> list[SupplierProductRecord]:
        if not self.feed_url:
            return []

        headers = {"Accept": "application/json"}
        if self.bearer_token:
            headers["Authorization"] = f"Bearer {self.bearer_token}"

        async with httpx.AsyncClient(timeout=self.timeout) as client:
            resp = await client.get(self.feed_url, headers=headers)
            resp.raise_for_status()
            payload = resp.json()

        items = payload if isinstance(payload, list) else payload.get("items", payload.get("products", []))
        records: list[SupplierProductRecord] = []
        for item in items:
            if not isinstance(item, dict):
                continue
            sku = str(item.get("sku", "")).strip()
            title = str(item.get("title", "")).strip()
            if not sku or not title:
                continue
            suggested = item.get("sell_price") or item.get("recommended_price")
            records.append(
                SupplierProductRecord(
                    sku=sku,
                    ean=str(item.get("ean") or item.get("gtin") or "").strip(),
                    title=title,
                    description=str(item.get("description") or "").strip(),
                    category=str(item.get("category") or "Général").strip(),
                    image_url=str(item.get("image_url") or "").strip(),
                    source_name=str(item.get("source_name") or "Flux JSON").strip(),
                    source_url=str(item.get("source_url") or self.feed_url).strip(),
                    buy_price=_to_float(item.get("buy_price"), 0.0),
                    shipping_cost=_to_float(item.get("shipping_cost"), 0.0),
                    other_fees=_to_float(item.get("other_fees"), 0.0),
                    suggested_sell_price=_to_float(suggested) if suggested not in (None, "") else None,
                    stock=max(0, _to_int(item.get("stock"), 0)),
                )
            )
        return records


class DemoSupplierConnector:
    """Genere des opportunites fournisseurs realistes pour tester immediatement."""

    @staticmethod
    def get_opportunities() -> list[SupplierProductRecord]:
        return [
            SupplierProductRecord(
                sku="SUP-AUDIO-001",
                ean="4006381333931",
                title="Casque Audio Bluetooth ANC Pro - Autonomie 40h",
                description="Casque sans fil à réduction active de bruit, charge rapide USB-C et microphone HD.",
                category="Audio & Hi-Fi",
                image_url="https://images.unsplash.com/photo-1505740420928-5e560c06d30e?w=600",
                source_name="GrossisteTech EU",
                source_url="",
                buy_price=24.50,
                shipping_cost=4.50,
                other_fees=1.00,
                suggested_sell_price=69.90,
                stock=42,
            ),
            SupplierProductRecord(
                sku="SUP-HOME-002",
                ean="5901234123457",
                title="Lampe de Bureau LED Architecte Orientable USB-C",
                description="Éclairage 3 températures de couleur, variateur tactile et bras articulé aluminium.",
                category="Maison & Bureau",
                image_url="https://images.unsplash.com/photo-1507473885765-e6ed057f782c?w=600",
                source_name="NordicHome Supply",
                source_url="",
                buy_price=14.00,
                shipping_cost=3.80,
                other_fees=0.70,
                suggested_sell_price=44.90,
                stock=28,
            ),
            SupplierProductRecord(
                sku="SUP-FIT-003",
                ean="3666154123452",
                title="Pistolet de Massage Musculaire Silencieux 6 Têtes",
                description="Moteur brushless 30 vitesses, écran LCD tactile et mallette de transport incluse.",
                category="Sport & Bien-être",
                image_url="https://images.unsplash.com/photo-1517836357463-d25dfeac3438?w=600",
                source_name="EuroFit Wholesale",
                source_url="",
                buy_price=19.90,
                shipping_cost=4.20,
                other_fees=0.90,
                suggested_sell_price=59.90,
                stock=19,
            ),
            SupplierProductRecord(
                sku="SUP-ACC-004",
                ean="",
                title="Support Smartphone Magnétique Voiture Ventilation",
                description="Aimant N52 ultra-puissant, rotation 360°, compatible MagSafe (sans EAN pour test).",
                category="Accessoires Auto",
                image_url="https://images.unsplash.com/photo-1511707171634-5f897ff02aa9?w=600",
                source_name="DirectAccessory",
                source_url="",
                buy_price=4.20,
                shipping_cost=1.90,
                other_fees=0.40,
                suggested_sell_price=19.90,
                stock=85,
            ),
            SupplierProductRecord(
                sku="SUP-KIT-005",
                ean="4902505123450",
                title="Balance de Cuisine Connectée Inox 0.1g Précision",
                description="Plateau acier inoxydable étanche, minuteur intégré et synchronisation application.",
                category="Cuisine",
                image_url="https://images.unsplash.com/photo-1556910103-1c02745aae4d?w=600",
                source_name="NordicHome Supply",
                source_url="",
                buy_price=16.50,
                shipping_cost=3.50,
                other_fees=0.50,
                suggested_sell_price=23.00,
                stock=12,
            ),
        ]
