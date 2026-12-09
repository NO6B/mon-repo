"""Commandes clients : import automatique (Shopify, WooCommerce), fiche de commande fournisseur, envoi du suivi.

Le site NE passe PAS la commande chez le fournisseur à votre place : cela dépense votre argent et doit
rester une décision humaine. Il vous donne tout ce qu'il faut (adresse, produits, lien) puis envoie
automatiquement le numéro de suivi au client sur la boutique.
"""

from __future__ import annotations

import json
from typing import Any

import httpx
from sqlalchemy.orm import Session

from models import ORDER_ERROR, ORDER_NEW, ORDER_SHIPPED, CustomerOrder, Product
from publishers import ShopifyPublisher, WooCommercePublisher, build_publisher


class OrderError(Exception):
    pass


def _save_order(db: Session, channel: str, ext_id: str, name: str, customer: dict, lines: list, total: float) -> bool:
    if db.query(CustomerOrder).filter_by(channel=channel, external_order_id=ext_id).first():
        return False
    db.add(CustomerOrder(channel=channel, external_order_id=ext_id, order_name=name, status=ORDER_NEW,
                         customer_json=json.dumps(customer, ensure_ascii=False),
                         lines_json=json.dumps(lines, ensure_ascii=False), total=total))
    return True


async def fetch_shopify_orders(db: Session, configs: dict) -> int:
    pub = build_publisher("shopify", configs)
    if not isinstance(pub, ShopifyPublisher):
        return 0
    await pub._ensure_token()
    if not pub.is_configured:
        return 0
    if pub.token_error:
        raise OrderError(pub.token_error)
    async with httpx.AsyncClient(timeout=30.0) as c:
        r = await c.get(f"{pub._base_url()}/orders.json", headers=pub._headers(),
                        params={"status": "open", "financial_status": "paid", "fulfillment_status": "unfulfilled", "limit": "50"})
    if r.status_code in (401, 403):
        raise OrderError("Shopify refuse la lecture des commandes : ajoutez les droits read_orders (et write_merchant_managed_fulfillment_orders) à l'application, puis réinstallez-la.")
    if r.status_code >= 400:
        raise OrderError(f"Shopify HTTP {r.status_code} : {r.text[:200]}")
    new = 0
    for o in r.json().get("orders", []):
        a = o.get("shipping_address") or {}
        customer = {"nom": a.get("name", ""), "adresse1": a.get("address1", ""), "adresse2": a.get("address2") or "",
                    "cp": a.get("zip", ""), "ville": a.get("city", ""), "pays": a.get("country", ""), "province": a.get("province") or "",
                    "pays_code": a.get("country_code", ""), "tel": a.get("phone") or o.get("phone") or "",
                    "email": o.get("email") or ""}
        lines = [{"sku": li.get("sku") or "", "titre": li.get("title", ""), "qte": int(li.get("quantity", 1)),
                  "prix": float(li.get("price", 0) or 0)} for li in o.get("line_items", [])]
        if _save_order(db, "shopify", str(o["id"]), str(o.get("name", o["id"])), customer, lines, float(o.get("total_price", 0) or 0)):
            new += 1
    db.commit()
    return new


async def fetch_woo_orders(db: Session, configs: dict) -> int:
    pub = build_publisher("woocommerce", configs)
    if not isinstance(pub, WooCommercePublisher) or not pub.is_configured:
        return 0
    async with httpx.AsyncClient(timeout=30.0) as c:
        r = await c.get(pub._endpoint("orders"), auth=pub._auth(), params={"status": "processing", "per_page": "50"})
    if r.status_code >= 400:
        raise OrderError(f"WooCommerce HTTP {r.status_code} : {r.text[:200]}")
    new = 0
    for o in r.json():
        a = o.get("shipping") or {}
        b = o.get("billing") or {}
        if not a.get("address_1"):
            a = b
        customer = {"nom": f"{a.get('first_name','')} {a.get('last_name','')}".strip(), "adresse1": a.get("address_1", ""),
                    "adresse2": a.get("address_2", ""), "cp": a.get("postcode", ""), "ville": a.get("city", ""),
                    "pays": a.get("country", ""), "pays_code": a.get("country", ""), "tel": b.get("phone", ""), "email": b.get("email", "")}
        lines = [{"sku": li.get("sku") or "", "titre": li.get("name", ""), "qte": int(li.get("quantity", 1)),
                  "prix": float(li.get("price", 0) or 0)} for li in o.get("line_items", [])]
        if _save_order(db, "woocommerce", str(o["id"]), f"#{o.get('number', o['id'])}", customer, lines, float(o.get("total", 0) or 0)):
            new += 1
    db.commit()
    return new


def order_view(db: Session, o: CustomerOrder) -> dict[str, Any]:
    """Prépare l'affichage : adresse, lignes, fournisseur et coût d'achat estimé (données de votre catalogue)."""
    lines = json.loads(o.lines_json or "[]")
    cost = 0.0
    for ln in lines:
        p = db.query(Product).filter_by(sku=ln.get("sku", "")).first() if ln.get("sku") else None
        ln["fournisseur"] = (p.source_name if p else "") or "?"
        ln["lien"] = (p.source_url if p else "") or ""
        ln["achat"] = float(p.buy_price) if p else None
        if p:
            cost += (float(p.buy_price) + float(p.shipping_cost or 0)) * ln["qte"]
    return {"o": o, "c": json.loads(o.customer_json or "{}"), "lines": lines, "cost": cost, "profit": o.total - cost if cost else None}


async def push_tracking(db: Session, o: CustomerOrder, configs: dict) -> str:
    """Envoie le numéro de suivi à la boutique (le client est prévenu). Retourne un message."""
    if o.channel == "shopify":
        pub = build_publisher("shopify", configs)
        await pub._ensure_token()
        if pub.token_error or not pub.is_configured:
            raise OrderError(pub.token_error or "Shopify non configuré")
        async with httpx.AsyncClient(timeout=30.0) as c:
            fo = await c.get(f"{pub._base_url()}/orders/{o.external_order_id}/fulfillment_orders.json", headers=pub._headers())
            if fo.status_code >= 400:
                raise OrderError(f"Shopify HTTP {fo.status_code} : droit write_merchant_managed_fulfillment_orders manquant ? {fo.text[:150]}")
            ids = [{"fulfillment_order_id": f["id"]} for f in fo.json().get("fulfillment_orders", []) if f.get("status") in ("open", "in_progress")]
            if not ids:
                raise OrderError("Aucune expédition à créer (commande déjà expédiée ?)")
            r = await c.post(f"{pub._base_url()}/fulfillments.json", headers=pub._headers(), json={"fulfillment": {
                "line_items_by_fulfillment_order": ids, "notify_customer": True,
                "tracking_info": {"number": o.tracking_number, "company": o.carrier or "Autre"}}})
        if r.status_code >= 400:
            raise OrderError(f"Shopify HTTP {r.status_code} : {r.text[:200]}")
    elif o.channel == "woocommerce":
        pub = build_publisher("woocommerce", configs)
        async with httpx.AsyncClient(timeout=30.0) as c:
            note = f"Votre colis est expédié. Transporteur : {o.carrier or 'voir suivi'}. Numéro de suivi : {o.tracking_number}"
            n = await c.post(pub._endpoint(f"orders/{o.external_order_id}/notes"), auth=pub._auth(), json={"note": note, "customer_note": True})
            r = await c.put(pub._endpoint(f"orders/{o.external_order_id}"), auth=pub._auth(), json={"status": "completed"})
        if n.status_code >= 400 or r.status_code >= 400:
            raise OrderError(f"WooCommerce HTTP {max(n.status_code, r.status_code)}")
    else:
        return "Suivi enregistré ici. Pour eBay/Amazon/autre : saisissez-le vous-même sur la plateforme (non automatisé)."
    o.status = ORDER_SHIPPED
    o.last_error = ""
    db.commit()
    return "Suivi envoyé au client."
