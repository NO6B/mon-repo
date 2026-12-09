"""Commande chez le fournisseur (BigBuy, CJ) à la demande, et récupération du suivi quand l'API le permet.

Aucune commande n'est jamais passée sans clic de confirmation : c'est votre argent.
- BigBuy : vérification (/order/check/multishipping) puis création (/order/create/multishipping).
  Le suivi n'est PAS documenté dans l'API : à saisir à la main.
- CJ : création de la commande (payType=3 = non payée) ; vous réglez ensuite le solde dans votre compte CJ.
  Le suivi est lu via getOrderDetail quand CJ le fournit.
"""

from __future__ import annotations

import json
from typing import Any

import httpx
from sqlalchemy.orm import Session

from models import ORDER_ORDERED, ORDER_SHIPPED, CustomerOrder
from suppliers import _CJ_BASE, BigBuyProvider, CJDropshippingProvider, SupplierError, supplier_config_key


class FulfillError(Exception):
    pass


def _supplier_of(lines: list[dict]) -> str:
    kinds = {("bigbuy" if (l.get("sku") or "").startswith("BB-") else "cj" if (l.get("sku") or "").startswith("CJ-") else "") for l in lines}
    if len(kinds) != 1 or "" in kinds:
        raise FulfillError("Commande automatique possible seulement si tous les produits viennent du même fournisseur (SKU BB- ou CJ-). Sinon commandez à la main.")
    return kinds.pop()


def _names(full: str) -> tuple[str, str]:
    parts = (full or "").strip().split(" ", 1)
    return parts[0], (parts[1] if len(parts) > 1 else parts[0])


def _addr(c: dict) -> str:
    return ", ".join(x for x in (c.get("adresse1"), c.get("adresse2")) if x)


async def bigbuy_order(o: CustomerOrder, cfg: dict, confirm: bool) -> dict[str, Any]:
    prov = BigBuyProvider(cfg)
    if not prov.is_configured:
        raise FulfillError("BigBuy n'est pas configuré (Sources de produits).")
    c, lines = json.loads(o.customer_json), json.loads(o.lines_json)
    if not (c.get("pays_code") or "").strip():
        raise FulfillError("Code pays (ex : FR) manquant sur la commande : commandez à la main.")
    first, last = _names(c.get("nom", ""))
    body = {"order": {
        "internalReference": f"{o.channel}-{o.external_order_id}"[:50], "language": "fr",
        "paymentMethod": prov.get("BIGBUY_PAYMENT_METHOD") or "moneybox",
        "carriers": [{"name": n.strip()} for n in (prov.get("BIGBUY_CARRIERS") or "").split(",") if n.strip()],
        "shippingAddress": {"firstName": first, "lastName": last, "country": c["pays_code"].upper(), "postcode": c.get("cp", ""),
                            "town": c.get("ville", ""), "address": _addr(c), "phone": c.get("tel", ""), "email": c.get("email", ""), "comment": ""},
        "products": [{"reference": l["sku"][3:], "quantity": int(l["qte"])} for l in lines]}}
    path = "/rest/order/create/multishipping.json" if confirm else "/rest/order/check/multishipping.json"
    async with prov._client() as client:
        r = await client.post(path, json=body)
    if r.status_code >= 400:
        raise FulfillError(f"BigBuy HTTP {r.status_code} : {r.text[:300]}")
    data = r.json() if r.content else {}
    return {"raw": data, "ref": f"BB:{(data.get('id') if isinstance(data, dict) else '') or ''}"}


async def cj_order(o: CustomerOrder, cfg: dict) -> dict[str, Any]:
    prov = CJDropshippingProvider(cfg)
    if not prov.is_configured:
        raise FulfillError("CJ n'est pas configuré (Sources de produits).")
    logistic = prov.get("CJ_LOGISTIC_NAME")
    if not logistic:
        raise FulfillError("Renseignez « Nom EXACT du transporteur CJ » dans Sources de produits > CJ.")
    c, lines = json.loads(o.customer_json), json.loads(o.lines_json)
    if not (c.get("pays_code") or "").strip():
        raise FulfillError("Code pays (ex : FR) manquant sur la commande : commandez à la main.")
    body = {"orderNumber": f"{o.channel}-{o.external_order_id}"[:50], "shippingCountryCode": c["pays_code"].upper(),
            "shippingCountry": c.get("pays", ""), "shippingProvince": c.get("province") or c.get("ville", ""), "shippingCity": c.get("ville", ""),
            "shippingCustomerName": c.get("nom", ""), "shippingAddress": _addr(c), "shippingZip": c.get("cp", ""),
            "shippingPhone": c.get("tel", ""), "email": c.get("email", ""), "logisticName": logistic,
            "fromCountryCode": (prov.get("CJ_COUNTRY_CODE") or "CN").upper(), "payType": 3,
            "products": [{"sku": l["sku"][3:], "quantity": int(l["qte"])} for l in lines]}
    async with httpx.AsyncClient(timeout=45.0) as client:
        token = await prov._token(client)
        r = await client.post(f"{_CJ_BASE}/shopping/order/createOrderV2", json=body, headers={"CJ-Access-Token": token})
    data = r.json() if r.content else {}
    if r.status_code >= 400 or not data.get("result"):
        raise FulfillError(f"CJ a refusé la commande : {data.get('message', r.text[:200])}")
    return {"raw": data, "ref": f"CJ:{(data.get('data') or {}).get('orderId', '')}"}


async def preview_or_order(db: Session, o: CustomerOrder, cfgs: dict, confirm: bool) -> dict[str, Any]:
    kind = _supplier_of(json.loads(o.lines_json))
    sup = cfgs.get(supplier_config_key(kind), {})
    try:
        res = await (bigbuy_order(o, sup, confirm) if kind == "bigbuy" else cj_order(o, sup) if confirm else _cj_preview(o))
    except (SupplierError, httpx.HTTPError) as exc:
        raise FulfillError(str(exc)) from exc
    if confirm:
        o.supplier_order_ref, o.status, o.last_error = res["ref"], ORDER_ORDERED, ""
        db.commit()
    return {"supplier": kind, "ref": res.get("ref", ""), "details": res.get("raw")}


async def _cj_preview(o: CustomerOrder) -> dict[str, Any]:
    return {"raw": {"info": "CJ ne propose pas de simulation : la commande sera créée NON PAYÉE chez CJ, vous la réglez ensuite dans votre compte CJ."}, "ref": ""}


async def refresh_cj_tracking(db: Session, cfgs: dict) -> int:
    """Lit le suivi des commandes CJ (si CJ le fournit) et l'envoie au client. Retourne le nombre envoyé."""
    from orders import OrderError, push_tracking

    prov = CJDropshippingProvider(cfgs.get(supplier_config_key("cj"), {}))
    if not prov.is_configured:
        return 0
    n = 0
    pending = db.query(CustomerOrder).filter(CustomerOrder.status == ORDER_ORDERED, CustomerOrder.supplier_order_ref.like("CJ:%"),
                                              CustomerOrder.tracking_number == "").all()
    async with httpx.AsyncClient(timeout=30.0) as client:
        for o in pending:
            try:
                token = await prov._token(client)
                r = await client.get(f"{_CJ_BASE}/shopping/order/getOrderDetail", params={"orderId": o.supplier_order_ref[3:]},
                                     headers={"CJ-Access-Token": token})
                d = (r.json().get("data") or {}) if r.status_code < 400 else {}
                track = d.get("trackNumber") or d.get("trackingNumber") or ""
                if not track:
                    continue
                o.tracking_number, o.carrier = str(track), str(d.get("logisticName") or "")
                await push_tracking(db, o, cfgs)
                if o.channel not in ("shopify", "woocommerce"):
                    o.status = ORDER_SHIPPED  # eBay/Amazon : suivi à reporter à la main sur la plateforme
                db.commit()
                n += 1
            except (OrderError, SupplierError, httpx.HTTPError, ValueError) as exc:
                o.last_error = str(exc)[:300]
                db.commit()
    return n
