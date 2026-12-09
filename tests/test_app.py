"""Tests : publishers (HTTP simulé au niveau transport), fournisseurs, synchronisation et API FastAPI."""

from __future__ import annotations

import sys
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

ROOT_DIR = Path(__file__).resolve().parents[1]
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))


@pytest.fixture(autouse=True)
def isolated_db(tmp_path, monkeypatch):
    db_file = tmp_path / "test_publisher.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{db_file}")
    monkeypatch.setenv("SYNC_ON_START", "false")
    monkeypatch.delenv("APP_PASSWORD", raising=False)
    import importlib

    import database
    import engine
    import main
    import models

    importlib.reload(database)
    importlib.reload(models)
    importlib.reload(engine)
    import orders
    importlib.reload(orders)
    importlib.reload(main)
    yield main


def _mock_transport(monkeypatch, handler):
    transport = httpx.MockTransport(handler)
    real = httpx.AsyncClient

    def patched(*args, **kwargs):
        kwargs["transport"] = transport
        return real(*args, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", patched)


def test_gtin_validation():
    from publishers import is_valid_gtin

    assert is_valid_gtin("4006381333931") is True
    assert is_valid_gtin("3666154123452") is True
    assert is_valid_gtin("4006381333932") is False
    assert is_valid_gtin("12345") is False
    assert is_valid_gtin("") is False


def test_prepublication_validation_rules():
    from models import Product
    from publishers import MarketplaceApiPublisher, ShopifyPublisher

    valid_prod = Product(
        sku="TEST-1", ean="4006381333931", title="Casque Audio Test",
        image_url="https://example.com/img.jpg", total_cost=20.0, sell_price=50.0, net_profit=23.0, stock=10,
    )
    ebay_pub = MarketplaceApiPublisher(marketplace="ebay")
    shopify_pub = ShopifyPublisher()
    assert ebay_pub.validate_product(valid_prod).is_valid is True
    assert shopify_pub.validate_product(valid_prod).is_valid is True

    no_ean = Product(
        sku="TEST-2", ean="", title="Produit sans EAN",
        image_url="https://example.com/img.jpg", total_cost=10.0, sell_price=30.0, net_profit=15.0, stock=5,
    )
    assert shopify_pub.validate_product(no_ean).is_valid is True
    res_ebay = ebay_pub.validate_product(no_ean)
    assert res_ebay.is_valid is False
    assert "EAN/UPC" in res_ebay.error_summary

    bad_prod = Product(
        sku="TEST-3", ean="4006381333931", title="X", image_url="ftp://invalid",
        total_cost=30.0, sell_price=25.0, net_profit=-8.0, stock=0,
    )
    res_bad = ebay_pub.validate_product(bad_prod)
    assert res_bad.is_valid is False
    assert len(res_bad.errors) == 4


def test_no_simulation_left_in_code():
    """Aucun mode simulation : ni dans le code, ni dans l'interface, ni dans l'API."""
    for name in ("publishers.py", "engine.py", "main.py", "suppliers.py", "connectors.py", "templates/index.html"):
        text = (ROOT_DIR / name).read_text(encoding="utf-8").lower()
        assert "simulation" not in text, name
        assert "[sim" not in text and "sim-" not in text, name


@pytest.mark.asyncio
async def test_live_publishers_with_mocked_http(monkeypatch):
    from models import ChannelOffer, Product
    from publishers import MarketplaceApiPublisher, ShopifyPublisher, WooCommercePublisher

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "myshopify.com/admin/api/2024-10/products/998877.json" in url and request.method == "GET":
            return httpx.Response(200, json={"product": {"id": 998877, "handle": "test-prod", "status": "active"}})
        if "myshopify.com/admin/api/2024-10/products/998877.json" in url:
            return httpx.Response(200, json={"product": {"id": 998877, "handle": "test-prod"}})
        if "myshopify.com/admin/api/2024-10/variants/1122.json" in url:
            return httpx.Response(200, json={"variant": {"id": 1122}})
        if "myshopify.com/admin/api/2024-10/products.json" in url:
            return httpx.Response(201, json={"product": {"id": 998877, "handle": "test-prod", "variants": [{"id": 1122, "inventory_item_id": 3344}]}})
        if "myshopify.com/admin/api/2024-10/locations.json" in url:
            return httpx.Response(200, json={"locations": [{"id": 5566}]})
        if "myshopify.com/admin/api/2024-10/inventory_levels/set.json" in url:
            return httpx.Response(200, json={"inventory_level": {"available": 15}})
        if "wp-json/wc/v3/products/4455" in url and request.method == "GET":
            return httpx.Response(200, json={"id": 4455, "status": "publish", "permalink": "https://woo.test/product/test"})
        if "wp-json/wc/v3/products/4455" in url:
            return httpx.Response(200, json={"id": 4455, "permalink": "https://woo.test/product/test"})
        if "wp-json/wc/v3/products" in url:
            return httpx.Response(201, json={"id": 4455, "permalink": "https://woo.test/product/test"})
        if "ebay.com/identity/v1/oauth2/token" in url:
            return httpx.Response(200, json={"access_token": "ebay-tok-123", "expires_in": 7200})
        if "/sell/account/v1/payment_policy" in url:
            return httpx.Response(200, json={"paymentPolicies": [{"paymentPolicyId": "PP-1"}]})
        if "/sell/account/v1/return_policy" in url:
            return httpx.Response(200, json={"returnPolicies": [{"returnPolicyId": "RP-1"}]})
        if "/sell/account/v1/fulfillment_policy" in url:
            return httpx.Response(200, json={"fulfillmentPolicies": [{"fulfillmentPolicyId": "FP-1"}]})
        if "/commerce/taxonomy/v1/category_tree/" in url:
            return httpx.Response(200, json={"categorySuggestions": [{"category": {"categoryId": "15032"}}]})
        if "/sell/inventory/v1/bulk_update_price_quantity" in url:
            return httpx.Response(200, json={"responses": [{"statusCode": 200}]})
        if "/sell/inventory/v1/inventory_item/" in url:
            return httpx.Response(204)
        if "/sell/inventory/v1/offer/OFFER-777/publish" in url:
            return httpx.Response(200, json={"listingId": "LST-888"})
        if "/sell/inventory/v1/offer/OFFER-777/withdraw" in url:
            return httpx.Response(200, json={})
        if "/sell/inventory/v1/offer/OFFER-777" in url and request.method == "GET":
            return httpx.Response(200, json={"offerId": "OFFER-777", "status": "PUBLISHED", "listing": {"listingId": "LST-888"}})
        if "/sell/inventory/v1/offer" in url and request.method == "POST":
            return httpx.Response(201, json={"offerId": "OFFER-777"})
        if "api.amazon.com/auth/o2/token" in url:
            return httpx.Response(200, json={"access_token": "amz-tok-999", "expires_in": 3600})
        if "/listings/2021-08-01/items/" in url and request.method == "GET":
            return httpx.Response(200, json={"summaries": [{"asin": "B0TESTASIN1"}]})
        if "/listings/2021-08-01/items/" in url:
            return httpx.Response(200, json={"sku": "SKU-LIVE-1", "status": "ACCEPTED", "submissionId": "SUB-1"})
        return httpx.Response(404, json={"message": f"Unhandled mock URL {request.method} {url}"})

    _mock_transport(monkeypatch, handler)

    prod = Product(
        sku="SKU-LIVE-1", ean="4006381333931", title="Produit Live Multi-Canaux", description="Description complete",
        image_url="https://example.com/p.jpg", total_cost=15.0, sell_price=49.90, net_profit=25.0, stock=15,
    )

    shp = ShopifyPublisher(store_domain="demo.myshopify.com", access_token="shpat_xxx")
    r_shp = await shp.publish_listing(prod)
    assert r_shp.success is True and r_shp.external_listing_id == "998877"

    woo = WooCommercePublisher(site_url="https://woo.test", consumer_key="ck_123", consumer_secret="cs_456")
    r_woo = await woo.publish_listing(prod)
    assert r_woo.success is True and r_woo.external_listing_id == "4455"

    ebay = MarketplaceApiPublisher(
        marketplace="ebay",
        config_overrides={"EBAY_ENV": "sandbox", "EBAY_CLIENT_ID": "cid", "EBAY_CLIENT_SECRET": "csec", "EBAY_REFRESH_TOKEN": "ref"},
    )
    r_ebay = await ebay.publish_listing(prod)
    assert r_ebay.success is True and r_ebay.external_listing_id == "OFFER-777"

    amz = MarketplaceApiPublisher(
        marketplace="amazon",
        config_overrides={
            "AMAZON_SANDBOX": "false", "AMAZON_SELLER_ID": "SELLER123", "AMAZON_LWA_CLIENT_ID": "acid",
            "AMAZON_LWA_CLIENT_SECRET": "asec", "AMAZON_LWA_REFRESH_TOKEN": "aref",
        },
    )
    r_amz = await amz.publish_listing(prod)
    assert r_amz.success is True and r_amz.external_listing_id == "SUB-1"
    assert r_amz.external_url == "https://www.amazon.fr/dp/B0TESTASIN1"
    assert r_shp.external_url == "https://demo.myshopify.com/products/test-prod"
    assert r_woo.external_url == "https://woo.test/product/test"

    for pub, ext_inv, ext_id in [
        (shp, "1122:3344", "998877"), (woo, "", "4455"), (ebay, "", "OFFER-777"), (amz, "", "SUB-1"),
    ]:
        offer = ChannelOffer(product=prod, channel=pub.channel_name, external_listing_id=ext_id, external_inventory_id=ext_inv)
        ver = await pub.verify_listing(offer)
        assert ver.success is True, ver.message
        up = await pub.update_stock_price(offer)
        assert up.success is True, up.message
        unp = await pub.unpublish_listing(offer)
        assert unp.success is True, unp.message


@pytest.mark.asyncio
async def test_unpublish_without_remote_id_does_nothing_remote(monkeypatch):
    from models import ChannelOffer, Product
    from publishers import ShopifyPublisher

    def handler(request):  # aucun appel réseau ne doit partir
        raise AssertionError("appel réseau inattendu")

    _mock_transport(monkeypatch, handler)
    prod = Product(sku="S", title="Test", stock=1)
    res = await ShopifyPublisher(store_domain="d.myshopify.com", access_token="x").unpublish_listing(
        ChannelOffer(product=prod, channel="shopify", external_listing_id="")
    )
    assert res.success is True


def _bigbuy_handler(request: httpx.Request) -> httpx.Response:
    assert request.headers["authorization"] == "Bearer BB-KEY"
    path = request.url.path
    if path.endswith("taxonomies.json"):
        return httpx.Response(200, json=[{"id": 10, "name": "Maison", "parentTaxonomy": 0}, {"id": 11, "name": "Sous", "parentTaxonomy": 10}])
    if path.endswith("/products.json"):
        return httpx.Response(200, json=[
            {"id": 1, "sku": "S1", "ean13": "4006381333931", "wholesalePrice": 10.0, "retailPrice": 20.0},
            {"id": 2, "sku": "S2", "ean13": "", "wholesalePrice": 5.0},
        ])
    if path.endswith("productsinformation.json"):
        return httpx.Response(200, json=[
            {"id": 1, "name": "Lampe de bureau LED", "description": "<p>Belle lampe</p>", "url": "https://bigbuy.eu/p1"},
            {"id": 2, "name": "Produit sans stock"},
        ])
    if path.endswith("productsstockbyhandlingdays.json"):
        return httpx.Response(200, json=[
            {"id": 1, "stocks": [{"quantity": 4}, {"quantity": 3}]},
            {"id": 2, "stocks": [{"quantity": 0}]},
        ])
    if path.endswith("productsimages.json"):
        return httpx.Response(200, json=[
            {"id": 1, "images": [{"url": "https://img/a.jpg", "isCover": False}, {"url": "https://img/cover.jpg", "isCover": True}]},
            {"id": 2, "images": [{"url": "https://img/b.jpg", "isCover": True}]},
        ])
    return httpx.Response(404)


@pytest.mark.asyncio
async def test_bigbuy_provider_maps_real_fields(monkeypatch):
    from suppliers import BigBuyProvider

    _mock_transport(monkeypatch, _bigbuy_handler)
    provider = BigBuyProvider({"BIGBUY_API_KEY": "BB-KEY", "BIGBUY_DEFAULT_SHIPPING": "4.50"})
    ok, msg = await provider.check()
    assert ok is True, msg
    records = await provider.fetch_products(50)
    assert len(records) == 1  # le produit sans stock est écarté
    rec = records[0]
    assert rec.sku == "BB-S1" and rec.ean == "4006381333931"
    assert rec.buy_price == 10.0 and rec.shipping_cost == 4.5 and rec.stock == 7
    assert rec.image_url == "https://img/cover.jpg" and rec.title == "Lampe de bureau LED"


def _cj_handler(request: httpx.Request) -> httpx.Response:
    path = request.url.path
    if path.endswith("getAccessToken"):
        return httpx.Response(200, json={"code": 200, "result": True, "data": {"accessToken": "TOK"}})
    if "frankfurter" in str(request.url):
        return httpx.Response(200, json={"rates": {"EUR": 0.5}})
    assert request.headers.get("cj-access-token") == "TOK"
    if path.endswith("/product/listV2"):
        return httpx.Response(200, json={"code": 200, "result": True, "data": {"totalPages": 1, "content": [{"productList": [{"id": "P1"}]}]}})
    if path.endswith("/product/query"):
        return httpx.Response(200, json={"code": 200, "result": True, "data": {
            "productNameEn": "Montre sport", "bigImage": "https://img/w.jpg", "description": "desc",
            "variants": [
                {"variantSku": "CJ-V-EXPENSIVE", "variantSellPrice": 20.0, "barcode": "", "inventories": [{"countryCode": "CN", "totalInventory": 5}]},
                {"variantSku": "CJ-V-CHEAP", "variantSellPrice": "10.0", "barcode": "4006381333931", "inventories": [{"countryCode": "CN", "totalInventory": 9}]},
                {"variantSku": "CJ-V-EMPTY", "variantSellPrice": 1.0, "inventories": [{"countryCode": "CN", "totalInventory": 0}]},
            ]}})
    return httpx.Response(404)


@pytest.mark.asyncio
async def test_cj_provider_converts_usd_and_picks_cheapest_in_stock(monkeypatch):
    import suppliers
    from suppliers import CJDropshippingProvider

    async def no_sleep(_):
        return None

    monkeypatch.setattr(suppliers.asyncio, "sleep", no_sleep)
    suppliers._cj_token_cache.clear()
    _mock_transport(monkeypatch, _cj_handler)
    provider = CJDropshippingProvider({"CJ_API_KEY": "CJ-KEY", "CJ_USD_EUR_RATE": "0.9"})
    records = await provider.fetch_products(10)
    assert len(records) == 1
    rec = records[0]
    assert rec.sku == "CJ-CJ-V-CHEAP" and rec.buy_price == 9.0 and rec.stock == 9 and rec.ean == "4006381333931"
    assert rec.source_url == ""  # aucun lien inventé

    # Sans taux saisi : taux BCE réel via frankfurter
    provider = CJDropshippingProvider({"CJ_API_KEY": "CJ-KEY"})
    records = await provider.fetch_products(10)
    assert records[0].buy_price == 5.0


def test_supplier_sync_end_to_end_and_no_demo(isolated_db, monkeypatch):
    main = isolated_db
    _mock_transport(monkeypatch, _bigbuy_handler)
    with TestClient(main.app) as client:
        # Base vide : aucun produit fictif au démarrage
        state = client.get("/api/state").json()
        assert state["products"] == []
        assert "dry_run" not in state["settings"]

        # Routes de simulation supprimées
        assert client.post("/api/import/demo").status_code in (404, 405)
        assert client.post("/api/settings/mode", json={"dry_run": True}).status_code in (404, 405)
        assert client.post("/api/products/1/simulate-out-of-stock").status_code in (404, 405)

        # Sans fournisseur configuré : erreur claire
        r = client.post("/api/suppliers/sync")
        assert r.status_code == 400

        # Configuration BigBuy depuis l'interface (test de connexion réel inclus)
        r = client.post("/api/suppliers/bigbuy", json={"values": {"BIGBUY_API_KEY": "BB-KEY"}})
        assert r.status_code == 200 and r.json()["connected"] is True

        r = client.post("/api/suppliers/sync").json()
        assert r["imported"] == 1 and r["created"] == 1
        assert r["sources"]["bigbuy"]["ok"] is True

        state = client.get("/api/state").json()
        prod = state["products"][0]
        assert prod["sku"] == "BB-S1" and prod["stock"] == 7 and prod["status"] == "Brouillon"
        assert prod["sell_price"] > prod["total_cost"]

        # Deuxième synchro : mise à jour sans doublon
        r = client.post("/api/suppliers/sync").json()
        assert r["created"] == 0
        assert len(client.get("/api/state").json()["products"]) == 1

        # La page affiche les sources
        html = client.get("/").text
        assert "Sources de produits" in html and "BigBuy" in html


def test_publish_protection_and_price_push_flow(isolated_db, monkeypatch):
    main = isolated_db
    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, str(request.url)))
        url = str(request.url)
        if "products.json" in url and request.method == "POST":
            return httpx.Response(201, json={"product": {"id": 1, "handle": "h", "variants": [{"id": 2, "inventory_item_id": 3}]}})
        if "locations.json" in url:
            return httpx.Response(200, json={"locations": [{"id": 9}]})
        if "inventory_levels/set.json" in url:
            return httpx.Response(200, json={})
        if "/products/1.json" in url:
            return httpx.Response(200, json={"product": {"id": 1, "handle": "h"}})
        if "/variants/2.json" in url:
            return httpx.Response(200, json={"variant": {"id": 2}})
        return httpx.Response(404, json={"message": f"unhandled {url}"})

    _mock_transport(monkeypatch, handler)
    with TestClient(main.app) as client:
        client.post(
            "/api/connections/shopify",
            json={"values": {"SHOPIFY_STORE_DOMAIN": "demo.myshopify.com", "SHOPIFY_ACCESS_TOKEN": "shpat_x"}},
        )
        created = client.post("/api/products", json={
            "sku": "MAN-1", "ean": "4006381333931", "title": "Produit manuel", "image_url": "https://img/x.jpg",
            "buy_price": 10.0, "shipping_cost": 2.0, "stock": 5,
        }).json()
        pid = created["product"]["id"]
        client.patch(f"/api/products/{pid}", json={"target_shopify": True, "target_woocommerce": False, "target_ebay": False, "target_amazon": False})

        pub = client.post(f"/api/products/{pid}/publish").json()
        assert pub["result"]["success"] is True, pub
        offers = pub["product"]["offers"]
        assert offers[0]["external_url"] == "https://demo.myshopify.com/products/h"

        # Rupture réelle : protection dépublie l'annonce (appel PUT réel)
        client.patch(f"/api/products/{pid}", json={"stock": 0})
        prot = client.post("/api/protection/run").json()
        assert prot["protected_products"] == 1
        after = client.get("/api/state").json()["products"][0]
        assert after["status"] == "En pause"
        assert any(m == "PUT" and "/products/1.json" in u for m, u in calls)


def test_optional_password_protection(isolated_db, monkeypatch):
    main = isolated_db
    monkeypatch.setenv("APP_PASSWORD", "s3cret")
    monkeypatch.setenv("APP_USER", "boss")
    with TestClient(main.app) as client:
        assert client.get("/").status_code == 401
        assert client.get("/", auth=("boss", "bad")).status_code == 401
        assert client.get("/", auth=("boss", "s3cret")).status_code == 200


def test_shopify_client_credentials(monkeypatch):
    import asyncio
    import httpx
    import publishers

    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, request.url.path, request.headers.get("X-Shopify-Access-Token")))
        if request.url.path == "/admin/oauth/access_token":
            assert b"grant_type=client_credentials" in request.content
            return httpx.Response(200, json={"access_token": "tok123", "expires_in": 86399})
        return httpx.Response(200, json={"shop": {"name": "Ma Boutique"}})

    real = httpx.AsyncClient
    monkeypatch.setattr(httpx, "AsyncClient", lambda *a, **k: real(*a, transport=httpx.MockTransport(handler), **{x: y for x, y in k.items() if x != "transport"}))
    publishers._SHOPIFY_TOKENS.clear()
    pub = publishers.ShopifyPublisher(store_domain="x.myshopify.com", client_id="id", client_secret="sec")
    assert pub.is_configured
    st = asyncio.run(pub.check_connection())
    assert st.connected and "Ma Boutique" in st.message
    assert calls[-1][2] == "tok123"


def test_affiliate_links_and_vitrine(isolated_db, monkeypatch):
    import affiliate

    assert "tag=mon-21" in affiliate.tag_amazon_url("https://www.amazon.fr/dp/B0?tag=old&x=1", "mon-21")
    assert "old" not in affiliate.tag_amazon_url("https://www.amazon.fr/dp/B0?tag=old", "mon-21")
    assert affiliate.tag_amazon_url("https://exemple.com/p", "mon-21") == "https://exemple.com/p"

    monkeypatch.setenv("APP_PASSWORD", "secret")
    with TestClient(isolated_db.app) as client:
        auth = ("admin", "secret")
        assert client.get("/affiliation").status_code == 401
        client.post("/api/affiliate/settings", auth=auth, json={"values": {"AMAZON_ASSOCIATE_TAG": "mon-21", "SITE_NAME": "Montres"}})
        r = client.post("/api/affiliate/items", auth=auth, json={"title": "Montre", "url": "https://www.amazon.fr/dp/B0ABC", "price": 49.9})
        assert r.status_code == 200
        assert client.post("/api/affiliate/items", auth=auth, json={"title": "x", "url": "javascript:alert(1)"}).status_code == 400
        page = client.get("/vitrine")  # publique, sans mot de passe
        assert page.status_code == 200 and "Montre" in page.text and "commission" in page.text
        go = client.get("/go/1", follow_redirects=False)
        assert go.status_code == 307 and "tag=mon-21" in go.headers["location"]
        assert client.get("/affiliation", auth=auth).status_code == 200
        assert client.delete("/api/affiliate/items/1", auth=auth).status_code == 200


def test_affiliate_ebay_search(isolated_db, monkeypatch):
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        if "oauth2/token" in request.url.path:
            return httpx.Response(200, json={"access_token": "t"})
        seen["ctx"] = request.headers.get("X-EBAY-C-ENDUSERCTX")
        return httpx.Response(200, json={"itemSummaries": [{"itemId": "v1|1|0", "title": "Montre", "price": {"value": "30.5", "currency": "EUR"},
            "image": {"imageUrl": "https://i.ebayimg.com/a.jpg"}, "itemWebUrl": "https://www.ebay.fr/itm/1", "itemAffiliateWebUrl": "https://rover.ebay.com/x"}]})

    _mock_transport(monkeypatch, handler)
    import asyncio
    import affiliate

    items = asyncio.run(affiliate.ebay_search("montre", {"EBAY_CAMPAIGN_ID": "123"}, {"EBAY_CLIENT_ID": "a", "EBAY_CLIENT_SECRET": "b"}))
    assert items[0]["affiliated"] and items[0]["price"] == 30.5 and items[0]["url"].startswith("https://rover")
    assert seen["ctx"] == "affiliateCampaignId=123"


def test_orders_import_and_tracking(isolated_db, monkeypatch):
    import json

    def handler(request: httpx.Request) -> httpx.Response:
        p = request.url.path
        if p.endswith("/orders.json"):
            return httpx.Response(200, json={"orders": [{"id": 77, "name": "#1001", "email": "a@b.fr", "total_price": "59.90",
                "shipping_address": {"name": "Jean Dupont", "address1": "1 rue X", "zip": "75001", "city": "Paris", "country": "France", "country_code": "FR", "phone": "0102"},
                "line_items": [{"sku": "BB-1", "title": "Montre", "quantity": 1, "price": "59.90"}]}]})
        if p.endswith("/fulfillment_orders.json"):
            return httpx.Response(200, json={"fulfillment_orders": [{"id": 5, "status": "open"}]})
        if p.endswith("/fulfillments.json"):
            body = json.loads(request.content)["fulfillment"]
            assert body["tracking_info"]["number"] == "TRK1" and body["notify_customer"]
            return httpx.Response(201, json={"fulfillment": {"id": 1}})
        return httpx.Response(404)

    _mock_transport(monkeypatch, handler)
    monkeypatch.setenv("SHOPIFY_STORE_DOMAIN", "x.myshopify.com")
    monkeypatch.setenv("SHOPIFY_ACCESS_TOKEN", "tok")
    with TestClient(isolated_db.app) as client:
        assert client.post("/api/orders/fetch").json()["new"] == 1
        assert client.post("/api/orders/fetch").json()["new"] == 0  # pas de doublon
        page = client.get("/commandes")
        assert "Jean Dupont" in page.text and "avancez l'argent" in page.text
        r = client.post("/api/orders/1/ship", json={"carrier": "Colissimo", "tracking_number": "TRK1"})
        assert r.status_code == 200, r.text
        assert "envoyé" in client.get("/commandes").text
        assert client.get("/gains").status_code == 200


def test_social_post_telegram(isolated_db, monkeypatch):
    sent = {}

    def handler(request: httpx.Request) -> httpx.Response:
        sent["url"] = str(request.url)
        return httpx.Response(200, json={"ok": True})

    _mock_transport(monkeypatch, handler)
    with TestClient(isolated_db.app) as client:
        client.post("/api/social/settings", json={"values": {"TELEGRAM_BOT_TOKEN": "123:abc", "TELEGRAM_CHAT_ID": "@c"}})
        client.post("/api/affiliate/items", json={"title": "Montre", "url": "https://exemple.com/p", "image_url": "https://i/x.jpg"})
        assert client.post("/api/social/post/1?network=telegram").status_code == 200
        assert "bot123:abc/sendPhoto" in sent["url"]
        assert client.post("/api/social/post/1?network=facebook").status_code == 400
        assert client.get("/affiliation").status_code == 200


def test_supplier_order_bigbuy_and_cj_tracking(isolated_db, monkeypatch):
    import json

    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        p = request.url.path
        if "order/check/multishipping" in p or "order/create/multishipping" in p:
            seen.setdefault("paths", []).append(p)
            body = json.loads(request.content)["order"]
            assert body["products"] == [{"reference": "123", "quantity": 1}] and body["shippingAddress"]["country"] == "FR"
            return httpx.Response(200, json={"id": 15012345} if "create" in p else {"total": 12.3})
        if p.endswith("getAccessToken"):
            return httpx.Response(200, json={"result": True, "data": {"accessToken": "t"}})
        if p.endswith("createOrderV2"):
            assert json.loads(request.content)["payType"] == 3
            return httpx.Response(200, json={"result": True, "data": {"orderId": "CJ99"}})
        if p.endswith("getOrderDetail"):
            return httpx.Response(200, json={"result": True, "data": {"trackNumber": "TRKCJ", "logisticName": "PostNL"}})
        return httpx.Response(404)

    _mock_transport(monkeypatch, handler)
    with TestClient(isolated_db.app) as client:
        client.post("/api/suppliers/bigbuy", json={"values": {"BIGBUY_API_KEY": "k"}})
        client.post("/api/orders/manual", json={"channel": "ebay", "order_name": "E1", "nom": "Jean Dupont", "adresse1": "1 rue X",
                    "cp": "75001", "ville": "Paris", "pays": "France", "sku": "BB-123", "titre": "Montre", "qte": 1, "prix": 50})
        client.post("/api/orders/manual", json={"channel": "ebay", "order_name": "E2", "nom": "x", "adresse1": "a", "cp": "1", "ville": "v", "pays_code": "", "sku": "BB-1", "titre": "t"})
        assert client.post("/api/orders/2/supplier").status_code == 400  # code pays manquant : refus clair
        assert client.post("/api/orders/1/supplier").status_code == 200  # vérification sans dépense
        assert seen["paths"] == ["/rest/order/check/multishipping.json"]
        r = client.post("/api/orders/1/supplier?confirm=true")
        assert r.status_code == 200 and r.json()["ref"] == "BB:15012345"
        assert client.post("/api/orders/1/supplier?confirm=true").status_code == 409  # jamais deux fois
        # CJ : commande créée non payée, puis suivi récupéré et enregistré
        client.post("/api/suppliers/cj", json={"values": {"CJ_API_KEY": "k", "CJ_LOGISTIC_NAME": "PostNL"}})
        client.post("/api/orders/manual", json={"channel": "ebay", "order_name": "E4", "nom": "Ann Lee", "adresse1": "a", "cp": "1", "ville": "v", "sku": "CJ-S1", "titre": "t"})
        assert client.post("/api/orders/3/supplier?confirm=true").json()["ref"] == "CJ:CJ99"
        import asyncio, fulfill
        from database import SessionLocal
        from engine import get_channel_configs_map
        with SessionLocal() as db:
            assert asyncio.run(fulfill.refresh_cj_tracking(db, get_channel_configs_map(db))) == 1
        assert "TRKCJ" in client.get("/commandes").text
