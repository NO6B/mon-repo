"""Tests complets pour publishers, moteur de marge, auto-publication et API FastAPI."""

from __future__ import annotations

import os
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
    monkeypatch.setenv("DEFAULT_DRY_RUN", "true")
    # Recharger database/models/main pour pointer sur la DB isolee
    import importlib
    import database
    import models
    import engine
    import main

    importlib.reload(database)
    importlib.reload(models)
    importlib.reload(engine)
    importlib.reload(main)
    yield main


def test_gtin_validation():
    from publishers import is_valid_gtin

    assert is_valid_gtin("4006381333931") is True
    assert is_valid_gtin("3666154123452") is True
    assert is_valid_gtin("4006381333932") is False  # Mauvaise cle de controle
    assert is_valid_gtin("12345") is False
    assert is_valid_gtin("") is False


def test_prepublication_validation_rules():
    from models import Product
    from publishers import MarketplaceApiPublisher, ShopifyPublisher

    valid_prod = Product(
        sku="TEST-1",
        ean="4006381333931",
        title="Casque Audio Test",
        image_url="https://example.com/img.jpg",
        total_cost=20.0,
        sell_price=50.0,
        net_profit=23.0,
        stock=10,
    )

    ebay_pub = MarketplaceApiPublisher(marketplace="ebay", dry_run=True)
    shopify_pub = ShopifyPublisher(dry_run=True)

    assert ebay_pub.validate_product(valid_prod).is_valid is True
    assert shopify_pub.validate_product(valid_prod).is_valid is True

    # Sans EAN : OK pour Shopify, bloque pour eBay/Amazon
    no_ean = Product(
        sku="TEST-2",
        ean="",
        title="Produit sans EAN",
        image_url="https://example.com/img.jpg",
        total_cost=10.0,
        sell_price=30.0,
        net_profit=15.0,
        stock=5,
    )
    assert shopify_pub.validate_product(no_ean).is_valid is True
    res_ebay = ebay_pub.validate_product(no_ean)
    assert res_ebay.is_valid is False
    assert "EAN/UPC" in res_ebay.error_summary

    # Stock nul et prix non rentable
    bad_prod = Product(
        sku="TEST-3",
        ean="4006381333931",
        title="X",
        image_url="ftp://invalid",
        total_cost=30.0,
        sell_price=25.0,
        net_profit=-8.0,
        stock=0,
    )
    res_bad = ebay_pub.validate_product(bad_prod)
    assert res_bad.is_valid is False
    assert len(res_bad.errors) == 4


@pytest.mark.asyncio
async def test_live_publishers_with_mocked_http(monkeypatch):
    from models import ChannelOffer, Product
    from publishers import MarketplaceApiPublisher, ShopifyPublisher, WooCommercePublisher

    calls: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append((request.method, str(request.url)))
        url = str(request.url)

        if "myshopify.com/admin/api/2024-10/products/998877.json" in url and request.method == "GET":
            return httpx.Response(
                200,
                json={"product": {"id": 998877, "handle": "test-prod", "status": "active"}},
            )
        if "myshopify.com/admin/api/2024-10/products.json" in url:
            return httpx.Response(
                201,
                json={
                    "product": {
                        "id": 998877,
                        "handle": "test-prod",
                        "variants": [{"id": 1122, "inventory_item_id": 3344}],
                    }
                },
            )
        if "myshopify.com/admin/api/2024-10/locations.json" in url:
            return httpx.Response(200, json={"locations": [{"id": 5566}]})
        if "myshopify.com/admin/api/2024-10/inventory_levels/set.json" in url:
            return httpx.Response(200, json={"inventory_level": {"available": 15}})
        if "wp-json/wc/v3/products/4455" in url and request.method == "GET":
            return httpx.Response(
                200,
                json={"id": 4455, "status": "publish", "permalink": "https://woo.test/product/test"},
            )
        if "wp-json/wc/v3/products" in url:
            return httpx.Response(
                201,
                json={"id": 4455, "permalink": "https://woo.test/product/test"},
            )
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
        if "/sell/inventory/v1/inventory_item/" in url:
            return httpx.Response(204)
        if "/sell/inventory/v1/offer" in url and request.method == "POST" and url.endswith("/offer"):
            return httpx.Response(201, json={"offerId": "OFFER-777"})
        if "/sell/inventory/v1/offer/OFFER-777/publish" in url:
            return httpx.Response(200, json={"listingId": "LST-888"})
        if "/sell/inventory/v1/offer/OFFER-777" in url and request.method == "GET":
            return httpx.Response(200, json={"offerId": "OFFER-777", "status": "PUBLISHED", "listing": {"listingId": "LST-888"}})
        if "api.amazon.com/auth/o2/token" in url:
            return httpx.Response(200, json={"access_token": "amz-tok-999", "expires_in": 3600})
        if "/listings/2021-08-01/items/" in url and request.method == "PUT":
            return httpx.Response(200, json={"sku": "SKU-LIVE-1", "status": "ACCEPTED", "submissionId": "SUB-1"})
        if "/listings/2021-08-01/items/" in url and request.method == "GET":
            return httpx.Response(200, json={"summaries": [{"asin": "B0TESTASIN1"}]})
        return httpx.Response(404, json={"message": "Unhandled mock URL"})

    transport = httpx.MockTransport(handler)
    real_async_client = httpx.AsyncClient

    def patched_async_client(*args, **kwargs):
        kwargs["transport"] = transport
        return real_async_client(*args, **kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", patched_async_client)

    prod = Product(
        sku="SKU-LIVE-1",
        ean="4006381333931",
        title="Produit Live Multi-Canaux",
        description="Description complete",
        image_url="https://example.com/p.jpg",
        total_cost=15.0,
        sell_price=49.90,
        net_profit=25.0,
        stock=15,
    )

    # Shopify
    shp = ShopifyPublisher(store_domain="demo.myshopify.com", access_token="shpat_xxx", dry_run=False)
    r_shp = await shp.publish_listing(prod)
    assert r_shp.success is True
    assert r_shp.external_listing_id == "998877"

    # WooCommerce
    woo = WooCommercePublisher(
        site_url="https://woo.test",
        consumer_key="ck_123",
        consumer_secret="cs_456",
        dry_run=False,
    )
    r_woo = await woo.publish_listing(prod)
    assert r_woo.success is True
    assert r_woo.external_listing_id == "4455"

    # eBay Inventory API (OAuth2 + 3 etapes)
    ebay = MarketplaceApiPublisher(
        marketplace="ebay",
        dry_run=False,
        config_overrides={
            "EBAY_CLIENT_ID": "cid",
            "EBAY_CLIENT_SECRET": "csec",
            "EBAY_REFRESH_TOKEN": "ref",
        },
    )
    r_ebay = await ebay.publish_listing(prod)
    assert r_ebay.success is True
    assert r_ebay.external_listing_id == "OFFER-777"

    # Amazon SP-API (LWA OAuth2 + Listings Items API)
    amz = MarketplaceApiPublisher(
        marketplace="amazon",
        dry_run=False,
        config_overrides={
            "AMAZON_SELLER_ID": "SELLER123",
            "AMAZON_LWA_CLIENT_ID": "acid",
            "AMAZON_LWA_CLIENT_SECRET": "asec",
            "AMAZON_LWA_REFRESH_TOKEN": "aref",
        },
    )
    r_amz = await amz.publish_listing(prod)
    assert r_amz.success is True
    assert r_amz.external_listing_id == "SUB-1"
    assert r_amz.external_url == "https://www.amazon.fr/dp/B0TESTASIN1"
    assert r_shp.external_url == "https://demo.myshopify.com/products/test-prod"
    assert r_woo.external_url == "https://woo.test/product/test"
    assert r_ebay.external_url == "https://www.sandbox.ebay.com/itm/LST-888"

    # Test verify_listing en direct pour les 4 canaux
    for pub, ext_id, expected_url in [
        (shp, "998877", "https://demo.myshopify.com/products/test-prod"),
        (woo, "4455", "https://woo.test/product/test"),
        (ebay, "OFFER-777", "https://www.sandbox.ebay.com/itm/LST-888"),
        (amz, "SUB-1", "https://www.amazon.fr/dp/B0TESTASIN1"),
    ]:
        offer = ChannelOffer(product=prod, channel=pub.channel_name, external_listing_id=ext_id, is_dry_run=False)
        ver = await pub.verify_listing(offer)
        assert ver.success is True
        assert ver.external_url == expected_url

    # Test update_stock_price & unpublish_listing en mode dry_run pour chaque connecteur
    for pub, ext_id in [(shp, "998877"), (woo, "4455"), (ebay, "OFFER-777"), (amz, "SUB-1")]:
        pub.dry_run = True
        offer = ChannelOffer(product=prod, channel=pub.channel_name, external_listing_id=ext_id)
        up = await pub.update_stock_price(offer)
        assert up.success is True
        unp = await pub.unpublish_listing(offer)
        assert unp.success is True


def test_end_to_end_dashboard_and_workflows(isolated_db):
    main = isolated_db
    with TestClient(main.app) as client:
        # 1. Page d'accueil servie avec les donnees de sample_products.csv
        r = client.get("/")
        assert r.status_code == 200
        assert "OmniMargin Publisher" in r.text
        assert "Mode Simulation" in r.text
        assert "Moulin à Café" in r.text

        # 2. Verifier le snapshot /api/state
        state = client.get("/api/state").json()
        assert state["settings"]["dry_run"] is True
        assert len(state["products"]) == 5

        # Trouver le produit sans EAN (CSV-BAG-104) et un produit avec EAN (CSV-CAFE-101)
        bag = next(p for p in state["products"] if p["sku"] == "CSV-BAG-104")
        cafe = next(p for p in state["products"] if p["sku"] == "CSV-CAFE-101")

        # 3. Edition en ligne du prix de vente et activation d'Amazon sur le sac sans EAN -> doit bloquer
        patch_res = client.patch(
            f"/api/products/{bag['id']}",
            json={"title": "Sac Antivol Edition Pro", "sell_price": 49.90, "target_amazon": True},
        )
        assert patch_res.status_code == 200
        assert patch_res.json()["product"]["title"] == "Sac Antivol Edition Pro"

        pub_bag = client.post(f"/api/products/{bag['id']}/publish").json()
        assert pub_bag["result"]["success"] is False
        assert pub_bag["product"]["status"] == "Erreur API"
        assert "EAN/UPC" in pub_bag["product"]["last_error"]

        # 4. Publier le moulin a cafe (avec EAN valide) sur Shopify + WooCommerce + eBay + Amazon
        client.patch(
            f"/api/products/{cafe['id']}",
            json={"target_ebay": True, "target_amazon": True},
        )
        pub_cafe = client.post(f"/api/products/{cafe['id']}/publish").json()
        assert pub_cafe["result"]["success"] is True
        assert pub_cafe["product"]["status"] == "Publié"

        # 5. Simuler une rupture fournisseur -> declenche la regle de protection
        prot = client.post(f"/api/products/{cafe['id']}/simulate-out-of-stock").json()
        assert prot["protection"]["protected_products"] == 1
        updated_state = client.get("/api/state").json()
        cafe_after = next(p for p in updated_state["products"] if p["sku"] == "CSV-CAFE-101")
        assert cafe_after["status"] == "En pause"
        assert cafe_after["stock"] == 0

        # 6. Activer Auto-publication et importer les opportunites demo
        client.post(
            "/api/settings/auto",
            json={
                "auto_publish": True,
                "min_margin_pct": 20.0,
                "target_margin_pct": 32.0,
                "platform_fee_pct": 12.0,
                "default_shopify": True,
                "default_woocommerce": True,
                "default_ebay": False,
                "default_amazon": False,
                "stock_protection_enabled": True,
                "stock_protection_mode": "unpublish",
            },
        )
        demo_res = client.post("/api/import/demo").json()
        assert demo_res["imported"] == 5
        # 3 produits demo ont marge >= 20% ET EAN valide (SUP-AUDIO-001, SUP-HOME-002, SUP-FIT-003)
        # SUP-ACC-004 n'a pas d'EAN, SUP-KIT-005 a une marge inferieure a 20%
        assert demo_res["auto_published"] == 3

        # 7. Tester "Tout publier les opportunites pretes"
        bulk_res = client.post("/api/products/publish-ready").json()
        assert bulk_res["published_count"] >= 1

        # 8. Verifier le bouton engrenage, bouton Voir, fiche produit et cles API
        home_html = client.get("/").text
        assert 'aria-label="Configurer les clés API"' in home_html
        assert "openProductModal(" in home_html

        detail_cafe = client.get(f"/api/products/{cafe['id']}")
        assert detail_cafe.status_code == 200
        assert detail_cafe.json()["validations"]["amazon"]["is_valid"] is False  # Stock = 0 apres rupture simulee

        desk = next(p for p in state["products"] if p["sku"] == "CSV-DESK-102")
        detail = client.get(f"/api/products/{desk['id']}")
        assert detail.status_code == 200
        assert detail.json()["validations"]["amazon"]["is_valid"] is True
        assert detail.json()["validations"]["shopify"]["is_valid"] is True

        # En dry_run, aucune URL fictive ne doit etre generee
        pub_desk = client.post(f"/api/products/{desk['id']}/publish").json()
        assert all(o["external_url"] == "" for o in pub_desk["product"]["offers"])

        # Verification directe en dry_run doit indiquer qu'aucune annonce reelle n'est publiee
        ver_res = client.post(f"/api/products/{desk['id']}/verify").json()
        assert ver_res["verification"]["verified"] == []
        save_keys = client.post(
            "/api/connections/shopify",
            json={"values": {"SHOPIFY_STORE_DOMAIN": "test-shop.myshopify.com", "SHOPIFY_ACCESS_TOKEN": "shpat_123456"}},
        )
        assert save_keys.status_code == 200
        clear_keys = client.post(
            "/api/connections/shopify",
            json={"values": {}, "clear": True},
        )
        assert clear_keys.status_code == 200
