"""Publication automatique de la vitrine sur Telegram (canal/groupe) et sur une Page Facebook.

Seules des API officielles sont utilisées. Instagram, TikTok, X, Pinterest ne sont pas inclus (accès soumis à
validation ou payant). Les publicités payantes ne sont PAS automatisées : elles dépensent votre argent.
"""

from __future__ import annotations

import httpx

SOCIAL_CONFIG_KEY = "social"
NETWORKS = ("telegram", "facebook")


class SocialError(Exception):
    pass


def configured(cfg: dict[str, str]) -> list[str]:
    nets = []
    if cfg.get("TELEGRAM_BOT_TOKEN") and cfg.get("TELEGRAM_CHAT_ID"):
        nets.append("telegram")
    if cfg.get("FACEBOOK_PAGE_ID") and cfg.get("FACEBOOK_PAGE_TOKEN"):
        nets.append("facebook")
    return nets


def link_for(item, cfg: dict[str, str]) -> str:
    base = (cfg.get("PUBLIC_URL") or "").rstrip("/")
    return f"{base}/go/{item.id}" if base else item.url


def caption(item, cfg: dict[str, str]) -> str:
    price = f" — {item.price:.2f} {item.currency}" if item.price is not None else ""
    return f"{item.title[:200]}{price}\n{link_for(item, cfg)}\n(lien affilié)"


async def post_item(network: str, item, cfg: dict[str, str]) -> str:
    text = caption(item, cfg)
    async with httpx.AsyncClient(timeout=30.0) as c:
        if network == "telegram":
            tok = cfg["TELEGRAM_BOT_TOKEN"]
            if item.image_url:
                r = await c.post(f"https://api.telegram.org/bot{tok}/sendPhoto",
                                 data={"chat_id": cfg["TELEGRAM_CHAT_ID"], "photo": item.image_url, "caption": text[:1000]})
                if r.status_code >= 400:  # image refusée : on retombe sur un message texte
                    r = await c.post(f"https://api.telegram.org/bot{tok}/sendMessage", data={"chat_id": cfg["TELEGRAM_CHAT_ID"], "text": text})
            else:
                r = await c.post(f"https://api.telegram.org/bot{tok}/sendMessage", data={"chat_id": cfg["TELEGRAM_CHAT_ID"], "text": text})
        elif network == "facebook":
            r = await c.post(f"https://graph.facebook.com/v21.0/{cfg['FACEBOOK_PAGE_ID']}/feed",
                             data={"message": text, "link": link_for(item, cfg), "access_token": cfg["FACEBOOK_PAGE_TOKEN"]})
        else:
            raise SocialError("Réseau inconnu")
    if r.status_code >= 400:
        raise SocialError(f"{network} HTTP {r.status_code} : {r.text[:200]}")
    return "Publié"
