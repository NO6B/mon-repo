# OmniMargin Publisher

Application web qui récupère automatiquement des produits chez des fournisseurs, calcule la marge nette
et les publie **réellement** sur Shopify, WooCommerce, eBay et Amazon. Il n'y a aucun mode simulation
et aucun produit fictif : tout ce qui est affiché vient des API.

## Installation

```bash
python -m venv .venv
source .venv/bin/activate        # Windows : .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env             # puis renseignez vos clés (ou saisissez-les dans l'interface)
python main.py
```

Ou, plus simple : double-cliquez sur `lancer.bat` (Windows) ou lancez `./lancer.sh` (macOS/Linux) : le script fait tout et ouvre le site.

Ouvrez http://127.0.0.1:8000. Lancez les tests avec `pytest`.

## Récupération automatique des produits

Bouton **Sources de produits** dans l'interface (ou variables du `.env`). Une synchronisation tourne au
démarrage puis toutes les `SYNC_INTERVAL_MINUTES` (30 par défaut). Elle importe les nouveaux produits, met à
jour prix d'achat et stock, répercute les changements sur les annonces déjà publiées, puis applique la
protection contre les ruptures.

| Source | Ce qu'il faut | Remarques |
|---|---|---|
| BigBuy | Clé API BigBuy | Catalogue, fiches, images, stock en direct, EAN. |
| CJ Dropshipping | Clé API CJ | Prix en USD convertis en EUR (taux BCE automatique ou `CJ_USD_EUR_RATE`). Une requête par produit, limitée à ~1/s. |
| Flux JSON | URL (et token) | Liste de produits ou objet `{items\|products: [...]}`. |
| CSV distant | URL (et token) | Colonnes : sku, ean, title, buy_price, stock, image_url… |

Les frais de port (`*_DEFAULT_SHIPPING`) sont une **estimation moyenne** : ajustez-les, car ils
entrent dans le calcul de la marge. Les produits sans stock, sans image ou sans prix sont ignorés.

## Publication

* Un produit n'est publié que s'il passe la validation : titre, image, stock > 0, marge nette positive
  et EAN/UPC valide pour eBay et Amazon.
* **Publication automatique** (désactivée par défaut) : si vous l'activez, tout produit importé dont la marge
  dépasse le seuil est publié pour de vrai sur les canaux par défaut. Vérifiez vos règles avant de l'activer.
* eBay et Amazon sont en **production** par défaut (`EBAY_ENV=sandbox` / `AMAZON_SANDBOX=true` pour tester).

## Sécurité

* L'application écoute sur `127.0.0.1` (votre ordinateur uniquement). Pour l'exposer, définissez
  `APP_PASSWORD` (et `APP_USER`) : l'interface demande alors un identifiant, et utilisez HTTPS devant.
* Les clés API saisies dans l'interface sont stockées **en clair** dans la base SQLite locale
  (`ecommerce_publisher.db`, ignorée par git). Protégez ce fichier, ne le publiez jamais.
* Ne commitez jamais `.env`.

## Limites connues

* Les connecteurs BigBuy et CJ suivent la documentation officielle mais n'ont pu être validés ici qu'avec des
  réponses simulées dans les tests : faites une première synchronisation avec un petit `SYNC_MAX_PRODUCTS`.
* eBay exige des politiques de vente (paiement, retour, expédition) et un emplacement : renseignez les
  identifiants `EBAY_*_POLICY_ID` de votre compte.
* Un produit qui disparaît du catalogue fournisseur n'est pas retiré automatiquement ; seule une rupture de
  stock déclenche la protection.


## Commandes, affiliation et réseaux sociaux

- **/commandes** : import automatique des commandes payées (Shopify, WooCommerce), fiche avec l'adresse du client et le coût d'achat, puis envoi du numéro de suivi au client. Le site **ne passe pas** la commande chez le fournisseur à votre place (cela dépense votre argent) : vous commandez et payez vous-même, donc vous avancez la trésorerie.
- **/affiliation** : vitrine publique **/vitrine** de liens affiliés (recherche eBay Browse, liens Amazon avec votre tag, autres réseaux), compteur de clics.
- **Réseaux sociaux** : publication automatique (désactivée par défaut) sur Telegram et une Page Facebook, 1 par heure maximum. Pas de publicité payante automatique.
- **/gains** : tour d'horizon honnête des moyens de gagner de l'argent et de ce qu'il faut avancer.
- Non testé en conditions réelles : seuls des appels simulés ont validé le code (Shopify commandes/suivi, WooCommerce, eBay Browse, Telegram, Facebook).
- **Commande fournisseur à la demande** (page Commandes) : bouton de vérification sans dépense (BigBuy), puis « Commander » après confirmation. BigBuy débite le moyen de paiement choisi (solde, PayPal ou virement). CJ crée la commande non payée, que vous réglez dans votre compte CJ. Le suivi CJ est lu automatiquement s'il est fourni ; **le suivi BigBuy n'est pas dans leur API documentée : à saisir à la main**. Détails d'API repris de la documentation officielle, non éprouvés avec un vrai compte.
