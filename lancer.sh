#!/usr/bin/env bash
# Lance OmniMargin Publisher (macOS / Linux)
cd "$(dirname "$0")" || exit 1

if ! command -v python3 >/dev/null 2>&1; then
  echo "Python 3 est introuvable. Installez-le depuis python.org" >&2
  exit 1
fi

if [ ! -d .venv ]; then
  echo "Création de l'environnement Python..."
  python3 -m venv .venv || exit 1
fi

# shellcheck disable=SC1091
source .venv/bin/activate
echo "Installation des dépendances..."
python -m pip install -q -r requirements.txt || exit 1

if [ ! -f .env ]; then
  cp .env.example .env
  echo "Fichier .env créé : vous pourrez y mettre vos clés, ou les saisir dans l'interface."
fi

echo
echo "Le site démarre sur http://127.0.0.1:8000  (Ctrl+C pour arrêter)"
( sleep 3; (xdg-open http://127.0.0.1:8000 || open http://127.0.0.1:8000) >/dev/null 2>&1 ) &
python main.py
