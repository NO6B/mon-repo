@echo off
chcp 65001 >nul
cd /d "%~dp0"

where py >nul 2>nul
if %errorlevel%==0 (set PY=py -3) else (set PY=python)

if not exist .venv (
  echo Creation de l'environnement Python...
  %PY% -m venv .venv || (echo Python 3 est introuvable. Installez-le depuis python.org & pause & exit /b 1)
)

call .venv\Scripts\activate.bat
echo Installation des dependances...
python -m pip install -q -r requirements.txt || (echo Echec de l'installation & pause & exit /b 1)

if not exist .env (
  copy .env.example .env >nul
  echo Fichier .env cree : vous pourrez y mettre vos cles, ou les saisir dans l'interface.
)

echo.
echo Le site demarre sur http://127.0.0.1:8000  (Ctrl+C pour arreter)
start "" http://127.0.0.1:8000
python main.py
pause
