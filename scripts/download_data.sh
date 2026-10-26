#!/usr/bin/env bash
# Telecharge MovieLens 25M dans data/ (les donnees ne sont pas versionnees : licence GroupLens).
# ATTENTION : verifiez l'adresse exacte du fichier sur la page https://grouplens.org/datasets/movielens/25m/
# (survolez le lien ml-25m.zip) et le checksum indique sur cette page avant d'utiliser ce script.
set -euo pipefail

URL="https://files.grouplens.org/datasets/movielens/ml-25m.zip"
MD5="6b51fb2759a8657d3bfcbfc42b592ada"   # checksum publie par GroupLens
DEST="$(dirname "$0")/../data"

mkdir -p "$DEST"
curl -L -o "$DEST/ml-25m.zip" "$URL"

# Verification du checksum publie sur la page du jeu de donnees
# (md5sum sous Linux, md5 -q sous macOS)
if command -v md5sum >/dev/null 2>&1; then
  SUM=$(md5sum "$DEST/ml-25m.zip" | cut -d' ' -f1)
else
  SUM=$(md5 -q "$DEST/ml-25m.zip")
fi
if [ "$SUM" != "$MD5" ]; then
  echo "ERREUR : checksum invalide ($SUM != $MD5)" >&2
  exit 1
fi
echo "Checksum verifie : $SUM"

unzip -o "$DEST/ml-25m.zip" -d "$DEST"
echo "Donnees pretes dans $DEST/ml-25m/ (ratings.csv, movies.csv...)"
