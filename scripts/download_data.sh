#!/usr/bin/env bash
# Telecharge MovieLens 25M dans data/ (les donnees ne sont pas versionnees : licence GroupLens).
# ATTENTION : verifiez l'adresse exacte du fichier sur la page https://grouplens.org/datasets/movielens/25m/
# (survolez le lien ml-25m.zip) et le checksum indique sur cette page avant d'utiliser ce script.
set -euo pipefail

URL="https://files.grouplens.org/datasets/movielens/ml-25m.zip"   # a verifier
DEST="$(dirname "$0")/../data"

mkdir -p "$DEST"
curl -L -o "$DEST/ml-25m.zip" "$URL"

# TODO : comparer avec le checksum publie sur la page du jeu de donnees
# md5sum "$DEST/ml-25m.zip"   (ou md5 sur macOS)

unzip -o "$DEST/ml-25m.zip" -d "$DEST"
echo "Donnees pretes dans $DEST/ml-25m/ (ratings.csv, movies.csv...)"
