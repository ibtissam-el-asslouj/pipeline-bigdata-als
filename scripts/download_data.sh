#!/usr/bin/env bash
# Télécharge MovieLens 25M et vérifie le checksum MD5 publié par GroupLens.
# Licence GroupLens : usage de recherche uniquement, pas de redistribution (data/ est dans .gitignore).
set -euo pipefail
cd "$(dirname "$0")/.."
MD5="6b51fb2759a8657d3bfcbfc42b592ada"
mkdir -p data && cd data
[ -f ml-25m.zip ] || curl -L -o ml-25m.zip https://files.grouplens.org/datasets/movielens/ml-25m.zip
echo "$MD5  ml-25m.zip" | md5sum -c -
[ -d ml-25m ] || unzip -q ml-25m.zip
ls -lh ml-25m
