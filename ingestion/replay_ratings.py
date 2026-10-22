"""Rejoue les notes MovieLens dans PostgreSQL pour simuler un flux.

TODO (etudiant 1) :
- lire data/ml-25m/ratings.csv trie par horodatage (notes apres la date de coupure)
- inserer dans la table ratings par petits lots
- debit reglable (lots par seconde), reprise possible, journal d'execution
"""

import argparse


def parse_args():
    p = argparse.ArgumentParser(description="Rejeu des notes dans PostgreSQL")
    p.add_argument("--csv", default="data/ml-25m/ratings.csv")
    p.add_argument("--cutoff-ts", type=int, required=True,
                   help="horodatage (secondes) : on rejoue les notes posterieures")
    p.add_argument("--batch-size", type=int, default=100)
    p.add_argument("--delay", type=float, default=1.0, help="secondes entre deux lots")
    return p.parse_args()


def main():
    args = parse_args()
    # TODO : connexion PostgreSQL via variables d'environnement (.env), lecture, insertion par lots
    raise NotImplementedError("A implementer par l'etudiant 1")


if __name__ == "__main__":
    main()
