# Reproductibilite du projet sur Windows (maj : novembre 2026)

Le depot est developpe sous WSL2/Linux. Ce document rassemble les corrections
necessaires pour lancer le meme pipeline sur une machine Windows classique
(Docker Desktop + Git Bash + native Python). Tout cela a ete teste et valide
le premier parcours complet semaines 1-4 (jeu de 20 000 notes).

## 1. Port PostgreSQL : le natif Windows peut occuper le 5432

Symptome : `psycopg2 ... password authentication failed` alors que le conteneur
fonctionne (`docker exec postgres psql ...` OK). La machine hote fait tourner
un PostgreSQL autonome qui repond sur localhost:5432 avant celui de Docker.

Cause : bind IP. Correction : override compose, exposer le conteneur en 5433
(cote reseau interne : rien ne change, Debezium reste sur postgres:5432).

    docker compose -f infra/docker-compose.ingestion.yml \
                   -f infra/docker-compose.windows.yml up -d  # depuis infra/

    # puis dans .env :
    PGPORT=5433    # replay.py et les accès host utilisent PGPORT

Fichier : `infra/docker-compose.windows.yml` (deja dans le depot).

## 2. numpy absent de l'image Spark (indispensable des que l'on fait du ML)

`apache/spark:3.5.1-python3` ne contient pas numpy ; tous les jobs
`pyspark.ml` (ALS, regression) echouent avec `ModuleNotFoundError: numpy`.
Le job streaming (semaine 2) n'en a pas besoin, c'est pourquoi le probleme
n'apparait qu'a partir de la semaine 3.

    foreach ($c in 'spark-master','spark-worker1','spark-worker2') {
      docker exec -u root $c pip install numpy
    }

Attention : l'installation ne survecit pas a la recreation des conteneurs.
A terme : ajouter numpy dans un Dockerfile des images Spark du projet.

## 3. Memoire WSL2 : 3.7 Go par defaut, OOM killings silencieux

Avec les 9 conteneurs + les jobs Spark, la JVM du driver etait tuee par le
OOM killer (exit sans traceback, logs workers : "Asked to kill executor").
Fix : `%UserProfile%\.wslconfig` Puis redemarrer Docker Desktop.

    [wsl2]
    memory=6GB
    swap=3GB
    processors=4

## 4. Git Bash : conversion des chemins MSYS

Sous Git Bash, les arguments passes a `docker exec` sont transformes :
`/data/raw` devient `C:\data\raw` -> "No FileSystem for scheme C".
Fix : avant d'appeler les scripts bash du projet :

    export MSYS_NO_PATHCONV=1
    export MSYS2_ARG_CONV_EXCL="*"

## 5. Constat final : pas de pinning d'IP necessaire

Une erreur `UnknownHostException: namenode` sur les executors est apparue
une fois, mais c'etait le signe d'un frustrait general de Docker Desktop
sous Windows (500 sur l'API engine). Apres le fix memoire (.wslconfig) et un
redemarrage, le DNS integre de Docker repond correctement a tous
les conteneurs ; `infra/docker-compose.spark-hosts.yml` (contournement avec
des /etc/hosts fixes) est donc volontairement retire : les IP pouvaient deleau
etre changees par les recreeations de conteneurs.
