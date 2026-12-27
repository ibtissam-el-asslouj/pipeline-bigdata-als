# Journal de bord : qui a fait quoi

A tenir par chacun, une ligne par tache. Il sert a remplir le tableau des contributions du rapport (Section 5).
Un probleme qui coute plus d'une heure : noter aussi symptome, cause, solution.

Poste de démonstration utilisé pour valider l'intégration complète : **Ibtissam EL ASSLOUJ** (Étudiant 1, source de données / restitution selon `repartition_taches.md`).

| Date | Qui | Tache | Livrable (fichier, capture) | Avec qui |
|---|---|---|---|---|
| 02/12 | Ibtissam | Clonage du dépôt `main`, `.env`, installation Git/gh/Python/psycopg2 | `pipeline-bigdata-als` | Équipe |
| 02/12 | Ibtissam | Téléchargement MovieLens 25M + contrôle MD5 (`6b51fb2759a8657d3bfcbfc42b592ada`) | `data/ml-25m/` | — |
| 05/12 | Ibtissam | S1 : démarrage HDFS+Spark et Postgres+Kafka+Debezium, init HDFS, connecteur `RUNNING`, vérification bout en bout | `docs/captures/week1_checks.txt`, `HDFS NameNode.PNG`, `Kafka Connect (statut connecteur).PNG`, `Spark Master.PNG` | Équipe |
| 06/12 | Ibtissam | S2 : exploration (24 860 304 notes, sparsité 99,74 %), rejeu 20 000 notes → Kafka → Parquet HDFS, indicateurs | `docs/exploration_donnees.md`, `/data/raw/ratings`, `/data/indicators` | Équipe |
| 06/12 | Ibtissam | S3 : préparation 10 % (cutoff 03/07/2016), baselines, ALS v1 + tuning `--small`, linéaire, GBT, comparaison, R², rechargement | `docs/split.md`, `docs/tuning_als.md`, `docs/resultats_ml.md`, `batch/ml/compute_r2.py` | Équipe |
| 06/12 | Ibtissam | S4 : base `serving`, 253 indicateurs exportés, dashboard, `predict_stream.py` (linear-v1), 5 000 prédictions | `restitution/init_serving.sql`, `docs/captures/Dashboard.PNG` | Équipe |
| 06/12 | Ibtissam | S4 : mesure du délai (moy. 41,75 s / méd. 10,66 s / p95 82,62 s) et test de reprise (arrêt, +200 notes, relance → 5 200, 0 doublon) | `docs/captures/resume_check.txt` | Équipe |
| 17/12 | Ibtissam | Relance complète des stacks, vérification de la persistance HDFS/serving, démo UI Spark et dashboard | `http://localhost:8502`, Spark 8080/8081/8082 | — |
| 24/12 | Ibtissam | Ajout du R² en S3 (`compute_r2.py`), finalisation `architecture.md`, `journal.md`, `resultats_ml.md`, README | `docs/` | Équipe |

## Difficultes et solutions

| Date | Symptome | Cause | Solution |
|---|---|---|---|
| 02/12 | `SEC_E_UNTRUSTED_ROOT (0x80090325)` au téléchargement | Certificat Windows non fiable pour curl | `curl.exe -L -k` + vérification MD5 officielle |
| 05/12 | `spark-master` OOMKilled | `mem_limit: 768m` insuffisant pour le driver (1 Go) | `mem_limit: 1536m` dans `infra/docker-compose.yml` |
| 05/12 | Chemins HDFS `/data/...` transformés en `C:/data/...` | Conversion de chemins MSYS/Git Bash sous Windows | `MSYS_NO_PATHCONV=1` ou `docker exec` direct |
| 06/12 | `ModuleNotFoundError: No module named 'numpy'` dans ALS | Image Spark sans numpy | `pip install numpy` dans `spark-master`, `spark-worker1/2` (à figer dans l'image pour une repro parfaite) |
| 06/12 | Port 8501 déjà occupé | Autre application Streamlit locale (PID 14696) | Dashboard projet exposé sur `http://localhost:8502` |
| 06/12 | Délai streaming élevé (41,75 s moyenne) | Machine locale chargée, micro-batch de 5 s, 1er lot volumineux | Mesure réelle conservée et documentée comme limite |
