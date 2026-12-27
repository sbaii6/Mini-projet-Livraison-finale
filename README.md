# Surveillance de la satisfaction produits — Amazon Reviews 2023

Plateforme décisionnelle de bout en bout (projet *Processus décisionnel BigData*, EMSI).
Architecture **Kappa** organisée en **médaillon** (Bronze, Silver, Gold) sur **Delta Lake**.

**Problème métier :** détecter tôt les produits dont la satisfaction se dégrade, en repérant les avis négatifs à partir de leur texte et en alertant quand leur part augmente.

## Architecture

```
JSONL ──> PostgreSQL ──Debezium (CDC)──> Kafka ──> Bronze ──> Silver ──> Gold ──┬─> Superset (dashboard métier)
          (source)      user_id haché    (rétention ∞)  (brut)   (GE + dédup)  (cube, alertes, features) ├─> MLlib + MLflow (modèle)
                                                                                                └─> Grafana (suivi du flux)
              Airflow orchestre : bronze → silver → gold → ML → export → métriques
              Gouvernance : catalogue, compte en lecture seule, RGPD
```

| Volet | Outil |
|---|---|
| Ingestion (CDC) | PostgreSQL + Debezium + Kafka |
| Lakehouse | Spark 3.5 + Delta Lake 3.2 |
| Qualité | Great Expectations 0.18 (6 contrôles à l'entrée de Silver) |
| Analytics | Spark SQL (`GROUP BY CUBE`) |
| ML | Spark MLlib (TF-IDF ; régression logistique et Naive Bayes comparés), suivi MLflow |
| Orchestration | Airflow 2.9 (DAG `chaine_avis_amazon`) |
| Restitution | Superset (dashboard métier), Streamlit (test du modèle), Grafana (suivi du flux) |
| Gouvernance | Catalogue SQL, compte `lecteur`, hachage de `user_id` |

## Données

[Amazon Reviews 2023](https://amazon-reviews-2023.github.io/) (McAuley Lab, UC San Diego), catégorie **Video_Games** : 4,6 M de notes, 2,8 M d'utilisateurs, 137 K produits.
Référence : Hou et al., *Bridging Language and Items for Retrieval and Recommendation*, arXiv:2403.03952, 2024.
La démonstration utilise un **échantillon de 50 000 avis** (limite de mémoire à 8 Go) ; le pipeline est écrit pour le jeu complet (`python load.py ... --limit 0`).
Un petit échantillon de 3 000 avis est fourni dans `sample/` pour tester sans téléchargement (`python load.py sample\Video_Games_sample.jsonl.gz --limit 0`).

Le fichier complet n'est pas dans le dépôt :
```
mkdir data
curl -L -o data/Video_Games.jsonl.gz https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/review_categories/Video_Games.jsonl.gz
```

## Prérequis

Windows, Docker Desktop, Python 3.8+ (`pip install psycopg2-binary`).
Mémoire : **8 Go minimum** en démarrant les services **par groupes** (jamais tous ensemble), 16 Go recommandés.
Tous les ports sont publiés sur `127.0.0.1` uniquement.

## Démarrage

1. **Secrets.** `copy env.example .env`, puis éditer `.env` (mots de passe PostgreSQL et Grafana, sel de hachage). Chaque ligne doit avoir la forme `NOM=valeur`, sans espace.
2. **Ingestion :**
   ```
   docker compose up -d postgres kafka connect
   python load.py data\Video_Games.jsonl.gz
   python register_connector.py
   check_kafka.bat
   ```
   `check_kafka.bat` doit afficher `amazon.public.reviews:0:50000`.
3. **Chaîne complète**, au choix :
   - **Airflow :** `docker compose up -d --no-deps spark kafka mlflow postgres airflow`, mot de passe via `docker compose exec airflow cat /opt/airflow/standalone_admin_password.txt`, puis http://127.0.0.1:8080, DAG `chaine_avis_amazon`, bouton Trigger (11 à 16 minutes) ;
   - **À la main :** `run_pipeline.bat` (Bronze et Silver), `run_gold.bat`, `run_ml.bat`, `run_export.bat`, `run_metrics.bat`.
4. **Gouvernance** (après l'export, car les tables Gold doivent exister) : `appliquer_gouvernance.bat`. Il crée le catalogue de métadonnées et le compte en lecture seule `lecteur` (mot de passe ajouté à `.env`). Vérifier `lit_reviews = f` et `lit_gold = t`.
5. **Restitution** (un service à la fois sur 8 Go) :
   - Superset : `setup_superset.bat` (1re fois), puis http://127.0.0.1:8088. Installer le pilote : `docker compose exec -u root superset pip install psycopg2-binary`, puis `docker compose restart superset`. Connexion base : hôte `postgres`, port `5432`, base `amazon`, utilisateur `lecteur`, mot de passe `LECTEUR_PASSWORD`. Un export du dashboard est dans `superset/dashboard_satisfaction.zip` (page Dashboards, icône d'import en haut à droite ; saisir `LECTEUR_PASSWORD` si Superset le demande) ;
   - Grafana : `docker compose up -d --no-deps grafana`, puis http://127.0.0.1:3000 (tableau de bord provisionné, nécessite `LECTEUR_PASSWORD`) ;
   - Streamlit : `run_streamlit.bat`, puis http://127.0.0.1:8501 (après `run_ml.bat` et `appliquer_gouvernance.bat` ; Docker 26 ou plus récent). Le 1er lancement construit l'image et peut durer plusieurs minutes ;
   - MLflow : `docker compose up -d --no-deps mlflow`, puis http://127.0.0.1:5000.
6. **Rejeu Kappa** (nouvelle règle appliquée en relisant Kafka depuis le début) : `run_replay.bat`.
7. **Flux en direct :** `python load.py data\Video_Games.jsonl.gz --skip 50300 --limit 300 --live` dans une fenêtre et `run_live.bat` dans une autre (Ctrl+C pour arrêter). Ajouter 300 à `--skip` à chaque nouvel essai, sinon les avis déjà chargés sont écartés comme doublons. Pour mettre à jour Superset ensuite : `run_gold.bat`, puis `run_export.bat`.

## Structure du dépôt

```
docker-compose.yml / docker-compose.override.yml   services (le second est fusionné automatiquement)
load.py, register_connector.py                     chargement et connecteur Debezium
jobs/        bronze, silver, quality (GE), transform (logique unique), gold, train, export, metrics, compare, runner
dags/        chaine_avis_amazon.py (DAG Airflow)
governance/  catalogue.sql, securite.sql ; appliquer_gouvernance.py
grafana/     source de données et tableau de bord provisionnés
superset/    export du dashboard métier
streamlit/   application : test du modèle et tableau de bord
sample/      échantillon de 3 000 avis
docs/        captures d'écran
spark/       image Spark (Great Expectations, MLflow)
GOUVERNANCE.md   catalogue, sécurité, RGPD, procédure d'effacement
*.bat        commandes de lancement
```

## Résultats (échantillon de 50 000 avis)

| Étape | Résultat |
|---|---|
| Bronze | 50 000 événements (Kafka, via Debezium) |
| Silver | 49 917 avis (78 doublons, 5 textes ne contenant que des espaces, écartés par la règle de validité) ; 6 contrôles GE réussis |
| Gold | cube de 127 854 lignes ; 10 produits en alerte |
| Variables du modèle | `gold.features` : 46 234 avis lors de cette évaluation (notes 3 écartées) ; 36 948 pour apprendre, 9 286 plus récents pour tester |
| Régression logistique (retenue) | AUC-PR 0,80 (hasard : 0,16) ; AUC-ROC 0,95 ; précision 0,66 ; rappel 0,86 ; F1 0,75 |
| Naive Bayes | AUC-PR 0,75 ; AUC-ROC 0,92 ; précision 0,63 ; rappel 0,80 ; F1 0,70 |
| Rejeu Kappa | Silver v1 : 49 917 → v2 : 43 871 (règle « texte d'au moins 20 caractères ») |
| DAG Airflow | 6 tâches, 11 à 16 minutes |
| Flux en direct | 900 avis insérés en trois fois, dont 300 doublons écartés ; Bronze 50 900, Silver 50 517 ; après recalcul de Gold : cube de 129 130 lignes, 8 produits en alerte, 46 508 avis dans `gold.features` |

## Gouvernance et RGPD

Détails dans `GOUVERNANCE.md` : catalogue de 18 tables et 70 colonnes, compte en lecture seule, `user_id` haché (SHA-256 avec sel) dès Debezium, images écartées, e-mails et téléphones masqués, procédure d'effacement documentée.
Limite connue : la rétention illimitée de Kafka complique le droit à l'effacement.

## Limites

Échantillon de 50 000 avis sur 4,6 M ; traitements par micro-lots (quasi temps réel) ; Airflow en mode standalone (SQLite, SequentialExecutor) ; modèle allégé (4 096 variables de texte, 10 itérations) à cause de la mémoire ; le TF-IDF est calculé à l'entraînement, et non dans `gold.features`, car il doit être appris sur le jeu d'entraînement seulement.

## Équipe

| Nom | Rôle | Contributions |
|---|---|---|
| Abderrahmane Sbaii | Ingestion, lakehouse, qualité | PostgreSQL, Debezium, Kafka, Bronze, Silver, Great Expectations |
| Abderrahmane Sbaii, Issam Ariba | Analytics et ML | Gold (cube, alertes, features), modèles MLlib, MLflow |
| Abderrahmane Sbaii, Issam Ariba | Orchestration, visualisation, gouvernance | Airflow, Superset, Grafana, catalogue, sécurité, RGPD |
