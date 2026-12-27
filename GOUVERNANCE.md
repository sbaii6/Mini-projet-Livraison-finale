# Gouvernance, sécurité et conformité RGPD

## 1. Catalogue de métadonnées

Le catalogue est stocké dans PostgreSQL et se consulte en SQL ou dans Superset :

- `catalogue_tables` : 18 entrées (nom, couche, emplacement, description, **lignage** `alimentee_par` / `produite_par`, présence de données personnelles, mesure RGPD, responsable, fréquence de mise à jour) ;
- `catalogue_colonnes` : 70 colonnes décrites (type, description, indicateur de donnée personnelle).

Le fichier source est `governance/catalogue.sql` ; il est rejouable (`appliquer_gouvernance.bat`).

Lignage de bout en bout :

```
Amazon Reviews 2023 → public.reviews → amazon.public.reviews (Kafka) → bronze.reviews → silver.reviews / silver.rejects
   → gold.cube, gold.alertes, gold.features → gold_mensuel, gold_produits, gold_alertes (Superset)
   → monitoring_flux, monitoring_kpi (Grafana) ;  gold.features → models.sentiment (MLflow)
```

Requête utile : `SELECT nom, couche, donnees_personnelles FROM catalogue_tables ORDER BY couche;`

## 2. Sécurité

| Mesure | Mise en œuvre |
|---|---|
| Moindre privilège | Compte `lecteur` (lecture seule) utilisé par Superset, Grafana et Streamlit ; il ne voit que les tables Gold, monitoring et catalogue, **pas** `reviews` (vérifié par `has_table_privilege`) |
| Secrets | Mots de passe, sel de hachage et clé Superset dans `.env`, exclu de Git ; `env.example` sans valeur réelle |
| Exposition réseau | Tous les ports publiés sur `127.0.0.1` uniquement (PostgreSQL, Kafka Connect, MLflow, Airflow, Superset, Streamlit, Grafana) ; Kafka et le service de lancement Spark ne sont pas publiés |
| Authentification | Comptes administrateur propres à Superset, Grafana et Airflow ; inscription libre désactivée dans Grafana |
| Traçabilité | Historique des exécutions dans Airflow ; résultats des contrôles qualité conservés (`quality.results`) ; modèles et métriques versionnés dans MLflow |
| Intégrité | Delta Lake (transactions) ; Kafka conserve le journal pour le rejeu |

Limites : mots de passe en clair dans `.env` (un gestionnaire de secrets serait utilisé en production), pas de chiffrement des disques ni du transport (usage local), pas de contrôle d'accès par ligne.

## 3. Conformité RGPD

**Données personnelles concernées.** L'identifiant du relecteur (`user_id`) et le texte libre des avis. Les adresses e-mail, numéros de téléphone et images ne sont pas conservés.

| Principe | Mesure |
|---|---|
| Minimisation | Seules les colonnes utiles sont chargées ; images des avis écartées ; e-mails et téléphones masqués dans le titre et le texte avant la source (`load.py`) |
| Pseudonymisation | `user_id` haché en SHA-256 avec sel **dans le connecteur Debezium** : Kafka, Bronze, Silver, Gold et les sorties ne contiennent que le pseudonyme. Le sel est dans `.env`, hors dépôt |
| Limitation de la finalité | Données agrégées en Gold, sauf `gold.features` (texte des avis, sans `user_id`, réservée à l'entraînement et non exportée) ; le modèle n'utilise aucun identifiant ; dashboards sans donnée individuelle |
| Accès restreint | Compte `lecteur` sans accès à la table source ; Bronze, Silver et `gold.features` ne sont accessibles qu'aux traitements Spark ; Streamlit lit seulement `/lake/models`, en lecture seule, et n'enregistre pas le texte saisi |
| Transparence | Catalogue avec l'indicateur de donnée personnelle par table et par colonne |

**Précision importante.** Une donnée pseudonymisée reste une donnée personnelle au sens du RGPD (elle n'est pas anonyme). La table source `public.reviews` conserve l'identifiant brut tel que fourni par le jeu de données public.

### Procédure d'effacement (droit à l'effacement)

Procédure documentée, **non automatisée** dans ce projet :

1. **Retrouver les lignes dans la source :** `SELECT id FROM reviews WHERE user_id = '<identifiant>';`
2. **Retrouver le pseudonyme sans connaître l'algorithme :** lire un message de Bronze portant le même `id` :
   `SELECT get_json_object(value, '$.after.user_id') FROM delta.`/lake/bronze/reviews` WHERE get_json_object(value, '$.after.id') = <id> LIMIT 1;`
3. **Supprimer dans le lakehouse (Spark SQL) :**
   - `DELETE FROM delta.`/lake/silver/reviews` WHERE user_id = '<pseudonyme>';` (idem pour `/lake/silver/rejects`) ;
   - `DELETE FROM delta.`/lake/bronze/reviews` WHERE value LIKE '%<pseudonyme>%';` ;
   - `VACUUM` sur ces tables pour effacer physiquement les anciennes versions (désactiver au préalable `spark.databricks.delta.retentionDurationCheck.enabled`).
4. **Supprimer dans la source :** `DELETE FROM reviews WHERE user_id = '<identifiant>';`
5. **Recalculer** Gold et les exports (DAG `chaine_avis_amazon`). Les agrégats ne contiennent pas de donnée individuelle ; `gold.features` est réécrite sans les avis supprimés, puis `VACUUM` sur `/lake/gold/features` pour effacer ses anciennes versions.
6. **Kafka :** un message ne peut pas être supprimé individuellement ; voir les limites.

### Limites RGPD à mentionner dans le rapport

- **Rétention illimitée de Kafka** (nécessaire au rejeu Kappa) en tension avec la limitation de la conservation et l'effacement : en production, fixer une durée de rétention, ou utiliser un sujet compacté avec des messages de suppression.
- **Pseudonymisation et non anonymisation** : le texte libre d'un avis peut permettre de ré-identifier quelqu'un ; le masquage par expressions régulières ne couvre ni les noms ni les adresses.
- Un projet réel exigerait en plus : base légale, registre des traitements, analyse d'impact selon le volume, désignation d'un responsable de la protection des données, durée de conservation fixée. Ici, les données sont publiques et le cadre est pédagogique ; ces points sont à valider avec l'encadrant.
