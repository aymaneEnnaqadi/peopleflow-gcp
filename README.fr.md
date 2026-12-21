# PeopleFlow — Pipeline de données RH de bout en bout sur Google Cloud

[English](README.md) · **Français**

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow-Cloud_Composer-017CEE?logo=apacheairflow&logoColor=white)
![Cloud Run](https://img.shields.io/badge/Cloud_Run-4285F4?logo=googlecloud&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?logo=googlebigquery&logoColor=white)
![Cloud Build](https://img.shields.io/badge/CI%2FCD-Cloud_Build-4285F4?logo=googlecloud&logoColor=white)

J’ai développé un pipeline de traitement par lots pour permettre aux analystes RH de comparer la paie, les heures supplémentaires et les congés sur **12 mois**. Le pipeline charge un fichier CSV depuis Cloud Storage dans une table BigQuery exploitable en SQL.

**Résultat vérifié le 15 décembre 2026.** Le journal d’une exécution manuelle d’Airflow indique **12 000 lignes chargées**. Lors de ma vérification, BigQuery affichait **48 000 lignes dans la table**. Ce total inclut les chargements précédents et les éventuels doublons.

![Journal Airflow indiquant 12 000 lignes chargées, le CSV source et la table cible](docs/images/load-log.jpg)

---

## Ce que ce projet démontre

| Compétence | Où |
| --- | --- |
| **Orchestration** avec Apache Airflow sur Cloud Composer (planification, nouvelles tentatives, sans rattrapage) | [dags/hr_snapshot_pipeline_dag.py](dags/hr_snapshot_pipeline_dag.py) |
| **Ingestion serverless** : un service Python conteneurisé sur Cloud Run | [main.py](main.py), [Dockerfile](Dockerfile) |
| **Chargement dans l’entrepôt** : BigQuery lit directement le fichier dans Cloud Storage | `load_table_from_uri` dans [main.py](main.py) |
| **CI/CD** : chaque push sur `main` construit une image étiquetée avec le commit Git | [cloudbuild.yaml](cloudbuild.yaml), Artifact Registry |
| **Authentification entre services** : le DAG appelle Cloud Run avec un jeton d’identité Google | `fetch_id_token` dans le DAG |
| **Vérification et compromis assumés** : nombre de lignes contrôlé dans BigQuery, risques de doublons et de sécurité documentés | [Contrôler les données chargées](#5-contrôler-les-données-chargées) |

## Architecture

```mermaid
flowchart TD
    Git[GitHub · main] --> Build[Cloud Build] --> Registry[Artifact Registry]
    Registry -->|Déploiement manuel| Run[Cloud Run · Python]
    DAG[Cloud Composer · Airflow] -->|Appel quotidien ou manuel| Run
    Run -->|Lance le chargement| BQ[BigQuery]
    GCS[Cloud Storage · CSV] -->|Lecture du fichier| BQ
```

Airflow décide **quand** lancer le traitement. Cloud Run précise **quel fichier** charger et **dans quelle table**. BigQuery lit directement le CSV dans le bucket, ce qui évite de transférer le fichier via Airflow.

## Du fichier source au contrôle du chargement

### 1. Déposer les données RH

J’ai déposé `fct_hr_snapshot.csv` dans un bucket à accès restreint à Paris (`europe-west9`). Le fichier contient 16 colonnes et 12 000 lignes de données. Grâce au chemin fixe, le producteur peut déposer le fichier indépendamment du calendrier Airflow. Le CSV doit être présent au démarrage de la tâche.

<details><summary>Cloud Storage · fichier source et accès au bucket</summary>

![Fichier RH dans le bucket de dépôt](docs/images/cloud-storage.jpg)

</details>

### 2. Construire et versionner l’image Docker

Le [Dockerfile](Dockerfile) installe les [dépendances](requirements.txt) sous Python 3.12 et expose la fonction `load_hr_snapshot` sur le port 8080. À chaque push sur `main`, [Cloud Build](cloudbuild.yaml) construit et publie l’image. J’utilise l’identifiant court du commit Git comme étiquette pour retrouver le code associé à chaque version.

<details><summary>Cloud Build et Artifact Registry · suivre le commit fadc73f jusqu’à l’image</summary>

![Construction réussie après un push sur main](docs/images/cloud-build.png)

![Versions de l’image avec l’étiquette fadc73f](docs/images/registry.jpg)

</details>

### 3. Déployer le service et vérifier les accès

J’ai déployé l’image sur Cloud Run dans une étape distincte. Au moment de la capture, la révision `00004-c8g` recevait 100 % du trafic. La [fonction Python](main.py) lance le chargement BigQuery, ignore l’en-tête du CSV et attend la fin du traitement avant de renvoyer le nombre de lignes chargées.

Le DAG envoie un jeton d’identité Google. **Cloud Run autorise actuellement les appels publics.** Toute personne pouvant joindre le service peut donc lancer un chargement. Avant une mise en production, je commencerais par imposer l’authentification IAM et accorder le rôle Cloud Run Invoker au compte de service de Composer. Le compte du service de chargement doit pouvoir lire le fichier, créer des traitements BigQuery et écrire dans la table cible.

<details><summary>Cloud Run · répartition du trafic et authentification</summary>

![Les quatre révisions et le trafic dirigé vers la dernière](docs/images/cloud-run.jpg)

![Accès public sélectionné dans Cloud Run](docs/images/security.jpg)

</details>

### 4. Planifier le chargement avec Airflow

J’ai hébergé le [DAG Airflow](dags/hr_snapshot_pipeline_dag.py) dans Cloud Composer. Son unique tâche Python envoie une requête HTTP POST avec un délai maximal de 120 secondes. Le DAG s’exécute chaque jour et accepte aussi les déclenchements manuels. J’ai désactivé le rattrapage pour éviter de retraiter le fichier actuel pour chaque date passée. En cas d’erreur HTTP, Airflow prévoit une nouvelle tentative.

<details><summary>Composer et Airflow · environnement actif et tâche manuelle réussie</summary>

![Environnement airflow-orchestrator actif dans europe-west9](docs/images/composer.jpg)

![Tâche trigger_load_hr_snapshot réussie le 15 décembre](docs/images/airflow.jpg)

</details>

### 5. Contrôler les données chargées

Le journal en haut de cette page indique le chemin du fichier, la table cible et le nombre de lignes renvoyé par la fonction. J’ai ensuite vérifié le schéma et le nombre total de lignes dans BigQuery.

<details><summary>BigQuery · 16 champs et 48 000 lignes stockées</summary>

![Schéma de la table avec les champs de paie, de congés et de mobilité](docs/images/schema.jpg)

![Détails du stockage BigQuery indiquant 48 000 lignes](docs/images/bigquery.jpg)

</details>

**Éviter les doublons.** Avec `WRITE_APPEND`, chaque exécution quotidienne ajoute à nouveau les mêmes lignes si le fichier reste identique. Un dépassement du délai HTTP peut aussi provoquer une nouvelle tentative pendant que BigQuery termine le premier chargement. J’utiliserais le nom du bucket, le chemin du fichier et son numéro de génération pour identifier chaque chargement et vérifier son état avant de le relancer. Chaque nouvelle version du fichier pourrait ainsi être chargée une seule fois.

## Reproduire et vérifier un chargement

1. Créer un bucket et une table BigQuery conforme au [schéma](docs/images/schema.jpg) dans des emplacements compatibles. Renseigner le projet, le bucket, le jeu de données et la table dans [main.py](main.py). Préparer un CSV conforme nommé `fct_hr_snapshot.csv`.
2. Créer le dépôt Docker `hr-pipeline` dans `europe-west9`. Relier le déclencheur GitHub à [cloudbuild.yaml](cloudbuild.yaml) et autoriser le compte de compilation à publier les images et à écrire les journaux.
3. Déployer l’image étiquetée avec les droits d’exécution décrits à l’étape 3. Exiger l’authentification et autoriser le compte de Composer à appeler le service.
4. Renseigner `FUNCTION_URL` dans le DAG, le déposer dans le dossier des DAG de Composer et importer le CSV dans le bucket. Exécuter la requête ci-dessous avant et après un déclenchement manuel, sans autre écriture simultanée. Comparer la différence avec `rows_loaded` dans le journal de la tâche.

```sql
SELECT COUNT(*) AS total_rows
FROM `YOUR_PROJECT.hr_dataset.fct_hr_snapshot_unpartitioned`;
```

## Structure du projet

```text
.
├── dags/
│   └── hr_snapshot_pipeline_dag.py  # DAG Airflow : appel POST quotidien du service Cloud Run
├── main.py                          # Fonction Cloud Run : chargement GCS -> BigQuery
├── Dockerfile                       # Image Python 3.12 servie par functions-framework
├── requirements.txt                 # Dépendances Python
├── cloudbuild.yaml                  # Construction et publication de l’image à chaque push sur main
└── docs/images/                     # Captures GCP utilisées dans ce README
```

## Prochaines améliorations

- **Service Cloud Run privé** : imposer l’authentification IAM et accorder le rôle Cloud Run Invoker au seul compte de service de Composer.
- **Chargements idempotents** : identifier chaque chargement par bucket + fichier + génération pour éviter tout doublon.
- **Table partitionnée** : partitionner la table BigQuery par mois pour réduire le coût des requêtes.
- **Déclenchement par événement** : lancer le DAG à l’arrivée d’un nouveau fichier (capteur GCS ou Eventarc) plutôt qu’à heure fixe.
- **Configuration et déploiement en CI** : passer les noms du projet, du bucket et de la table en variables d’environnement, et ajouter une étape `gcloud run deploy` à Cloud Build.

## À propos

Réalisé par **Aymane Ennaqadi**, Data Engineer.

[![LinkedIn](https://img.shields.io/badge/LinkedIn-ennaqadi--aymane-0A66C2?logo=linkedin&logoColor=white)](https://www.linkedin.com/in/ennaqadi-aymane)
[![GitHub](https://img.shields.io/badge/GitHub-aymaneEnnaqadi-181717?logo=github&logoColor=white)](https://github.com/aymaneEnnaqadi)
