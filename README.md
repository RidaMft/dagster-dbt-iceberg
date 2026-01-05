# 🛒 Retail Data Platform

> **Pipeline de données moderne** pour un cas d’usage retail :  
> Génération de données synthétiques → Stockage brut (MinIO) → Lakehouse Iceberg → Analyse Spark.  
> Construit avec **Dagster**, **PySpark**, **Iceberg**, **MinIO**, **Dbt** et **Docker**.

![Dagster](https://img.shields.io/badge/Dagster-1.7+-blue?logo=data:image/svg+xml;base64,PHN2ZyB4bWxucz0iaHR0cDovL3d3dy53My5vcmcvMjAwMC9zdmciIHZpZXdCb3g9IjAgMCAyNCAyNCI+PHBhdGggZmlsbD0iI2ZmZiIgZD0iTTEyIDJDNi40OCAyIDIgNi40OCAyIDEyczQuNDggMTAgMTAgMTAgMTAtNC40OCAxMC0xMFMxNy41MiAyIDEyIDJ6bTAgMThjLTQuNDEgMC04LTMuNTktOC04czMuNTktOCA4LThzOCAzLjU5IDggOGgtOHoiLz48L3N2Zz4=)
![Spark](https://img.shields.io/badge/Spark-3.5.7-red?logo=apachespark)
![Iceberg](https://img.shields.io/badge/Iceberg-1.10.0-teal?logo=apache)
![MinIO](https://img.shields.io/badge/MinIO-Latest-blue?logo=minio)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker)
![dbt](https://img.shields.io/badge/dbt-1.10.17-black?logo=getdbt&logoColor=white)

---

## 🌐 Architecture

```mermaid
graph LR
    A[Generate Raw Data] -->|Parquet| B(MinIO)
    B --> C[Ingest to Iceberg]
    C --> D[dbt Transformation]
    D --> E[Spark Analytics]
    E --> F[Dashboards / ML]
    style A fill:#4CAF50,stroke:#388E3C
    style B fill:#2196F3,stroke:#0D47A1
    style C fill:#009688,stroke:#004D40
    style D fill:#673AB7,stroke:#311B92  %% Violet pour dbt
    style E fill:#FF9800,stroke:#E65100
    style F fill:#9E9E9E,stroke:#424242
```

### Composants clés
- **Dagster** : Orchestration, observabilité, lineage.
- **PySpark** : Traitement distribué (connecté à `spark-master` distant).
- **Apache Iceberg** : Format de table transactionnel (time travel, schema evolution).
- **MinIO** : Stockage objet compatible S3 (développement & tests).
- **Faker** : Génération de données retail réalistes (français, catégories, prix).

---

## 🚀 Fonctionnalités

### ✅ Génération de données
- `raw_stores`, `raw_products`, `raw_employees`, `raw_sales`, `raw_inventory`
- Données cohérentes (ex: ventes liées à des magasins/employés existants)
- Partitionnement journalier (`run_date=YYYY-MM-DD/`)

### ✅ Lakehouse Iceberg
- Ingestion incrémentale (`append`) ou complète (`replace`)
- Maintenance automatique :
  - `expire_snapshots`
  - `rewrite_data_files` (compaction)
  - `remove_orphan_files`
- Checks de qualité intégrés (Dagster Asset Checks)


## 🔁 Transformation dbt

> **Modélisation incrémentale et testable** des données brutes → tables business prêtes à l’analyse.  
> dbt compile le DAG de dépendances, exécute les modèles (`run`), valide les tests (`test`), et documente le lineage — tout orchestré par Dagster.

![dbt](https://img.shields.io/badge/dbt-1.10.17-black?logo=getdbt&logoColor=white)

### ✅ Fonctionnalités dbt intégrées
- **Modèles modulaires** : `stg_*`, `int_*`, `fct_*`, `dim_*` (star schema)
- **Tests automatiques** :
  - Unicité, non-nullité, relations (`relationships`)
  - Tests personnalisés (ex: `check_sales_amount_positive`)
- **Documentation auto-générée** (via `dbt docs generate`)
- **Exécution idempotente** : Dagster ne recompile que si les sources/modèles ont changé
- **Support complet Spark + Nessie + Iceberg** :
  - Branching Nessie (`dev`/`main`)
  - Tables Iceberg incrémentales (`merge`)
  - S3 via MinIO (dev) → S3 AWS (prod)

### 🛠️ Exécution via Dagster
| Asset | Description |
|------|-------------|
| `retail_dbt_assets` | ✅ Génération automatique d’un asset par modèle dbt (15+ assets visibles dans l’UI) |
| `dbt_run_full_refresh` | 🔄 Asset manuel pour forcer `--full-refresh` (ex: après schema change) |
| `dbt_test` *(optionnel)* | 🧪 Exécute `dbt test` après `run` (intégré dans les jobs CI/CD) |

### ✅ Infrastructure
- Tests automatisés : `test_all_infra` (MinIO + Spark + Iceberg)
- Configuration centralisée (`utils/config.py`)
- Variables d’environnement pour multi-environnement (dev/staging/prod)

---

## 🛠️ Prérequis

- Docker & Docker Compose
- Python 3.11+
- Java 17 (pour Spark)

> ℹ️ **Pas besoin d’installer Spark localement** — le conteneur `spark-master` fournit le cluster.

---

## 📦 Démarrage rapide

```bash
# 1. Clone le projet
git clone https://github.com/votre-org/retail-data-platform.git
cd retail-data-platform

# 2. Lance l'infrastructure
docker compose -f ./docker-compose.yaml -f ./docker-compose-dagster.yaml --env-file .env up -d --build

# 3. Arrêt et nettoyage
docker compose -f ./docker-compose.yaml -f ./docker-compose-dagster.yaml --env-file .env down

# Nettoyage complet de Docker
docker system prune -a --volumes
```

→ Accède à l’UI à [`http://localhost:3000`](http://localhost:3000)

---

## ▶️ Exécution manuelle

| Action | Commande |
|--------|----------|
| Générer données brutes | `dagster job execute -j generate_daily_raw_data` |
| Ingestion Iceberg | `dagster job execute -j ingest_raw_to_iceberg` |
| Maintenance Iceberg | `dagster job execute -j iceberg_maintenance` |
| Test d’infrastructure | `dagster job execute -j test_all_infra` |

---

## 📁 Structure du projet

```
retail-data-platform/
├── dagster/                    # 🎛️ Code Dagster (orchestration)
│   ├── dags/
│   │   ├── assets/
│   │   ├── jobs/
│   │   ├── resources/
│   │   ├── schedules/
│   │   └── utils/
│   ├── app.py                  # Point d’entrée principal
│   └── utils.py                # Utilitaires globaux
│
├── dbt/                        # 🔁 Projet dbt (indépendant)
│   ├── logs/                   # Logs des exécutions dbt
│   └── retail_lakehouse/       # Dossier racine du projet dbt
│       ├── analyses/           # Résultats d’analyse (ex: SQL générés par dbt docs)
│       ├── logs/               # Logs spécifiques à ce projet
│       ├── macros/             # Macros personnalisées
│       ├── models/             # Modèles SQL (stg_, int_, fct_, dim_)
│       ├── seeds/              # Données statiques (ex: listes de catégories, magasins)
│       ├── snapshots/          # Snapshots (ex: historisation de tables dimensionnelles)
│       ├── tests/              # Tests personnalisés
│       ├── .gitignore          # Ignore les artefacts (target/, logs/)
│       ├── .user.yml           # Config utilisateur locale
│       ├── dbt_project.yml     # Configuration principale du projet
│       └── profiles.yml        # 🔑 Connexion Spark + Nessie + MinIO (dev/prod)
│       ├── docker/
│       │   ├── dagster.yaml
│       │   ├── workspace.yaml
│       │   ├── Dockerfile.dagster
│       │   ├── Dockerfile.user_code
│
├── docker-compose.yaml         # Infrastructure : MinIO, Spark, Nessie
├── docker-compose-dagster.yaml # Services Dagster (code server, daemon)
├── notebooks/                  # 📓 Notebooks exploratoires
├── spark/                      # Config Spark
├── .env.example                # Variables d’environnement
└── README.md

---

## ⚙️ Configuration

### Variables d’environnement (`.env`)

```env
# MinIO
S3_ENDPOINT_URL=http://minio:9000
AWS_ACCESS_KEY_ID=minio
AWS_SECRET_ACCESS_KEY=minio123

# Iceberg
ICEBERG_CATALOG=retail
ICEBERG_NAMESPACE=raw
ICEBERG_TABLES=stores,products,employees,sales,inventory

# Spark
SPARK_MASTER_URL=spark-master
SPARK_MASTER_PORT=7077
```

> 📝 Copie `.env.example` → `.env` pour démarrer.

---

## 🧪 Tests

### Tests d’infrastructure
Lance le job `test_all_infra` pour valider :
- ✅ Connexion à MinIO
- ✅ Connexion à Spark
- ✅ Namespace Iceberg accessible

### Asset Checks
Chaque asset inclut des checks :
- `check_minio_buckets` → buckets existent
- `check_row_counts` → cohérence lignes lues/écrites
- `check_table_quality` → colonnes requises, seuils métier

---

## 🚀 Déploiement

### Environnements supportés
| Environnement | Spécificités |
|---------------|--------------|
| **Développement** | Docker local, MinIO, Spark standalone |
| **Staging** | ECS/EKS, MinIO → S3, Spark sur EMR |
| **Production** | Kubernetes, S3, Spark sur cluster dédié |

### Bonnes pratiques
- ✅ Branche `dev` → PR → merge dans `main`
- ✅ Asset Checks bloquants en prod
- ✅ Maintenance Iceberg planifiée (nuit)

---

## 📚 Documentation utile

- [Dagster Docs](https://docs.dagster.io/)
- [Iceberg Spark Guide](https://iceberg.apache.org/spark-quickstart/)
- [MinIO Docker Guide](https://min.io/docs/minio/linux/operations/install-deploy-manage/deploy-minio-single-node-single-drive.html)

---

## 🤝 Contribution

1. Crée une branche : `git checkout -b feat/nom-feature`
2. Commit : `git commit -m "feat: ajoute X"`
3. Push : `git push origin feat/nom-feature`
4. Ouvre une PR vers `dev`

> 🔑 **Convention de commits** : [Conventional Commits](https://www.conventionalcommits.org/)

---

## 📜 Licence

MIT License — voir [`LICENSE`](LICENSE)

---

**📦 Prêt à scaler de la donnée synthétique à la production.**  
Développé avec ❤️ pour les data engineers exigeants.

---