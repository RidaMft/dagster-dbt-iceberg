# 🛒 Lakehouse Retail — Modern Data Stack

[![dbt](https://img.shields.io/badge/dbt-1.10.17-ff6b6b?logo=dbt)](https://docs.getdbt.com/)
[![Spark](https://img.shields.io/badge/Spark-3.5-rgb(255,105,180)?logo=apache)](https://spark.apache.org/)
[![Iceberg](https://img.shields.io/badge/Iceberg-1.10-blue?logo=apache)](https://iceberg.apache.org/)
[![Nessie](https://img.shields.io/badge/Nessie-0.79-purple?logo=git)](https://projectnessie.org/)

> **Projet de transformation de données retail**  
> Données brutes → Modèles business-ready avec **dbt + Spark + Iceberg + Nessie + MinIO**.

---

## 📦 Architecture

```
Données brutes (CSV/JSON)
       ↓
MinIO (S3-compatible) ← Stockage
       ↓
Nessie ← Contrôle de version des tables (branches, tags)
       ↓
Iceberg ← Format de table transactionnel (ACID, time travel)
       ↓
Spark ← Moteur de transformation (Thrift ou Session)
       ↓
dbt ← Orchestration des modèles (raw → silver → gold)
       ↓
Dagster ← Orchestration métier + monitoring
```

---

## 🔧 Stack Technique

| Composant | Version | Rôle |
|----------|---------|------|
| **dbt Core** | `1.10.17` | Transformation déclarative |
| **Spark** | `3.5.7` | Moteur distribué |
| **Iceberg** | `1.10.0` | Format de table moderne |
| **Nessie** | `0.79.1` | Git pour les données |
| **MinIO** | `RELEASE.2023-12-20T01-00-09Z` | Stockage S3-compatible |
| **Docker** | Engine `24.0+` | Orchestration locale |

---

## 🚀 Démarrage rapide

### 1. Lancer l’environnement
```bash
# Démarrer Spark + Nessie + MinIO
docker-compose up -d

# Vérifier Thrift
nc -zv localhost 10000  # → Connection succeeded
```

### 2. Installer les dépendances
```bash
python -m venv venv && source venv/bin/activate
pip install -r requirements.txt
```

### 3. Initialiser dbt
```bash
dbt deps          # Installe les packages (si besoin)
dbt debug --target local  # Vérifie la connexion
```

---

## 📂 Structure du projet

```
lakehouse_spark/
├── models/
│   ├── raw/          # Vues sur les tables brutes Iceberg
│   ├── silver/       # Modèles incrémentaux (staging)
│   └── gold/         # Agrégats business-ready
├── tests/            # Tests personnalisés
├── macros/           # Macros dbt réutilisables
├── dbt_project.yml   # Configuration globale
├── profiles.yml      # Connexions (local/dev/prod)
└── README.md
```

### 🔹 Couches de transformation

| Couche | Matérialisation | Description |
|--------|-----------------|-------------|
| **`raw`** | `view` | Accès direct aux tables Iceberg (`retail.raw.sales`) |
| **`silver`** | `incremental` | Nettoyage, déduplication, enrichissement |
| **`gold`** | `table` | KPIs, agrégats, modèles analytiques |

---

## 🛠️ Commandes dbt essentielles

| Commande | Description |
|----------|-------------|
| `dbt compile` | Vérifie la syntaxe (sans exécuter) |
| `dbt run` | Exécute tous les modèles |
| `dbt run --select raw.sales` | Exécute un modèle spécifique |
| `dbt test` | Exécute les tests (`unique`, `not_null`, etc.) |
| `dbt docs generate` | Génère la documentation |
| `dbt docs serve` | Démarre un serveur docs (`http://localhost:8080`) |
| `dbt clean` | Supprime `target/` et `dbt_packages/` |

### 🎯 Bonnes pratiques

- ✅ **Toujours faire `dbt clean`** après modification de `dbt_project.yml`  
- ✅ Utiliser `--target local` en dev, `--target dev` dans Docker  
- ✅ Préférer `{{ ref('model') }}` à `{{ source('schema', 'table') }}` pour les dépendances  
- ✅ Documenter chaque modèle avec `description:` dans le SQL

---

## 🌐 Profils de connexion (`profiles.yml`)

| Target | Hôte | Catalogue | Usage |
|--------|------|-----------|-------|
| `local` | `localhost:10000` | `retail` | Développement local (macOS) |
| `dev` | `spark-master:10000` | `retail` | Développement Docker |
| `prod` | `emr-cluster:10001` | `retail_prod` | Production (AWS) |

→ Basculer avec `dbt run --target dev`.

---

## 🧪 Tests automatisés

Les tests sont définis **directement dans les modèles** :

```sql
-- models/raw/sales.sql
SELECT
    sale_id,
    store_id,
    ...
FROM retail.raw.sales

-- Tests inline (optionnels)
-- WHERE sale_id IS NOT NULL
```

Et dans `schema.yml` (optionnel) :
```yaml
- name: sales
  tests:
    - unique:
        column_name: sale_id
    - not_null:
        column_name: sale_id
```

Exécuter :
```bash
dbt test --select raw.sales
```

---

## 📊 Documentation

Générez la documentation interactive :

```bash
dbt docs generate
dbt docs serve --port 8081
```

→ Accédez à [http://localhost:8081](http://localhost:8081) pour voir :
- Le lineage des modèles  
- Les descriptions de colonnes  
- Les tests associés  

![dbt docs](https://docs.getdbt.com/img/docs/dbt-docs-screenshot.png)

---

## 🚀 Prochaines étapes

- [ ] Intégrer avec **Dagster** pour l’orchestration  
- [ ] Ajouter des **tests de qualité** (ex: volume attendu)  
- [ ] Configurer **CI/CD** (GitHub Actions)  
- [ ] Déployer en **production** (EMR + S3 + Nessie Cloud)

---

## 📞 Support

- **Problème de connexion ?** → Vérifiez `nc -zv localhost 10000`  
- **Modèle non trouvé ?** → `dbt clean && dbt compile`  
- **Erreur Iceberg ?** → Vérifiez les namespaces avec `SHOW NAMESPACES IN retail`

---

> ✨ **Construit avec ❤️ par Rida**  
> *« La donnée est un actif stratégique. La transformer proprement, une obligation. »*
---
