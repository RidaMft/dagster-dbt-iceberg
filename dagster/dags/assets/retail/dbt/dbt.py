import dagster as dg
from dagster_dbt import dbt_assets, DbtCliResource, DbtProject, DbtCliEventMessage
from pathlib import Path
import subprocess
from datetime import datetime

# 🔁 Chemin du projet dbt
DBT_PROJECT_DIR = Path("/opt/dbt/retail_lakehouse")
MANIFEST_PATH = DBT_PROJECT_DIR / "target" / "manifest.json"

# 🧪 Vérification préalable : dbt CLI est-il disponible ?
def _check_dbt_installed():
    try:
        result = subprocess.run(
            ["dbt", "--version"],
            capture_output=True,
            text=True,
            check=True,
        )
        print(f"✅ dbt CLI disponible : {result.stdout.strip().splitlines()[0]}")
    except FileNotFoundError:
        raise RuntimeError(
            "❌ Commande 'dbt' introuvable.\n"
            "→ Installez dbt-spark : `pip install 'dbt-spark[spark_thrift]==1.10.17'`\n"
            "→ Vérifiez avec : `which dbt` dans le conteneur."
        ) from None
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"❌ dbt --version échoué : {e.stderr}") from e

# 🔍 Détection intelligente : faut-il recompiler ?
def _should_recompile() -> bool:
    if not MANIFEST_PATH.exists():
        print("🔍 manifest.json absent → recompile obligatoire.")
        return True

    # Récupère le timestamp du manifest
    manifest_mtime = MANIFEST_PATH.stat().st_mtime

    # Sources à surveiller
    sources = [
        DBT_PROJECT_DIR / "dbt_project.yml",
        DBT_PROJECT_DIR / "profiles.yml",
        DBT_PROJECT_DIR / "models",
        DBT_PROJECT_DIR / "macros",
    ]

    # Dernière modification parmi les sources
    latest_mtime = 0.0
    for src in sources:
        if not src.exists():
            continue
        if src.is_file():
            latest_mtime = max(latest_mtime, src.stat().st_mtime)
        else:  # dossier
            for sql_file in src.rglob("*.sql"):
                latest_mtime = max(latest_mtime, sql_file.stat().st_mtime)

    if latest_mtime > manifest_mtime:
        print(
            f"🔍 Sources modifiées ({datetime.fromtimestamp(latest_mtime):%Y-%m-%d %H:%M}) "
            f"après le manifest ({datetime.fromtimestamp(manifest_mtime):%Y-%m-%d %H:%M}) → recompile."
        )
        return True

    print("✅ manifest.json à jour — pas de recompile nécessaire.")
    return False

# ⚙️ Compile dbt si nécessaire (idempotent)
def _ensure_dbt_compiled():
    _check_dbt_installed()

    if not _should_recompile():
        return

    print("⚙️  Compilation dbt en cours (cela peut prendre 10-30s)...")
    try:
        result = subprocess.run(
            ["dbt", "compile", "--target", "dev"],
            cwd=DBT_PROJECT_DIR,
            check=True,
            capture_output=True,
            text=True,
        )
        print("✅ dbt compile terminé. Asset graph prêt.")
        # Log partiel en cas de debug
        if "Error" in result.stdout or result.stderr.strip():
            print("📝 dbt stdout/stderr (partiel) :", result.stderr[:500] or result.stdout[:500])
    except subprocess.CalledProcessError as e:
        stderr_preview = (e.stderr or e.stdout)[:1000]
        raise RuntimeError(
            f"❌ dbt compile échoué (code {e.returncode}) :\n{stderr_preview}"
        ) from e

# 🔁 Exécution une seule fois au chargement du module
_ensure_dbt_compiled()

# 📦 Déclaration de la ressource Dagster
dbt_resource = DbtCliResource(
    project_dir=str(DBT_PROJECT_DIR),
    profiles_dir=str(DBT_PROJECT_DIR),
    target="dev",
)

# 🚀 Assets auto-générés depuis le manifest
@dbt_assets(
    manifest=str(MANIFEST_PATH),
    project=DbtProject(project_dir=str(DBT_PROJECT_DIR)),
)
def retail_dbt_assets(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    """
    Assets dbt auto-détectés (un par modèle).
    Dagster gère le streaming, le lineage, et le rerun intelligent.
    """
    yield from dbt.cli(["run"], context=context).stream()


# 2️⃣ Asset manuel : dbt run --full-refresh
@dg.asset(
    name="dbt_run_full_refresh",
    group_name="Transformation",
    deps=[retail_dbt_assets],  # déclenche après les modèles incrémentaux
    description="Exécute dbt run avec --full-refresh (utile après changement de schéma).",
)
def dbt_run_full_refresh_asset(
    context: dg.AssetExecutionContext,
    dbt: DbtCliResource,
) -> None:
    context.log.info("🔄 Lancement de `dbt run --full-refresh`...")
    for event in dbt.cli(["run", "--full-refresh"]).stream():
        if isinstance(event, DbtCliEventMessage):
            msg = event.raw_event.get("info", {}).get("msg", "").strip()
            if msg:
                # Log les erreurs en ERROR, le reste en INFO
                level = event.raw_event.get("info", {}).get("level", "").lower()
                if "error" in level or "fail" in msg.lower():
                    context.log.error(f"❌ dbt: {msg}")
                else:
                    context.log.info(f"dbt: {msg}")
    context.log.info("✅ dbt run --full-refresh terminé.")

# 3️⃣ Asset manuel : dbt test
@dg.asset(
    name="dbt_test",
    group_name="Quality",
    deps=[retail_dbt_assets],  # s'exécute après le run
    description="Exécute les tests dbt (unicité, relations, etc.).",
)
def dbt_test_asset(
    context: dg.AssetExecutionContext,
    dbt: DbtCliResource,
) -> None:
    context.log.info("🧪 Lancement de `dbt test`...")
    for event in dbt.cli(["test"]).stream():
        if isinstance(event, DbtCliEventMessage):
            msg = event.raw_event.get("info", {}).get("msg", "").strip()
            if msg:
                level = event.raw_event.get("info", {}).get("level", "").lower()
                if "error" in level or "fail" in msg.lower():
                    context.log.error(f"❌ dbt test: {msg}")
                else:
                    context.log.info(f"🧪 dbt test: {msg}")
    context.log.info("✅ dbt test terminé.")