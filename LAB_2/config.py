# Databricks notebook source
# MAGIC %md
# MAGIC # LAB 2 — shared configuration
# MAGIC
# MAGIC Single source of truth for workspace-specific names. Every notebook starts with `%run ./config` and uses these
# MAGIC constants as **widget defaults**, so a rename of the catalog / storage is a one-line change here (widgets and
# MAGIC job `base_parameters` can still override per run).
# MAGIC
# MAGIC | Item | Value |
# MAGIC |------|-------|
# MAGIC | Workspace | https://adb-7405608636763979.19.azuredatabricks.net/ |
# MAGIC | Catalog | `dbr_retraining_ua6028_1` |
# MAGIC | Schemas | `ochube_bronze` / `ochube_silver` / `ochube_gold` (created on demand, `CREATE SCHEMA IF NOT EXISTS`) |
# MAGIC | Storage base | `abfss://unity-catalog@datalakeua6028dbx1.dfs.core.windows.net/ochube/` |
# MAGIC | Scratch volume | `dbr_retraining_ua6028_1.ochube_bronze.lab2_scratch` → `/Volumes/dbr_retraining_ua6028_1/ochube_bronze/lab2_scratch` (managed, created on demand) |
# MAGIC | External location | `dbr_retraining_ua6028_dl_1` (group `ua-6028-databricks`: READ/WRITE FILES, CREATE EXTERNAL TABLE, CREATE MANAGED STORAGE) |
# MAGIC | Compute | serverless (notebooks and jobs) |
# MAGIC
# MAGIC Layout under the storage base: `raw/`, `landing/`, `_checkpoints/`, `_schemas/`, plus one managed-location
# MAGIC folder per schema (`ochube_bronze/` …).

# COMMAND ----------

WORKSPACE_URL = "https://adb-7405608636763979.19.azuredatabricks.net/"
USER_EMAIL = "ochube@softserve.academy"

CATALOG = "dbr_retraining_ua6028_1"
BRONZE_SCHEMA = "ochube_bronze"
SILVER_SCHEMA = "ochube_silver"
GOLD_SCHEMA = "ochube_gold"

STORAGE_ACCOUNT = "datalakeua6028dbx1"
CONTAINER = "unity-catalog"
EXTERNAL_LOCATION = "dbr_retraining_ua6028_dl_1"
BASE_PATH = f"abfss://{CONTAINER}@{STORAGE_ACCOUNT}.dfs.core.windows.net/ochube"

SECRET_SCOPE = "ochube-kv-scope"
SECRET_KEY = "eventhub-connection-string"

# UC managed volume used as POSIX scratch space (downloads, parquet cache, staging of landing files).
# Serverless compute cannot use `file:/tmp` through dbutils.fs; a volume path works for open()/pandas AND dbutils.fs.
SCRATCH_VOLUME = "lab2_scratch"
SCRATCH_VOLUME_FQN = f"{CATALOG}.{BRONZE_SCHEMA}.{SCRATCH_VOLUME}"
SCRATCH_PATH = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/{SCRATCH_VOLUME}"

# COMMAND ----------


def ensure_schema(catalog: str, schema: str, base_path: str = BASE_PATH) -> None:
    """CREATE SCHEMA IF NOT EXISTS with a managed location under the lab storage base.

    Falls back to the catalog's default managed storage when the external location does not allow
    CREATE MANAGED STORAGE for the caller (the tables still work, they just live in the catalog root).
    """
    fqn = f"`{catalog}`.`{schema}`"
    try:
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fqn} MANAGED LOCATION '{base_path}/{schema}'")
    except Exception as err:
        print(f"[config] MANAGED LOCATION not accepted for {fqn} ({str(err).splitlines()[0][:160]}); "
              "creating the schema with the catalog's default storage instead")
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS {fqn}")


def ensure_volume(volume_fqn: str = SCRATCH_VOLUME_FQN, base_path: str = BASE_PATH) -> str:
    """CREATE VOLUME IF NOT EXISTS <catalog>.<schema>.<volume> (managed) and return its /Volumes/... path.

    The schema is created first with a MANAGED LOCATION under the lab storage base, so the volume's bytes land in our
    container. Needs CREATE VOLUME on the schema (the schema owner has it).
    """
    catalog, schema, volume = volume_fqn.split(".")
    ensure_schema(catalog, schema, base_path)
    spark.sql(f"CREATE VOLUME IF NOT EXISTS `{catalog}`.`{schema}`.`{volume}` COMMENT 'LAB 2 scratch: downloads, parquet cache, landing staging'")
    path = f"/Volumes/{catalog}/{schema}/{volume}"
    print(f"[config] scratch volume {volume_fqn} -> {path}")
    return path


def check_storage(base_path: str = BASE_PATH) -> None:
    """Smoke test: can this user create folders and list under the storage base?"""
    try:
        dbutils.fs.mkdirs(f"{base_path}/_smoke_test")
        entries = dbutils.fs.ls(base_path)
    except Exception as err:
        raise RuntimeError(
            f"Storage base {base_path} is not accessible: {str(err).splitlines()[0][:300]}\n"
            f"Check that external location `{EXTERNAL_LOCATION}` covers this path and that your group has "
            "READ FILES / WRITE FILES on it (Catalog Explorer -> External Data -> External Locations)."
        ) from err
    print(f"[config] storage OK: {base_path}")
    for e in entries:
        print(f"  {'<dir> ' if e.isDir() else '      '}{e.name}")


def get_secret(scope: str = SECRET_SCOPE, key: str = SECRET_KEY) -> str:
    """dbutils.secrets.get with an actionable error when the scope/key does not exist in this workspace."""
    try:
        return dbutils.secrets.get(scope=scope, key=key)
    except Exception as err:
        try:
            scopes = [s.name for s in dbutils.secrets.listScopes()]
        except Exception:
            scopes = ["<could not list scopes>"]
        raise RuntimeError(
            f"Secret '{key}' in scope '{scope}' is not available in this workspace (scopes visible to you: {scopes}). "
            "Create the Key Vault-backed scope (Settings -> Secrets, or `databricks secrets create-scope`) and add the "
            "Event Hubs connection string under that key, or point the `secret_scope` / `secret_key` widgets to the right place."
        ) from err


print(f"[config] catalog={CATALOG} base_path={BASE_PATH} user={USER_EMAIL}")
