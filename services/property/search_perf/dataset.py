from contextlib import contextmanager
from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
import hashlib
import json
import re
import subprocess

from import_user_property_seed import DATETIMES, TABLE_COLUMNS, load_snapshot, prepare_tables
from listings_core.config import ROOT, Settings
from listings_core.repository import MySQLRepository

DEFAULT_DB = "airbnb_search_perf"
KIND = "role-a-isolated-search-performance-v1"
INDEX = "idx_properties_search_city_price"
WORKLOAD = {"location": "San Jose", "guest_count": 2, "maximum_nightly_price": 250.0,
            "required_amenities": ["parking", "kitchen"], "sort": "price_asc", "page_size": 20}


def guard_database(name):
    if not isinstance(name, str) or not re.fullmatch(r"airbnb_search_perf(?:_[a-z0-9]{1,20})?", name):
        raise ValueError("Only airbnb_search_perf or a bounded airbnb_search_perf_<suffix> database is allowed")
    return name


class PerfRepository(MySQLRepository):
    def __init__(self, settings):
        guard_database(settings.mysql_database)
        super().__init__(settings)

    @contextmanager
    def connection(self, *, write=False):
        with super().connection(write=write) as conn:
            with conn.cursor() as cursor:
                cursor.execute("SET SESSION optimizer_switch='use_invisible_indexes=off'")
            yield conn


def repository(database):
    guard_database(database)
    cfg = replace(Settings.from_env(), mysql_database=database, cache_enabled=False)
    return PerfRepository(cfg)


def expanded_tables(data, copies):
    if type(copies) is not int or not 1 <= copies <= 100:
        raise ValueError("copies must be an integer from 1 to 100")
    tables = prepare_tables(data)
    original_props, original_links = tables["properties"], tables["property_amenities"]
    pid_index = TABLE_COLUMNS["properties"].index("property_id")
    props, links = [], []
    for copy_no in range(copies):
        def copied(pid): return pid if copy_no == 0 else f"perf-{copy_no:03d}-{pid}"
        for source in original_props:
            row = list(source); row[pid_index] = copied(row[pid_index]); props.append(tuple(row))
        links.extend((copied(pid), amenity) for pid, amenity in original_links)
    return {**tables, "properties": props, "property_amenities": links}


def canonical_row(table, row):
    def logical_json(v):
        if v is None: return ["null"]
        if isinstance(v, bool): return ["boolean", v]
        if isinstance(v, (int, float, Decimal)): return ["number", format(Decimal(str(v)).normalize(), "f")]
        if isinstance(v, str): return ["string", v]
        if isinstance(v, list): return ["array", [logical_json(x) for x in v]]
        return ["object", [[k, logical_json(v[k])] for k in sorted(v)]]
    result = []
    for column, value in zip(TABLE_COLUMNS[table], row):
        if value is None:
            result.append(None)
        elif column == "preferences":
            result.append(logical_json(json.loads(value) if isinstance(value, str) else value))
        elif column in DATETIMES:
            stamp = datetime.fromisoformat(value.replace("Z", "+00:00")) if isinstance(value, str) else value
            if stamp.tzinfo is not None: stamp = stamp.astimezone(timezone.utc).replace(tzinfo=None)
            result.append(stamp.strftime("%Y-%m-%d %H:%M:%S.%f"))
        elif isinstance(value, (int, float, Decimal)):
            result.append(format(Decimal(str(value)).normalize(), "f"))
        elif isinstance(value, date):
            result.append(value.isoformat())
        else:
            result.append(value)
    return result


def fingerprint(tables):
    digest = hashlib.sha256()
    for table in sorted(TABLE_COLUMNS):
        rows = [canonical_row(table, row) for row in tables[table]]
        rows.sort(key=lambda r: (r[0], r[1]) if table in {"property_amenities", "saved_properties"} else (r[0],))
        digest.update(json.dumps([table, rows], separators=(",", ":"), ensure_ascii=False).encode())
    return digest.hexdigest()


def read_tables(repo):
    tables = {}
    with repo.connection() as conn, conn.cursor() as cursor:
        for table, columns in TABLE_COLUMNS.items():
            cursor.execute("SELECT " + ",".join("`" + c + "`" for c in columns) + " FROM " + table)
            tables[table] = [tuple(row[c] for c in columns) for row in cursor.fetchall()]
    return tables


def bound_rows(table, rows):
    """The seed SQL exporter accepts dicts; DB-API parameter binding does not."""
    columns = TABLE_COLUMNS[table]
    result = []
    for row in rows:
        result.append(tuple(json.dumps(value, ensure_ascii=False, sort_keys=True, allow_nan=False)
                            if column == "preferences" and isinstance(value, dict) else value
                            for column, value in zip(columns, row)))
    return result


def metadata(repo):
    guard_database(repo.settings.mysql_database)
    with repo.connection() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT metadata FROM search_perf_meta WHERE singleton=1")
        row = cursor.fetchone()
    if row is None: raise ValueError("Performance DB has no completed preparation marker")
    info = json.loads(row["metadata"]) if isinstance(row["metadata"], str) else row["metadata"]
    if info.get("kind") != KIND or info.get("database") != repo.settings.mysql_database:
        raise ValueError("Performance DB ownership marker differs; refusing to operate")
    return info


def verify(repo, info=None):
    info = info or metadata(repo)
    actual = read_tables(repo)
    counts = {table: len(rows) for table, rows in actual.items()}
    if counts != info["counts"] or fingerprint(actual) != info["content_sha256"]:
        raise ValueError("Performance fixture changed; use a new isolated DB rather than overwriting it")
    return info


def docker_root(sql):
    # Password stays inside the existing container environment, never argv/output.
    command = ["docker", "compose", "-f", "infra/docker-compose.yml", "exec", "-T", "mysql",
               "sh", "-c", 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" exec mysql -uroot --batch --skip-column-names', "--"]
    result = subprocess.run(command, input=sql, text=True, capture_output=True, cwd=ROOT)
    if result.returncode: raise RuntimeError("Docker MySQL setup failed; inspect container readiness/root configuration")
    return result.stdout


def prepare(database=DEFAULT_DB, copies=25, *, apply=False):
    guard_database(database)
    cfg = Settings.from_env()
    manifest, data = load_snapshot(cfg.seed_dir)
    tables = expanded_tables(data, copies)
    info = {"kind": KIND, "database": database, "copies": copies,
            "source_dataset_version": manifest["dataset_version"],
            "source_manifest_sha256": hashlib.sha256((cfg.seed_dir / "manifest.json").read_bytes()).hexdigest(),
            "counts": {table: len(rows) for table, rows in tables.items()}, "content_sha256": fingerprint(tables),
            "dataset_note": "Synthetic replicated listing fixtures; not new benchmark labels or additional genuine review rows"}
    if not apply: return {"status": "DRY_RUN_PASS", "database_written": False, **info}
    if not re.fullmatch(r"[A-Za-z0-9_]{1,32}", cfg.mysql_user): raise ValueError("Unsupported local MySQL username")
    docker_root(f"CREATE DATABASE IF NOT EXISTS `{database}`; GRANT ALL ON `{database}`.* TO '{cfg.mysql_user}'@'%';")
    existing = set(docker_root(f"SHOW TABLES FROM `{database}`;").splitlines())
    allowed = set(TABLE_COLUMNS) | {"search_perf_meta"}
    if existing - allowed: raise ValueError("Existing DB contains unrelated tables; preparation refused")
    repo = repository(database)
    if "search_perf_meta" in existing:
        with repo.connection() as conn, conn.cursor() as cursor:
            cursor.execute("SELECT metadata FROM search_perf_meta WHERE singleton=1")
            prior = cursor.fetchone()
        if prior:
            old = metadata(repo)
            if old != info: raise ValueError("Existing performance fixture uses different parameters; choose a new allowed DB suffix")
            verify(repo, old)
            return {"status": "ALREADY_PREPARED", "database_written": False, **old}
    if existing:
        with repo.connection() as conn, conn.cursor() as cursor:
            for table in existing:
                cursor.execute("SELECT COUNT(*) AS n FROM " + table)
                if cursor.fetchone()["n"]: raise ValueError("Unmarked nonempty performance DB refused; no rows changed")
    schema = (ROOT / "db/mysql/01_users_properties.sql").read_text()
    docker_root(f"USE `{database}`;\n" + schema + "\nCREATE TABLE IF NOT EXISTS search_perf_meta (singleton TINYINT PRIMARY KEY,metadata JSON NOT NULL);")
    with repo.connection(write=True) as conn, conn.cursor() as cursor:
        for table, columns in TABLE_COLUMNS.items():
            sql = "INSERT INTO " + table + " (" + ",".join("`"+c+"`" for c in columns) + ") VALUES (" + ",".join(["%s"]*len(columns)) + ")"
            for start in range(0, len(tables[table]), 250):
                cursor.executemany(sql, bound_rows(table, tables[table][start:start+250]))
        cursor.execute("INSERT INTO search_perf_meta VALUES (1,%s)", (json.dumps(info, sort_keys=True),))
    verify(repo, info)
    with repo.connection(write=True) as conn, conn.cursor() as cursor:
        cursor.execute("ANALYZE TABLE properties,property_amenities")
    return {"status": "PREPARED_AND_VERIFIED", "database_written": True, **info}


def visibility(repo):
    metadata(repo)
    with repo.connection() as conn, conn.cursor() as cursor:
        cursor.execute("SELECT IS_VISIBLE FROM information_schema.statistics WHERE TABLE_SCHEMA=%s AND TABLE_NAME='properties' AND INDEX_NAME=%s LIMIT 1", (repo.settings.mysql_database, INDEX))
        row = cursor.fetchone()
    if row is None: raise ValueError("Expected search index is missing")
    return row["IS_VISIBLE"] == "YES"


def set_visibility(repo, visible):
    metadata(repo)
    with repo.connection(write=True) as conn, conn.cursor() as cursor:
        cursor.execute("ALTER TABLE properties ALTER INDEX " + INDEX + (" VISIBLE" if visible else " INVISIBLE"))
    if visibility(repo) is not visible: raise ValueError("Index visibility change was not confirmed")
