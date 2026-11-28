"""Integration coverage for real MySQL/MariaDB backup workflows."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest

from sqlbackup import cli
from sqlbackup.backup import backup_database
from sqlbackup.config import DbConfig
from sqlbackup.copy import copy_database
from sqlbackup.exceptions import PushError
from sqlbackup.execute import execute_sql_file
from sqlbackup.push import push_database
from tests.integration.conftest import run_sql, snapshot

pytestmark = pytest.mark.integration


def test_backup_then_push_restores_identical_schema_and_rows(
    seeded_source: DbConfig, target_db: DbConfig, tmp_path: Path
) -> None:
    backup_path = backup_database(seeded_source, tmp_path / "backup.sql", batch_size=2)

    push_database(target_db, backup_path)

    assert snapshot(target_db) == snapshot(seeded_source)


def test_zipped_backup_restores(
    seeded_source: DbConfig, target_db: DbConfig, tmp_path: Path
) -> None:
    backup_path = backup_database(seeded_source, tmp_path / "backup.sql", zip=True)

    assert backup_path.suffix == ".zip"
    push_database(target_db, backup_path)

    assert snapshot(target_db) == snapshot(seeded_source)


def test_push_refuses_non_empty_target_without_force_and_replaces_with_force(
    seeded_source: DbConfig, target_db: DbConfig, tmp_path: Path
) -> None:
    backup_path = backup_database(seeded_source, tmp_path / "backup.sql")

    run_sql(target_db, "CREATE TABLE stale (id INT PRIMARY KEY)")

    with pytest.raises(PushError):
        push_database(target_db, backup_path)

    push_database(target_db, backup_path, force=True)

    assert snapshot(target_db) == snapshot(seeded_source)


def test_copy_database_honours_excludes(seeded_source: DbConfig, target_db: DbConfig) -> None:
    copy_database(seeded_source, target_db, excludes=["orders"])

    assert snapshot(target_db).keys() == {"customers"}
    assert snapshot(target_db)["customers"][1] == snapshot(seeded_source)["customers"][1]


def test_execute_sql_file_runs_statements(seeded_source: DbConfig, tmp_path: Path) -> None:
    sql_path = tmp_path / "changes.sql"
    sql_path.write_text(
        "INSERT INTO customers (name, notes, amount, created_at, payload) "
        "VALUES ('New customer', NULL, 12.50, '2026-01-02 03:04:05', X'00FF');\n"
        "UPDATE customers SET amount = 99.25 WHERE name = 'New customer';\n",
        encoding="utf-8",
    )

    assert execute_sql_file(seeded_source, sql_path) == 2
    rows = snapshot(seeded_source)["customers"][1]
    new_customer = next(row for row in rows if row[1] == "New customer")
    assert new_customer[3] == 99.25


def test_cli_backup_and_push(
    seeded_source: DbConfig,
    target_db: DbConfig,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config_dir = tmp_path / "configs"
    config_dir.mkdir()
    for name, config in (("src", seeded_source), ("dst", target_db)):
        config_path = config_dir / f"{name}.json"
        config_path.write_text(
            json.dumps(
                {
                    "host": config.host,
                    "port": config.port,
                    "user": config.user,
                    "password": config.password,
                    "database": config.database,
                }
            ),
            encoding="utf-8",
        )
    monkeypatch.setattr("sqlbackup.config.CONFIG_BASE_DIR", tmp_path)
    backup_path = tmp_path / "cli-backup.sql"

    monkeypatch.setattr(
        sys,
        "argv",
        ["sqlbackup", "--backup", "--config", "src", "--path", str(backup_path)],
    )
    cli.main()

    monkeypatch.setattr(
        sys,
        "argv",
        ["sqlbackup", "--push", "--config", "dst", "--path", str(backup_path)],
    )
    cli.main()

    assert snapshot(target_db) == snapshot(seeded_source)
