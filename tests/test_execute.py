"""Tests for execute module."""

from __future__ import annotations

import zipfile
from pathlib import Path
from unittest.mock import MagicMock, call, patch

import pytest

from sqlbackup.config import DbConfig
from sqlbackup.connection import DatabaseConnection
from sqlbackup.exceptions import ExecuteError
from sqlbackup.execute import (
    execute_sql_file,
    validate_sql_file,
)


@pytest.fixture()
def db_config() -> DbConfig:
    return DbConfig(host="localhost", port=3306, user="root", password="secret", database="testdb")


@pytest.fixture()
def mock_db_conn() -> MagicMock:
    mock = MagicMock(spec=DatabaseConnection)
    mock.__enter__ = MagicMock(return_value=mock)
    mock.__exit__ = MagicMock(return_value=False)
    return mock


class TestValidateSqlFile:
    def test_missing_file_raises(self, tmp_path: Path) -> None:
        missing = tmp_path / "missing.sql"
        with pytest.raises(ExecuteError, match="SQL file not found"):
            validate_sql_file(missing)

    def test_empty_file_raises(self, tmp_path: Path) -> None:
        sql_file = tmp_path / "empty.sql"
        sql_file.write_text("-- just a comment\n\n", encoding="utf-8")
        with pytest.raises(ExecuteError, match="No executable SQL statements"):
            validate_sql_file(sql_file)

    def test_delimiter_block_raises(self, tmp_path: Path) -> None:
        sql_file = tmp_path / "proc.sql"
        sql_file.write_text(
            "DELIMITER $$\nCREATE PROCEDURE foo() BEGIN SELECT 1; END $$\nDELIMITER ;\n",
            encoding="utf-8",
        )
        with pytest.raises(ExecuteError, match="DELIMITER"):
            validate_sql_file(sql_file)

    def test_unterminated_statement_raises(self, tmp_path: Path) -> None:
        sql_file = tmp_path / "truncated.sql"
        sql_file.write_text(
            "UPDATE `app_contests` SET `foo` = 'bar';\n"
            "ALTER TABLE `app_contests` ADD COLUMN `baz` INT",
            encoding="utf-8",
        )
        with pytest.raises(ExecuteError, match="unterminated"):
            validate_sql_file(sql_file)

    def test_valid_file_returns_statements(self, tmp_path: Path) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text(
            "-- header comment\n"
            "ALTER TABLE `app_contests` ADD COLUMN `content_vertical_align` VARCHAR(10);\n"
            "UPDATE `app_contests` SET `content_vertical_align` = 'top';\n",
            encoding="utf-8",
        )
        statements = validate_sql_file(sql_file)
        assert len(statements) == 2
        assert "ALTER TABLE `app_contests`" in statements[0]
        assert "UPDATE `app_contests`" in statements[1]

    def test_insert_on_duplicate_key_update_shape(self, tmp_path: Path) -> None:
        """Mirrors the real dbrevisions INSERT ... ON DUPLICATE KEY UPDATE files."""
        sql_file = tmp_path / "translations.sql"
        sql_file.write_text(
            "-- Idempotent via ON DUPLICATE KEY UPDATE.\n"
            "INSERT INTO `frk_translations` (`name`, `de`, `en`) VALUES\n"
            "\t('foo', 'Füße', 'feet — plural')\n"
            "ON DUPLICATE KEY UPDATE\n"
            "\t`de` = VALUES(`de`),\n"
            "\t`en` = VALUES(`en`);\n",
            encoding="utf-8",
        )
        statements = validate_sql_file(sql_file)
        assert len(statements) == 1
        assert "ON DUPLICATE KEY UPDATE" in statements[0]
        assert "Füße" in statements[0]

    def test_zip_input(self, tmp_path: Path) -> None:
        zip_path = tmp_path / "revision.zip"
        with zipfile.ZipFile(zip_path, "w") as zf:
            zf.writestr("revision.sql", "UPDATE `t` SET `x` = 1;\n")
        statements = validate_sql_file(zip_path)
        assert statements == ["UPDATE `t` SET `x` = 1"]


class TestExecuteSqlFile:
    def test_prints_progress(
        self,
        db_config: DbConfig,
        mock_db_conn: MagicMock,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text("UPDATE `t` SET `x` = 1;\n" * 10, encoding="utf-8")

        with patch("sqlbackup.execute.DatabaseConnection", return_value=mock_db_conn):
            execute_sql_file(db_config, sql_file)

        lines = capsys.readouterr().out.splitlines()
        assert lines == [f"Execute... {pct}%" for pct in range(10, 101, 10)]

    def test_executes_each_statement(
        self, db_config: DbConfig, mock_db_conn: MagicMock, tmp_path: Path
    ) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text(
            "ALTER TABLE `t` ADD COLUMN `x` INT;\nUPDATE `t` SET `x` = 1;\n",
            encoding="utf-8",
        )

        with patch("sqlbackup.execute.DatabaseConnection", return_value=mock_db_conn):
            count = execute_sql_file(db_config, sql_file)

        assert count == 2
        calls = mock_db_conn.execute_sql.call_args_list
        assert call("SET SESSION net_read_timeout = 600") in calls
        assert call("SET SESSION net_write_timeout = 600") in calls
        assert call("ALTER TABLE `t` ADD COLUMN `x` INT") in calls
        assert call("UPDATE `t` SET `x` = 1") in calls

    def test_runs_against_non_empty_target_without_force(
        self, db_config: DbConfig, mock_db_conn: MagicMock, tmp_path: Path
    ) -> None:
        """execute never checks get_tables - running against a populated DB is the point."""
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text("UPDATE `t` SET `x` = 1;\n", encoding="utf-8")

        with patch("sqlbackup.execute.DatabaseConnection", return_value=mock_db_conn):
            execute_sql_file(db_config, sql_file)

        mock_db_conn.get_tables.assert_not_called()

    def test_dry_run_never_connects(
        self, db_config: DbConfig, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text(
            "ALTER TABLE `t` ADD COLUMN `x` INT;\nUPDATE `t` SET `x` = 1;\n",
            encoding="utf-8",
        )

        with patch("sqlbackup.execute.DatabaseConnection") as mock_conn_cls:
            count = execute_sql_file(db_config, sql_file, dry_run=True)

        assert count == 2
        mock_conn_cls.assert_not_called()
        out = capsys.readouterr().out
        assert "ALTER TABLE" in out
        assert "UPDATE" in out

    def test_dry_run_invalid_file_still_raises(self, db_config: DbConfig, tmp_path: Path) -> None:
        missing = tmp_path / "missing.sql"
        with pytest.raises(ExecuteError, match="SQL file not found"):
            execute_sql_file(db_config, missing, dry_run=True)

    def test_stops_at_first_failing_statement(
        self, db_config: DbConfig, mock_db_conn: MagicMock, tmp_path: Path
    ) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text(
            "ALTER TABLE `t` ADD COLUMN `x` INT;\nUPDATE `t` SET `x` = 1;\n",
            encoding="utf-8",
        )
        mock_db_conn.execute_sql.side_effect = [None, None, RuntimeError("boom")]

        with (
            patch("sqlbackup.execute.DatabaseConnection", return_value=mock_db_conn),
            pytest.raises(RuntimeError, match="boom"),
        ):
            execute_sql_file(db_config, sql_file)

        # Only the two SET SESSION calls plus the failing ALTER should have run.
        assert mock_db_conn.execute_sql.call_count == 3
