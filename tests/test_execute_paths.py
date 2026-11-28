"""Tests for SQL file selection and path-based execution."""

from __future__ import annotations

import os
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from sqlbackup.config import DbConfig
from sqlbackup.connection import DatabaseConnection
from sqlbackup.exceptions import ExecuteError
from sqlbackup.execute import (
    _list_sql_files,
    _select_sql_file,
    execute_from_path,
    resolve_sql_target,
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


def _touch(path: Path, mtime: float) -> None:
    path.write_text("UPDATE `t` SET `x` = 1;\n", encoding="utf-8")
    os.utime(path, (mtime, mtime))


class TestListSqlFiles:
    def test_sorts_newest_first_by_mtime(self, tmp_path: Path) -> None:
        old = tmp_path / "20260101_old.sql"
        mid = tmp_path / "20260215_mid.sql"
        new = tmp_path / "20260301_new.sql"
        _touch(old, 1000)
        _touch(mid, 2000)
        _touch(new, 3000)

        assert _list_sql_files(tmp_path) == [new, mid, old]

    def test_ignores_non_sql_files(self, tmp_path: Path) -> None:
        _touch(tmp_path / "a.sql", 1000)
        (tmp_path / "readme.txt").write_text("nope", encoding="utf-8")

        assert [p.name for p in _list_sql_files(tmp_path)] == ["a.sql"]

    def test_empty_folder_returns_empty_list(self, tmp_path: Path) -> None:
        assert _list_sql_files(tmp_path) == []


class TestResolveSqlTarget:
    def test_missing_path_raises(self, tmp_path: Path) -> None:
        with pytest.raises(ExecuteError, match="Path not found"):
            resolve_sql_target(tmp_path / "nope")

    def test_file_returns_itself(self, tmp_path: Path) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text("UPDATE `t` SET `x` = 1;\n", encoding="utf-8")
        assert resolve_sql_target(sql_file) == sql_file

    def test_empty_folder_raises(self, tmp_path: Path) -> None:
        with pytest.raises(ExecuteError, match="No .sql files found"):
            resolve_sql_target(tmp_path)

    def test_folder_with_assume_yes_picks_newest(self, tmp_path: Path) -> None:
        old = tmp_path / "old.sql"
        new = tmp_path / "new.sql"
        _touch(old, 1000)
        _touch(new, 2000)

        assert resolve_sql_target(tmp_path, assume_yes=True) == new


class TestSelectSqlFile:
    def test_watcher_input_marker_is_emitted_before_prompt(self, tmp_path: Path, capsys) -> None:
        sql_file = tmp_path / "new.sql"
        _touch(sql_file, 1000)

        def input_after_marker(_prompt: str) -> str:
            assert capsys.readouterr().out.endswith("::tw-input-line::\n")
            return ""

        with (
            patch.dict(os.environ, {"TICKETS_WATCHER_COMMAND_RUN": "1"}),
            patch("builtins.input", side_effect=input_after_marker),
        ):
            assert _select_sql_file(tmp_path, assume_yes=False) == sql_file

    def test_watcher_input_marker_is_not_emitted_in_terminal(self, tmp_path: Path, capsys) -> None:
        sql_file = tmp_path / "new.sql"
        _touch(sql_file, 1000)

        with (
            patch.dict(os.environ, {}, clear=True),
            patch("builtins.input", return_value=""),
        ):
            assert _select_sql_file(tmp_path, assume_yes=False) == sql_file

        assert "::tw-input-line::" not in capsys.readouterr().out

    def test_empty_input_picks_newest(self, tmp_path: Path) -> None:
        old = tmp_path / "old.sql"
        new = tmp_path / "new.sql"
        _touch(old, 1000)
        _touch(new, 2000)

        with patch("builtins.input", return_value=""):
            assert _select_sql_file(tmp_path, assume_yes=False) == new

    def test_numeric_choice_picks_that_file(self, tmp_path: Path) -> None:
        old = tmp_path / "old.sql"
        new = tmp_path / "new.sql"
        _touch(old, 1000)
        _touch(new, 2000)

        with patch("builtins.input", return_value="2"):
            # newest ("new") is index 1, "old" is index 2
            assert _select_sql_file(tmp_path, assume_yes=False) == old

    def test_invalid_then_valid_reprompts(self, tmp_path: Path) -> None:
        new = tmp_path / "new.sql"
        _touch(new, 1000)

        with patch("builtins.input", side_effect=["nope", "1"]):
            assert _select_sql_file(tmp_path, assume_yes=False) == new

    def test_eof_picks_newest(self, tmp_path: Path) -> None:
        old = tmp_path / "old.sql"
        new = tmp_path / "new.sql"
        _touch(old, 1000)
        _touch(new, 2000)

        with patch("builtins.input", side_effect=EOFError):
            assert _select_sql_file(tmp_path, assume_yes=False) == new


class TestExecuteFromPath:
    def test_validates_selected_file_once(
        self, db_config: DbConfig, mock_db_conn: MagicMock, tmp_path: Path
    ) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text("UPDATE `t` SET `x` = 1;\n", encoding="utf-8")

        with (
            patch("sqlbackup.execute.DatabaseConnection", return_value=mock_db_conn),
            patch("sqlbackup.execute.validate_sql_file", wraps=validate_sql_file) as validate,
        ):
            execute_from_path(db_config, sql_file)

        validate.assert_called_once_with(sql_file)

    def test_no_backup_path_skips_backup(
        self, db_config: DbConfig, mock_db_conn: MagicMock, tmp_path: Path
    ) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text("UPDATE `t` SET `x` = 1;\n", encoding="utf-8")

        with (
            patch("sqlbackup.execute.DatabaseConnection", return_value=mock_db_conn),
            patch("sqlbackup.execute.backup_database") as mock_backup,
        ):
            target, backup_written, count = execute_from_path(db_config, sql_file)

        mock_backup.assert_not_called()
        assert backup_written is None
        assert target == sql_file
        assert count == 1

    def test_backup_path_runs_backup_before_execute(
        self, db_config: DbConfig, mock_db_conn: MagicMock, tmp_path: Path
    ) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text("UPDATE `t` SET `x` = 1;\n", encoding="utf-8")
        backup_dir = tmp_path / "backups"
        order: list[str] = []

        def fake_backup(*args: object, **kwargs: object) -> Path:
            order.append("backup")
            return backup_dir / "dump.sql"

        def fake_execute_sql(sql: str) -> None:
            order.append("execute")

        mock_db_conn.execute_sql.side_effect = fake_execute_sql

        with (
            patch("sqlbackup.execute.DatabaseConnection", return_value=mock_db_conn),
            patch("sqlbackup.execute.backup_database", side_effect=fake_backup) as mock_backup,
        ):
            target, backup_written, count = execute_from_path(
                db_config, sql_file, backup_path=backup_dir
            )

        mock_backup.assert_called_once()
        assert order[0] == "backup"
        assert "execute" in order
        assert backup_written == backup_dir / "dump.sql"
        assert count == 1

    def test_backup_path_as_sql_file_used_as_base_with_incremental_and_zip(
        self, db_config: DbConfig, mock_db_conn: MagicMock, tmp_path: Path
    ) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text("UPDATE `t` SET `x` = 1;\n", encoding="utf-8")
        backup_file = tmp_path / "backups" / "backup.sql"

        with (
            patch("sqlbackup.execute.DatabaseConnection", return_value=mock_db_conn),
            patch("sqlbackup.execute.backup_database", return_value=backup_file) as mock_backup,
        ):
            execute_from_path(
                db_config,
                sql_file,
                backup_path=backup_file,
                incremental=30,
                zip=True,
            )

        mock_backup.assert_called_once_with(db_config, backup_file, incremental=30, zip=True)

    def test_backup_path_as_directory_auto_names_dump(
        self, db_config: DbConfig, mock_db_conn: MagicMock, tmp_path: Path
    ) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text("UPDATE `t` SET `x` = 1;\n", encoding="utf-8")
        backup_dir = tmp_path / "backups"

        with (
            patch("sqlbackup.execute.DatabaseConnection", return_value=mock_db_conn),
            patch(
                "sqlbackup.execute.backup_database", return_value=backup_dir / "dump.sql"
            ) as mock_backup,
        ):
            execute_from_path(db_config, sql_file, backup_path=backup_dir)

        called_base = mock_backup.call_args[0][1]
        assert called_base.parent == backup_dir
        # No --incremental given, so execute_from_path timestamps the auto-named base
        # via resolve_incremental_path to keep the exists-guard from ever triggering.
        assert called_base.name.endswith(f"_{db_config.database}.sql")

    def test_dry_run_skips_backup_and_connection(self, db_config: DbConfig, tmp_path: Path) -> None:
        sql_file = tmp_path / "revision.sql"
        sql_file.write_text("UPDATE `t` SET `x` = 1;\n", encoding="utf-8")
        backup_dir = tmp_path / "backups"

        with (
            patch("sqlbackup.execute.DatabaseConnection") as mock_conn_cls,
            patch("sqlbackup.execute.backup_database") as mock_backup,
        ):
            target, backup_written, count = execute_from_path(
                db_config, sql_file, backup_path=backup_dir, dry_run=True
            )

        mock_backup.assert_not_called()
        mock_conn_cls.assert_not_called()
        assert backup_written is None
        assert count == 1

    def test_folder_input_with_assume_yes_picks_newest_and_runs(
        self, db_config: DbConfig, mock_db_conn: MagicMock, tmp_path: Path
    ) -> None:
        old = tmp_path / "old.sql"
        new = tmp_path / "new.sql"
        _touch(old, 1000)
        _touch(new, 2000)

        with patch("sqlbackup.execute.DatabaseConnection", return_value=mock_db_conn):
            target, backup_written, count = execute_from_path(db_config, tmp_path, assume_yes=True)

        assert target == new
        assert backup_written is None
