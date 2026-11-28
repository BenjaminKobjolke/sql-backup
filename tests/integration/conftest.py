"""Fixtures for integration tests against a disposable local MySQL database."""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import replace
from pathlib import Path
from typing import Any

import pymysql
import pytest

from sqlbackup.config import DbConfig, load_config
from sqlbackup.connection import DatabaseConnection

CONFIG_PATH = Path(__file__).resolve().parents[2] / "configs" / "integration_test.json"
SAFE_PREFIX = "sqlbackup_it"


@pytest.fixture(scope="session")
def it_config() -> DbConfig:
    if not CONFIG_PATH.exists():
        pytest.skip(
            "configs/integration_test.json missing — integration tests need a local MySQL server"
        )

    config = load_config("integration_test", config_dir=CONFIG_PATH.parent)
    if not config.database.startswith(SAFE_PREFIX):
        pytest.fail(
            f"Integration database must start with {SAFE_PREFIX!r}; refusing destructive setup"
        )
    return config


def _server(config: DbConfig) -> pymysql.connections.Connection[Any]:
    return pymysql.connect(
        host=config.host,
        port=config.port,
        user=config.user,
        password=config.password,
        charset="utf8mb4",
        autocommit=True,
    )


def _reset_database(config: DbConfig) -> None:
    if not config.database.startswith(SAFE_PREFIX):
        raise ValueError(f"Refusing to modify database outside {SAFE_PREFIX!r} prefix")
    with _server(config) as connection, connection.cursor() as cursor:
        cursor.execute(f"DROP DATABASE IF EXISTS `{config.database}`")
        cursor.execute(f"CREATE DATABASE `{config.database}` CHARACTER SET utf8mb4")


def _drop_database(config: DbConfig) -> None:
    if not config.database.startswith(SAFE_PREFIX):
        raise ValueError(f"Refusing to drop database outside {SAFE_PREFIX!r} prefix")
    with _server(config) as connection, connection.cursor() as cursor:
        cursor.execute(f"DROP DATABASE IF EXISTS `{config.database}`")


@pytest.fixture
def source_db(it_config: DbConfig) -> Iterator[DbConfig]:
    config = replace(it_config)
    _reset_database(config)
    try:
        yield config
    finally:
        _drop_database(config)


@pytest.fixture
def target_db(it_config: DbConfig) -> Iterator[DbConfig]:
    config = replace(it_config, database=f"{it_config.database}_target")
    _reset_database(config)
    try:
        yield config
    finally:
        _drop_database(config)


def run_sql(config: DbConfig, *statements: str) -> None:
    with DatabaseConnection(config) as database:
        for statement in statements:
            database.execute_sql(statement)


def snapshot(config: DbConfig) -> dict[str, tuple[str, list[tuple[Any, ...]]]]:
    result: dict[str, tuple[str, list[tuple[Any, ...]]]] = {}
    with DatabaseConnection(config) as database:
        for table in database.get_tables():
            ddl = re.sub(r"\sAUTO_INCREMENT=\d+", "", database.get_create_table(table))
            with database.conn.cursor() as cursor:
                cursor.execute(f"SELECT * FROM `{table}` ORDER BY 1")
                result[table] = (ddl, list(cursor.fetchall()))
    return result


def seed(config: DbConfig) -> None:
    run_sql(
        config,
        "CREATE TABLE customers ("
        "id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, "
        "name VARCHAR(100) NOT NULL, notes TEXT NULL, amount DECIMAL(10, 2) NOT NULL, "
        "created_at DATETIME NOT NULL, payload BLOB NOT NULL"
        ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
        "CREATE TABLE orders ("
        "id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, customer_id INT NOT NULL, "
        "description VARCHAR(100) NOT NULL, "
        "CONSTRAINT fk_orders_customer FOREIGN KEY (customer_id) REFERENCES customers(id)"
        ") ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
    )

    customers = [
        ("O'Brien", "single ' and double \" quotes", "12.34", "2026-01-02 03:04:05", b"\x00\xff"),
        ("Back\\slash", "line one\nline two", "0.00", "2026-02-03 04:05:06", b"binary\x00data"),
        ("München 🐈", None, "99999999.99", "2026-03-04 05:06:07", b"\x80\x81\x82"),
        ("Customer 4", "ordinary text", "4.56", "2026-04-05 06:07:08", b"four"),
        ("Customer 5", "last row", "5.67", "2026-05-06 07:08:09", b"five"),
    ]
    orders = [
        (1, "first order"),
        (1, "second order"),
        (2, "backslash customer"),
        (2, "another order"),
        (3, "unicode customer"),
        (4, "fourth customer"),
        (5, "fifth customer"),
    ]

    with (
        pymysql.connect(
            host=config.host,
            port=config.port,
            user=config.user,
            password=config.password,
            database=config.database,
            charset="utf8mb4",
            autocommit=True,
        ) as connection,
        connection.cursor() as cursor,
    ):
        cursor.executemany(
            "INSERT INTO customers (name, notes, amount, created_at, payload) "
            "VALUES (%s, %s, %s, %s, %s)",
            customers,
        )
        cursor.executemany("INSERT INTO orders (customer_id, description) VALUES (%s, %s)", orders)


@pytest.fixture
def seeded_source(source_db: DbConfig) -> DbConfig:
    seed(source_db)
    return source_db
