"""Persistência de auditoria no PostgreSQL para coletas e decisões de apólices."""
from __future__ import annotations

from datetime import date
from typing import Any, Mapping, Sequence

import psycopg
from psycopg.rows import dict_row

from flows.business_rules import PolicyDecision
from flows.config import CALANGO_DB_URL


def ensure_audit_tables(conn: psycopg.Connection[Any]) -> None:
    """Garante a existência do schema e das tabelas de auditoria (idempotente)."""
    with conn.cursor() as cur:
        cur.execute("CREATE SCHEMA IF NOT EXISTS auditoria;")
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS auditoria.execucoes_coleta (
                flow_run_id TEXT PRIMARY KEY,
                data_referencia DATE NOT NULL,
                total_municipios INTEGER NOT NULL,
                total_ok INTEGER NOT NULL,
                total_suspeitos INTEGER NOT NULL,
                total_falhas INTEGER NOT NULL,
                taxa_falha DOUBLE PRECISION NOT NULL,
                status TEXT NOT NULL CHECK (status IN ('concluida', 'falha')),
                mensagem TEXT,
                worker_hostname TEXT NOT NULL,
                executado_em TIMESTAMPTZ NOT NULL DEFAULT now()
            );
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS auditoria.coletas_historico (
                id BIGSERIAL PRIMARY KEY,
                flow_run_id TEXT NOT NULL,
                data_referencia DATE NOT NULL,
                municipio TEXT NOT NULL,
                uf CHAR(2) NOT NULL,
                latitude DOUBLE PRECISION NOT NULL,
                longitude DOUBLE PRECISION NOT NULL,
                chuva_acumulada_30d_mm DOUBLE PRECISION,
                chuva_prevista_7d_mm DOUBLE PRECISION,
                temp_open_meteo_c DOUBLE PRECISION,
                temp_openweathermap_c DOUBLE PRECISION,
                diferenca_temp_c DOUBLE PRECISION,
                status TEXT NOT NULL CHECK (status IN ('ok', 'suspeito', 'falha')),
                erro TEXT,
                worker_hostname TEXT NOT NULL,
                coletado_em TIMESTAMPTZ NOT NULL DEFAULT now(),
                UNIQUE (flow_run_id, municipio, uf)
            );
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS auditoria.coletas_municipios (
                data_referencia DATE NOT NULL,
                municipio TEXT NOT NULL,
                uf CHAR(2) NOT NULL,
                latitude DOUBLE PRECISION NOT NULL,
                longitude DOUBLE PRECISION NOT NULL,
                chuva_acumulada_30d_mm DOUBLE PRECISION,
                chuva_prevista_7d_mm DOUBLE PRECISION,
                temp_open_meteo_c DOUBLE PRECISION,
                temp_openweathermap_c DOUBLE PRECISION,
                diferenca_temp_c DOUBLE PRECISION,
                status TEXT NOT NULL CHECK (status IN ('ok', 'suspeito', 'falha')),
                erro TEXT,
                flow_run_id TEXT NOT NULL,
                worker_hostname TEXT NOT NULL,
                coletado_em TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (data_referencia, municipio, uf)
            );
            """
        )
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS auditoria.decisoes_apolices (
                data_referencia DATE NOT NULL,
                apolice TEXT NOT NULL,
                municipio TEXT NOT NULL,
                uf CHAR(2) NOT NULL,
                cultura TEXT NOT NULL,
                limite_chuva_mm DOUBLE PRECISION NOT NULL,
                valor_segurado NUMERIC(14, 2) NOT NULL,
                fator DOUBLE PRECISION NOT NULL,
                chuva_acumulada_30d_mm DOUBLE PRECISION,
                chuva_prevista_7d_mm DOUBLE PRECISION,
                temp_open_meteo_c DOUBLE PRECISION,
                temp_openweathermap_c DOUBLE PRECISION,
                diferenca_temp_c DOUBLE PRECISION,
                status_coleta TEXT NOT NULL,
                decisao TEXT NOT NULL CHECK (decisao IN ('indenizacao', 'alerta', 'conferencia_manual', 'normal')),
                valor_indenizacao NUMERIC(14, 2) NOT NULL DEFAULT 0,
                motivo TEXT NOT NULL,
                flow_run_id TEXT NOT NULL,
                worker_hostname TEXT NOT NULL,
                decidido_em TIMESTAMPTZ NOT NULL DEFAULT now(),
                PRIMARY KEY (data_referencia, apolice)
            );
            """
        )


def record_collection_attempt(
    *,
    flow_run_id: str,
    data_referencia: date,
    results: Sequence[Mapping[str, Any]],
    total_ok: int,
    total_suspeitos: int,
    total_falhas: int,
    taxa_falha: float,
    status: str,
    mensagem: str,
    worker_hostname: str,
    save_canonical_daily: bool,
    db_url: str = CALANGO_DB_URL,
) -> None:
    """Grava histórico da tentativa e, se aprovada, atualiza o snapshot diário canônico."""
    with psycopg.connect(db_url) as conn:
        ensure_audit_tables(conn)
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO auditoria.execucoes_coleta (
                    flow_run_id, data_referencia, total_municipios, total_ok,
                    total_suspeitos, total_falhas, taxa_falha, status, mensagem, worker_hostname
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (flow_run_id) DO UPDATE SET
                    data_referencia = EXCLUDED.data_referencia,
                    total_municipios = EXCLUDED.total_municipios,
                    total_ok = EXCLUDED.total_ok,
                    total_suspeitos = EXCLUDED.total_suspeitos,
                    total_falhas = EXCLUDED.total_falhas,
                    taxa_falha = EXCLUDED.taxa_falha,
                    status = EXCLUDED.status,
                    mensagem = EXCLUDED.mensagem,
                    worker_hostname = EXCLUDED.worker_hostname,
                    executado_em = now();
                """,
                (
                    flow_run_id,
                    data_referencia,
                    len(results),
                    total_ok,
                    total_suspeitos,
                    total_falhas,
                    taxa_falha,
                    status,
                    mensagem,
                    worker_hostname,
                ),
            )

            cur.execute(
                "DELETE FROM auditoria.coletas_historico WHERE flow_run_id = %s;",
                (flow_run_id,),
            )
            cur.executemany(
                """
                INSERT INTO auditoria.coletas_historico (
                    flow_run_id, data_referencia, municipio, uf, latitude, longitude,
                    chuva_acumulada_30d_mm, chuva_prevista_7d_mm, temp_open_meteo_c,
                    temp_openweathermap_c, diferenca_temp_c, status, erro, worker_hostname
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                """,
                [
                    (
                        flow_run_id,
                        data_referencia,
                        item["municipio"],
                        item["uf"],
                        item["latitude"],
                        item["longitude"],
                        item.get("chuva_acumulada_30d_mm"),
                        item.get("chuva_prevista_7d_mm"),
                        item.get("temp_open_meteo_c"),
                        item.get("temp_openweathermap_c"),
                        item.get("diferenca_temp_c"),
                        item["status"],
                        item.get("erro"),
                        item.get("worker_hostname", worker_hostname),
                    )
                    for item in results
                ],
            )

            if save_canonical_daily:
                cur.execute(
                    "DELETE FROM auditoria.coletas_municipios WHERE data_referencia = %s;",
                    (data_referencia,),
                )
                cur.executemany(
                    """
                    INSERT INTO auditoria.coletas_municipios (
                        data_referencia, municipio, uf, latitude, longitude,
                        chuva_acumulada_30d_mm, chuva_prevista_7d_mm, temp_open_meteo_c,
                        temp_openweathermap_c, diferenca_temp_c, status, erro,
                        flow_run_id, worker_hostname
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                    """,
                    [
                        (
                            data_referencia,
                            item["municipio"],
                            item["uf"],
                            item["latitude"],
                            item["longitude"],
                            item.get("chuva_acumulada_30d_mm"),
                            item.get("chuva_prevista_7d_mm"),
                            item.get("temp_open_meteo_c"),
                            item.get("temp_openweathermap_c"),
                            item.get("diferenca_temp_c"),
                            item["status"],
                            item.get("erro"),
                            flow_run_id,
                            item.get("worker_hostname", worker_hostname),
                        )
                        for item in results
                    ],
                )
        conn.commit()


def load_daily_collection(
    data_referencia: date,
    db_url: str = CALANGO_DB_URL,
) -> dict[tuple[str, str], dict[str, Any]]:
    """Carrega o snapshot diário de coleta por município a partir do PostgreSQL."""
    with psycopg.connect(db_url, row_factory=dict_row) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT data_referencia, municipio, uf, latitude, longitude,
                       chuva_acumulada_30d_mm, chuva_prevista_7d_mm,
                       temp_open_meteo_c, temp_openweathermap_c,
                       diferenca_temp_c, status, erro, flow_run_id, worker_hostname, coletado_em
                FROM auditoria.coletas_municipios
                WHERE data_referencia = %s
                ORDER BY municipio, uf;
                """,
                (data_referencia,),
            )
            rows = cur.fetchall()

    return {(row["municipio"].strip(), row["uf"].strip().upper()): dict(row) for row in rows}


def save_policy_decisions(
    *,
    data_referencia: date,
    flow_run_id: str,
    worker_hostname: str,
    decisions: Sequence[PolicyDecision],
    db_url: str = CALANGO_DB_URL,
) -> None:
    """Persiste de forma idempotente as decisões diárias de cada apólice para auditoria."""
    with psycopg.connect(db_url) as conn:
        ensure_audit_tables(conn)
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM auditoria.decisoes_apolices WHERE data_referencia = %s;",
                (data_referencia,),
            )
            cur.executemany(
                """
                INSERT INTO auditoria.decisoes_apolices (
                    data_referencia, apolice, municipio, uf, cultura, limite_chuva_mm,
                    valor_segurado, fator, chuva_acumulada_30d_mm, chuva_prevista_7d_mm,
                    temp_open_meteo_c, temp_openweathermap_c, diferenca_temp_c,
                    status_coleta, decisao, valor_indenizacao, motivo,
                    flow_run_id, worker_hostname
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
                """,
                [
                    (
                        data_referencia,
                        d.apolice,
                        d.municipio,
                        d.uf,
                        d.cultura,
                        d.limite_chuva_mm,
                        d.valor_segurado,
                        d.fator,
                        d.chuva_acumulada_30d_mm,
                        d.chuva_prevista_7d_mm,
                        d.temp_open_meteo_c,
                        d.temp_openweathermap_c,
                        d.diferenca_temp_c,
                        d.status_coleta,
                        d.decisao,
                        d.valor_indenizacao,
                        d.motivo,
                        flow_run_id,
                        worker_hostname,
                    )
                    for d in decisions
                ],
            )
        conn.commit()
