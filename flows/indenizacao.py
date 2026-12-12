"""Pipeline de cálculo de indenizações, alertas e conferência manual da Calango Agro."""
from __future__ import annotations

import socket
import uuid
from datetime import date, datetime
from decimal import Decimal
from typing import Any
from zoneinfo import ZoneInfo

from prefect import flow, get_run_logger, task
from prefect.artifacts import create_markdown_artifact
from prefect.runtime import flow_run
from prefect.variables import Variable

from flows.audit_store import load_daily_collection, save_policy_decisions
from flows.business_rules import Policy, PolicyDecision, evaluate_policy, load_portfolio
from flows.config import (
    CARTEIRA_PATH,
    INDENIZACAO_FLOW_NAME,
    TIMEZONE,
    ULTIMA_DATA_VARIABLE,
)


def _resolve_reference_date(data_referencia: str | None) -> date:
    if data_referencia and data_referencia.strip() and data_referencia.strip().lower() != "none":
        return date.fromisoformat(data_referencia.strip())

    ultima = Variable.get(ULTIMA_DATA_VARIABLE, default=None)
    if ultima and str(ultima).strip():
        return date.fromisoformat(str(ultima).strip())

    return datetime.now(ZoneInfo(TIMEZONE)).date()


@task(name="carregar-carteira-e-coleta")
def carregar_dados_task(
    data_ref_iso: str,
    carteira_path: str,
) -> tuple[list[Policy], dict[tuple[str, str], dict[str, Any]]]:
    """Lê a carteira e o resultado diário gravado no PostgreSQL para a data de referência."""
    logger = get_run_logger()
    data_ref = date.fromisoformat(data_ref_iso)
    policies = load_portfolio(carteira_path)
    collection = load_daily_collection(data_ref)
    if not collection:
        raise RuntimeError(
            f"Nenhum dado de coleta encontrado no PostgreSQL para {data_ref_iso}."
        )
    logger.info(
        "Dados carregados para %s: %d apólices e %d municípios coletados.",
        data_ref_iso,
        len(policies),
        len(collection),
    )
    return policies, collection


@task(name="avaliar-apolices-carteira")
def avaliar_apolices_task(
    policies: list[Policy],
    collection: dict[tuple[str, str], dict[str, Any]],
) -> list[PolicyDecision]:
    """Aplica as regras paramétricas em todas as apólices da carteira."""
    decisions: list[PolicyDecision] = []
    for policy in policies:
        reading = collection.get((policy.municipio, policy.uf))
        decisions.append(evaluate_policy(policy, reading))
    return decisions


@task(name="gravar-decisoes-auditoria")
def gravar_decisoes_task(
    data_ref_iso: str,
    run_id: str,
    hostname: str,
    decisions: list[PolicyDecision],
) -> None:
    """Salva as decisões de todas as apólices no banco de auditoria."""
    save_policy_decisions(
        data_referencia=date.fromisoformat(data_ref_iso),
        flow_run_id=run_id,
        worker_hostname=hostname,
        decisions=decisions,
    )


@task(name="publicar-relatorio-e-logs")
def publicar_relatorio_task(
    data_ref_iso: str,
    run_id: str,
    hostname: str,
    decisions: list[PolicyDecision],
) -> dict[str, Any]:
    """Registra indenizações, alertas e conferência manual nos logs e cria Artifact."""
    logger = get_run_logger()

    indenizacoes = [d for d in decisions if d.decisao == "indenizacao"]
    alertas = [d for d in decisions if d.decisao == "alerta"]
    manuais = [d for d in decisions if d.decisao == "conferencia_manual"]
    normais = [d for d in decisions if d.decisao == "normal"]
    total_pago = sum((d.valor_indenizacao for d in indenizacoes), Decimal("0.00"))

    logger.info(
        "Resumo Indenização %s (worker=%s): total=%d | indenizações=%d (R$ %s) | "
        "alertas=%d | conferência_manual=%d | normais=%d",
        data_ref_iso,
        hostname,
        len(decisions),
        len(indenizacoes),
        f"{total_pago:,.2f}",
        len(alertas),
        len(manuais),
        len(normais),
    )

    if indenizacoes:
        for d in indenizacoes:
            logger.info(
                "INDENIZAÇÃO | %s | %s/%s (%s) | acumulado=%.1f mm < limite=%.1f mm | valor=R$ %s",
                d.apolice,
                d.municipio,
                d.uf,
                d.cultura,
                d.chuva_acumulada_30d_mm or 0.0,
                d.limite_chuva_mm,
                f"{d.valor_indenizacao:,.2f}",
            )
    else:
        logger.info("INDENIZAÇÃO | Nenhuma apólice elegível para indenização em %s.", data_ref_iso)

    if alertas:
        for d in alertas:
            logger.warning(
                "ALERTA | %s | %s/%s (%s) | acumulado=%.1f mm (limite %.1f mm) | prev_7d=%.1f mm",
                d.apolice,
                d.municipio,
                d.uf,
                d.cultura,
                d.chuva_acumulada_30d_mm or 0.0,
                d.limite_chuva_mm,
                d.chuva_prevista_7d_mm or 0.0,
            )
    else:
        logger.info("ALERTA | Nenhuma apólice em alerta para %s.", data_ref_iso)

    if manuais:
        for d in manuais:
            logger.warning(
                "CONFERÊNCIA MANUAL | %s | %s/%s (%s) | %s",
                d.apolice,
                d.municipio,
                d.uf,
                d.cultura,
                d.motivo,
            )
    else:
        logger.info("CONFERÊNCIA MANUAL | Nenhuma apólice encaminhada para revisão manual em %s.", data_ref_iso)

    linhas_md = [
        f"# Indenizações e Alertas Calango Agro — {data_ref_iso}",
        f"- **Worker:** `{hostname}` | **Run ID:** `{run_id}`",
        f"- **Indenizações:** {len(indenizacoes)} (Total: **R$ {total_pago:,.2f}**)",
        f"- **Alertas:** {len(alertas)} | **Conferência Manual:** {len(manuais)} | **Normais:** {len(normais)}",
        "",
        "## Decisões Relevantes (Indenizações, Alertas e Conferência Manual)",
        "| Apólice | Município/UF | Cultura | Decisão | Acumulado 30d | Limite | Prev 7d | Valor Indenização (R$) |",
        "| :--- | :--- | :--- | :---: | ---: | ---: | ---: | ---: |",
    ]
    relevantes = indenizacoes + alertas + manuais
    if relevantes:
        for d in relevantes:
            c30 = f"{d.chuva_acumulada_30d_mm:.1f} mm" if d.chuva_acumulada_30d_mm is not None else "-"
            p7 = f"{d.chuva_prevista_7d_mm:.1f} mm" if d.chuva_prevista_7d_mm is not None else "-"
            linhas_md.append(
                f"| {d.apolice} | {d.municipio}/{d.uf} | {d.cultura} | {d.decisao} | "
                f"{c30} | {d.limite_chuva_mm:.1f} mm | {p7} | {d.valor_indenizacao:,.2f} |"
            )
    else:
        linhas_md.append("| - | - | - | sem ocorrências | - | - | - | 0.00 |")

    create_markdown_artifact(
        key="calango-indenizacao-diaria",
        markdown="\n".join(linhas_md),
        description=f"Resumo de indenizações e alertas para {data_ref_iso}",
    )

    return {
        "data_referencia": data_ref_iso,
        "total_apolices": len(decisions),
        "indenizacoes": len(indenizacoes),
        "valor_total_indenizacoes": float(total_pago),
        "alertas": len(alertas),
        "conferencia_manual": len(manuais),
        "normais": len(normais),
    }


@flow(name=INDENIZACAO_FLOW_NAME, log_prints=True)
def calculo_indenizacao(
    data_referencia: str = "",
    carteira_path: str = str(CARTEIRA_PATH),
) -> dict[str, Any]:
    """Calcula indenizações, alertas e conferência manual com base nos dados coletados."""
    logger = get_run_logger()
    hostname = socket.gethostname()
    run_id = str(flow_run.id or uuid.uuid4())
    data_ref = _resolve_reference_date(data_referencia)
    data_ref_iso = data_ref.isoformat()

    logger.info(
        "Iniciando cálculo de indenizações | data_referencia=%s | flow_run_id=%s | worker=%s",
        data_ref_iso,
        run_id,
        hostname,
    )

    policies, collection = carregar_dados_task(data_ref_iso, carteira_path)
    decisions = avaliar_apolices_task(policies, collection)
    gravar_decisoes_task(data_ref_iso, run_id, hostname, decisions)
    resumo = publicar_relatorio_task(data_ref_iso, run_id, hostname, decisions)
    return resumo


if __name__ == "__main__":
    calculo_indenizacao()
