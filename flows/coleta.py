"""Pipeline de coleta climática paralela por município (Open-Meteo + OpenWeatherMap)."""
from __future__ import annotations

import socket
import uuid
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

from prefect import flow, get_run_logger, task, unmapped
from prefect.artifacts import create_markdown_artifact
from prefect.blocks.system import Secret
from prefect.runtime import flow_run
from prefect.task_runners import ThreadPoolTaskRunner
from prefect.variables import Variable

from flows.audit_store import record_collection_attempt
from flows.business_rules import (
    MunicipalityTarget,
    classify_temperature_divergence,
    load_portfolio,
    unique_municipalities,
)
from flows.config import (
    CARTEIRA_PATH,
    COLETA_FLOW_NAME,
    MAX_FAILURE_RATIO,
    SECRET_BLOCK_NAME,
    TEMP_DIFF_THRESHOLD_C,
    TIMEZONE,
    ULTIMA_DATA_VARIABLE,
)
from flows.weather_clients import (
    WeatherClientError,
    fetch_open_meteo,
    fetch_openweathermap_temperature,
    sanitize_secret,
)


@task(name="carregar-municipios-unicos")
def carregar_municipios_task(carteira_path: str) -> list[MunicipalityTarget]:
    """Lê a carteira e deduplica os municípios para consultar cada um uma única vez."""
    logger = get_run_logger()
    policies = load_portfolio(carteira_path)
    targets = unique_municipalities(policies)
    logger.info(
        "Carteira carregada: %d apólices em %d municípios únicos.",
        len(policies),
        len(targets),
    )
    return targets


@task(
    name="capturar-municipio",
    retries=2,
    retry_delay_seconds=5,
    task_run_name="capturar-{target.municipio}-{target.uf}",
)
def capturar_municipio_task(
    target: MunicipalityTarget,
    secret_block_name: str,
) -> dict[str, Any]:
    """Captura Open-Meteo e OpenWeatherMap para um município e verifica divergência térmica."""
    logger = get_run_logger()
    hostname = socket.gethostname()

    try:
        secret_block = Secret.load(secret_block_name)
        api_key = str(secret_block.get())
    except Exception as exc:
        raise WeatherClientError(
            f"Falha ao carregar Secret Block '{secret_block_name}' "
            f"({type(exc).__name__}) para {target.municipio}/{target.uf}."
        ) from None

    open_meteo = fetch_open_meteo(
        latitude=target.latitude,
        longitude=target.longitude,
        municipio=target.municipio,
        uf=target.uf,
    )
    temp_owm = fetch_openweathermap_temperature(
        latitude=target.latitude,
        longitude=target.longitude,
        municipio=target.municipio,
        uf=target.uf,
        api_key=api_key,
    )

    diff_c, status = classify_temperature_divergence(
        open_meteo.temp_open_meteo_c,
        temp_owm,
        threshold_c=TEMP_DIFF_THRESHOLD_C,
    )

    if status == "suspeito":
        logger.warning(
            "MUNICÍPIO SUSPEITO: %s/%s | Open-Meteo=%.2f °C | OpenWeatherMap=%.2f °C | "
            "diferença=%.2f °C (> %.1f °C)",
            target.municipio,
            target.uf,
            open_meteo.temp_open_meteo_c,
            temp_owm,
            diff_c,
            TEMP_DIFF_THRESHOLD_C,
        )
    else:
        logger.info(
            "Coleta OK: %s/%s | chuva_30d=%.1f mm | prev_7d=%.1f mm | OM=%.1f °C | OWM=%.1f °C",
            target.municipio,
            target.uf,
            open_meteo.chuva_acumulada_30d_mm,
            open_meteo.chuva_prevista_7d_mm,
            open_meteo.temp_open_meteo_c,
            temp_owm,
        )

    return {
        "municipio": target.municipio,
        "uf": target.uf,
        "latitude": target.latitude,
        "longitude": target.longitude,
        "chuva_acumulada_30d_mm": open_meteo.chuva_acumulada_30d_mm,
        "chuva_prevista_7d_mm": open_meteo.chuva_prevista_7d_mm,
        "temp_open_meteo_c": open_meteo.temp_open_meteo_c,
        "temp_openweathermap_c": temp_owm,
        "diferenca_temp_c": diff_c,
        "status": status,
        "erro": None,
        "worker_hostname": hostname,
    }


@flow(
    name=COLETA_FLOW_NAME,
    task_runner=ThreadPoolTaskRunner(max_workers=20),
    log_prints=True,
)
def coleta_clima(
    data_referencia: str | None = None,
    carteira_path: str = str(CARTEIRA_PATH),
    secret_block_name: str = SECRET_BLOCK_NAME,
) -> dict[str, Any]:
    """Orquestra a coleta climática paralela dos municípios e grava o resultado diário de auditoria."""
    logger = get_run_logger()
    hostname = socket.gethostname()
    run_id = str(flow_run.id or uuid.uuid4())
    data_ref = (
        date.fromisoformat(data_referencia.strip())
        if data_referencia and data_referencia.strip().lower() != "none"
        else datetime.now(ZoneInfo(TIMEZONE)).date()
    )

    logger.info(
        "Iniciando coleta climática | data_referencia=%s | flow_run_id=%s | worker=%s",
        data_ref.isoformat(),
        run_id,
        hostname,
    )

    targets = carregar_municipios_task(carteira_path)
    states = capturar_municipio_task.map(
        targets,
        unmapped(secret_block_name),
        return_state=True,
    )

    resultados: list[dict[str, Any]] = []
    suspeitos: list[dict[str, Any]] = []
    falhas: list[dict[str, Any]] = []

    for target, state in zip(targets, states):
        if state.is_completed():
            item = state.result()
            resultados.append(item)
            if item["status"] == "suspeito":
                suspeitos.append(item)
        else:
            exc = state.result(raise_on_failure=False)
            safe_err = sanitize_secret(str(exc) if exc else state.message or "Erro desconhecido")
            logger.error("FALHA na captura de %s/%s: %s", target.municipio, target.uf, safe_err)
            falha_item = {
                "municipio": target.municipio,
                "uf": target.uf,
                "latitude": target.latitude,
                "longitude": target.longitude,
                "chuva_acumulada_30d_mm": None,
                "chuva_prevista_7d_mm": None,
                "temp_open_meteo_c": None,
                "temp_openweathermap_c": None,
                "diferenca_temp_c": None,
                "status": "falha",
                "erro": safe_err,
                "worker_hostname": hostname,
            }
            resultados.append(falha_item)
            falhas.append(falha_item)

    total = len(targets)
    total_falhas = len(falhas)
    total_suspeitos = len(suspeitos)
    total_ok = total - total_falhas - total_suspeitos
    taxa_falha = total_falhas / total if total else 1.0
    excedeu_limite = taxa_falha > MAX_FAILURE_RATIO

    resumo_msg = (
        f"Coleta {data_ref.isoformat()}: total={total}, ok={total_ok}, "
        f"suspeitos={total_suspeitos}, falhas={total_falhas} ({taxa_falha:.1%})."
    )
    if suspeitos:
        nomes_susp = ", ".join(f"{s['municipio']}/{s['uf']}" for s in suspeitos)
        logger.warning("Resumo municípios SUSPEITOS (%d): %s", total_suspeitos, nomes_susp)
    if falhas:
        nomes_falha = ", ".join(f"{f['municipio']}/{f['uf']}" for f in falhas)
        logger.error("Resumo municípios com FALHA (%d): %s", total_falhas, nomes_falha)

    record_collection_attempt(
        flow_run_id=run_id,
        data_referencia=data_ref,
        results=resultados,
        total_ok=total_ok,
        total_suspeitos=total_suspeitos,
        total_falhas=total_falhas,
        taxa_falha=taxa_falha,
        status="falha" if excedeu_limite else "concluida",
        mensagem=resumo_msg,
        worker_hostname=hostname,
        save_canonical_daily=not excedeu_limite,
    )

    linhas_md = [
        f"# Coleta Climática Calango Agro — {data_ref.isoformat()}",
        f"- **Worker:** `{hostname}` | **Run ID:** `{run_id}`",
        f"- **Total de municípios:** {total} | **OK:** {total_ok} | **Suspeitos:** {total_suspeitos} | **Falhas:** {total_falhas} ({taxa_falha:.1%})",
        "",
        "| Município | UF | Chuva 30d (mm) | Prev 7d (mm) | Open-Meteo (°C) | OpenWeatherMap (°C) | Dif (°C) | Status |",
        "| :--- | :---: | ---: | ---: | ---: | ---: | ---: | :---: |",
    ]
    for r in resultados:
        c30 = f"{r['chuva_acumulada_30d_mm']:.1f}" if r["chuva_acumulada_30d_mm"] is not None else "-"
        p7 = f"{r['chuva_prevista_7d_mm']:.1f}" if r["chuva_prevista_7d_mm"] is not None else "-"
        tom = f"{r['temp_open_meteo_c']:.1f}" if r["temp_open_meteo_c"] is not None else "-"
        towm = f"{r['temp_openweathermap_c']:.1f}" if r["temp_openweathermap_c"] is not None else "-"
        dif = f"{r['diferenca_temp_c']:.2f}" if r["diferenca_temp_c"] is not None else "-"
        linhas_md.append(
            f"| {r['municipio']} | {r['uf']} | {c30} | {p7} | {tom} | {towm} | {dif} | {r['status']} |"
        )

    create_markdown_artifact(
        key="calango-coleta-diaria",
        markdown="\n".join(linhas_md),
        description=resumo_msg,
    )

    if excedeu_limite:
        raise RuntimeError(
            f"Coleta encerrada com falha: {total_falhas}/{total} municípios ({taxa_falha:.1%}) "
            f"falharam, acima do limite de {MAX_FAILURE_RATIO:.0%}."
        )

    # Trafega apenas dado pequeno (data_referencia, 10 caracteres, muito abaixo de 5.000)
    Variable.set(ULTIMA_DATA_VARIABLE, data_ref.isoformat(), overwrite=True)
    logger.info("Coleta concluída com sucesso: %s", resumo_msg)

    return {
        "data_referencia": data_ref.isoformat(),
        "total_municipios": total,
        "ok": total_ok,
        "suspeitos": total_suspeitos,
        "falhas": total_falhas,
    }


if __name__ == "__main__":
    coleta_clima()
