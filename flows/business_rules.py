"""Regras de negócio e leitura da carteira de apólices da Calango Agro."""
from __future__ import annotations

import csv
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path
from typing import Any, Mapping, Sequence

from flows.config import (
    ALERT_FORECAST_MIN_MM,
    ALERT_RAIN_RATIO,
    TEMP_DIFF_THRESHOLD_C,
)


@dataclass(frozen=True)
class Policy:
    """Representa uma apólice da carteira de seguro paramétrico."""

    apolice: str
    municipio: str
    uf: str
    latitude: float
    longitude: float
    cultura: str
    limite_chuva_mm: float
    valor_segurado: Decimal
    fator: Decimal


@dataclass(frozen=True)
class MunicipalityTarget:
    """Município único a ser consultado nas APIs climáticas."""

    municipio: str
    uf: str
    latitude: float
    longitude: float


@dataclass(frozen=True)
class PolicyDecision:
    """Decisão calculada para uma apólice em uma data de referência."""

    apolice: str
    municipio: str
    uf: str
    cultura: str
    limite_chuva_mm: float
    valor_segurado: Decimal
    fator: float
    chuva_acumulada_30d_mm: float | None
    chuva_prevista_7d_mm: float | None
    temp_open_meteo_c: float | None
    temp_openweathermap_c: float | None
    diferenca_temp_c: float | None
    status_coleta: str
    decisao: str
    valor_indenizacao: Decimal
    motivo: str


def load_portfolio(csv_path: Path | str) -> list[Policy]:
    """Carrega a carteira de apólices a partir do CSV informado."""
    path = Path(csv_path)
    if not path.exists():
        raise FileNotFoundError(f"Arquivo de carteira não encontrado: {path}")

    policies: list[Policy] = []
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        for row in reader:
            policies.append(
                Policy(
                    apolice=row["apolice"].strip(),
                    municipio=row["municipio"].strip(),
                    uf=row["uf"].strip().upper(),
                    latitude=float(row["latitude"]),
                    longitude=float(row["longitude"]),
                    cultura=row["cultura"].strip(),
                    limite_chuva_mm=float(row["limite_chuva_mm"]),
                    valor_segurado=Decimal(row["valor_segurado"].strip()),
                    fator=Decimal(row["fator"].strip()),
                )
            )
    if not policies:
        raise ValueError(f"A carteira em {path} não possui apólices.")
    return policies


def unique_municipalities(policies: Sequence[Policy]) -> list[MunicipalityTarget]:
    """Deduplica municípios da carteira para consultar cada um apenas uma vez."""
    seen: dict[tuple[str, str], MunicipalityTarget] = {}
    for policy in policies:
        key = (policy.municipio, policy.uf)
        if key not in seen:
            seen[key] = MunicipalityTarget(
                municipio=policy.municipio,
                uf=policy.uf,
                latitude=policy.latitude,
                longitude=policy.longitude,
            )
    return list(seen.values())


def classify_temperature_divergence(
    temp_open_meteo_c: float,
    temp_openweathermap_c: float,
    threshold_c: float = TEMP_DIFF_THRESHOLD_C,
) -> tuple[float, str]:
    """Compara as temperaturas das duas fontes e classifica divergência > threshold."""
    diff = round(abs(float(temp_open_meteo_c) - float(temp_openweathermap_c)), 4)
    status = "suspeito" if diff > threshold_c else "ok"
    return diff, status


def evaluate_policy(
    policy: Policy,
    reading: Mapping[str, Any] | None,
    alert_rain_ratio: float = ALERT_RAIN_RATIO,
    alert_forecast_min_mm: float = ALERT_FORECAST_MIN_MM,
) -> PolicyDecision:
    """Aplica as regras de indenização, alerta e conferência manual a uma apólice."""
    if reading is None:
        return PolicyDecision(
            apolice=policy.apolice,
            municipio=policy.municipio,
            uf=policy.uf,
            cultura=policy.cultura,
            limite_chuva_mm=policy.limite_chuva_mm,
            valor_segurado=policy.valor_segurado,
            fator=float(policy.fator),
            chuva_acumulada_30d_mm=None,
            chuva_prevista_7d_mm=None,
            temp_open_meteo_c=None,
            temp_openweathermap_c=None,
            diferenca_temp_c=None,
            status_coleta="falha",
            decisao="conferencia_manual",
            valor_indenizacao=Decimal("0.00"),
            motivo="Dados de coleta ausentes para o município; encaminhada para conferência manual.",
        )

    status_coleta = str(reading.get("status", "falha"))
    acumulado = reading.get("chuva_acumulada_30d_mm")
    previsto_7d = reading.get("chuva_prevista_7d_mm")
    temp_om = reading.get("temp_open_meteo_c")
    temp_owm = reading.get("temp_openweathermap_c")
    diff_temp = reading.get("diferenca_temp_c")

    if status_coleta in ("falha", "suspeito") or acumulado is None or previsto_7d is None:
        if status_coleta == "suspeito":
            motivo = (
                f"Município suspeito (divergência de {float(diff_temp or 0):.2f} °C > 3,00 °C "
                "entre fontes); encaminhada para conferência manual sem indenização ou alerta."
            )
        elif status_coleta == "falha":
            erro = reading.get("erro") or "falha na captura climática"
            motivo = (
                f"Falha na coleta do município ({erro}); "
                "encaminhada para conferência manual sem indenização ou alerta."
            )
        else:
            motivo = (
                "Dados meteorológicos incompletos; "
                "encaminhada para conferência manual sem indenização ou alerta."
            )

        return PolicyDecision(
            apolice=policy.apolice,
            municipio=policy.municipio,
            uf=policy.uf,
            cultura=policy.cultura,
            limite_chuva_mm=policy.limite_chuva_mm,
            valor_segurado=policy.valor_segurado,
            fator=float(policy.fator),
            chuva_acumulada_30d_mm=float(acumulado) if acumulado is not None else None,
            chuva_prevista_7d_mm=float(previsto_7d) if previsto_7d is not None else None,
            temp_open_meteo_c=float(temp_om) if temp_om is not None else None,
            temp_openweathermap_c=float(temp_owm) if temp_owm is not None else None,
            diferenca_temp_c=float(diff_temp) if diff_temp is not None else None,
            status_coleta=status_coleta,
            decisao="conferencia_manual",
            valor_indenizacao=Decimal("0.00"),
            motivo=motivo,
        )

    acumulado_f = float(acumulado)
    previsto_7d_f = float(previsto_7d)
    limite = float(policy.limite_chuva_mm)
    teto_alerta = round(limite * alert_rain_ratio, 6)

    if acumulado_f < limite:
        valor_ind = (policy.valor_segurado * policy.fator).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        decisao = "indenizacao"
        motivo = (
            f"Gatilho atingido: chuva acumulada 30d ({acumulado_f:.1f} mm) "
            f"< limite ({limite:.1f} mm). Indenização: R$ {valor_ind:,.2f}."
        )
    elif limite <= acumulado_f <= teto_alerta and previsto_7d_f < alert_forecast_min_mm:
        valor_ind = Decimal("0.00")
        decisao = "alerta"
        motivo = (
            f"Alerta de estiagem: acumulado 30d ({acumulado_f:.1f} mm) entre "
            f"{limite:.1f} mm e {teto_alerta:.1f} mm com previsão 7d de {previsto_7d_f:.1f} mm (< 5,0 mm)."
        )
    else:
        valor_ind = Decimal("0.00")
        decisao = "normal"
        motivo = (
            f"Sem ocorrência: acumulado 30d ({acumulado_f:.1f} mm), "
            f"limite ({limite:.1f} mm), previsão 7d ({previsto_7d_f:.1f} mm)."
        )

    return PolicyDecision(
        apolice=policy.apolice,
        municipio=policy.municipio,
        uf=policy.uf,
        cultura=policy.cultura,
        limite_chuva_mm=limite,
        valor_segurado=policy.valor_segurado,
        fator=float(policy.fator),
        chuva_acumulada_30d_mm=acumulado_f,
        chuva_prevista_7d_mm=previsto_7d_f,
        temp_open_meteo_c=float(temp_om) if temp_om is not None else None,
        temp_openweathermap_c=float(temp_owm) if temp_owm is not None else None,
        diferenca_temp_c=float(diff_temp) if diff_temp is not None else None,
        status_coleta=status_coleta,
        decisao=decisao,
        valor_indenizacao=valor_ind,
        motivo=motivo,
    )
