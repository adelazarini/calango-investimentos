"""Clientes HTTP das APIs climáticas (Open-Meteo e OpenWeatherMap) com proteção de credenciais."""
from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any
from zoneinfo import ZoneInfo

import requests

from flows.config import (
    OPEN_METEO_FORECAST_DAYS,
    OPEN_METEO_PAST_DAYS,
    REQUEST_TIMEOUT_SECONDS,
    TIMEZONE,
)

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
OPENWEATHERMAP_URL = "https://api.openweathermap.org/data/2.5/weather"
_APPID_PATTERN = re.compile(r"(appid=)[^&\s\"']+", re.IGNORECASE)


class WeatherClientError(RuntimeError):
    """Erro seguro de integração climática, sem expor URLs ou chaves de API."""


@dataclass(frozen=True)
class OpenMeteoReading:
    """Dados extraídos do Open-Meteo para um município."""

    chuva_acumulada_30d_mm: float
    chuva_prevista_7d_mm: float
    temp_open_meteo_c: float


def sanitize_secret(message: str, secret: str | None = None) -> str:
    """Remove qualquer parâmetro appid ou valor literal do segredo de mensagens de erro."""
    cleaned = _APPID_PATTERN.sub(r"\1***", message)
    if secret:
        cleaned = cleaned.replace(secret, "***")
    return cleaned


def parse_open_meteo_payload(
    payload: dict[str, Any],
    reference_today: date | None = None,
    past_days: int = OPEN_METEO_PAST_DAYS,
    forecast_days: int = OPEN_METEO_FORECAST_DAYS,
) -> OpenMeteoReading:
    """Extrai temperatura atual, soma dos 30 dias anteriores e previsão dos próximos 7 dias."""
    today = reference_today or datetime.now(ZoneInfo(TIMEZONE)).date()
    past_start = today - timedelta(days=past_days)
    past_end = today - timedelta(days=1)
    forecast_end = today + timedelta(days=forecast_days - 1)

    current = payload.get("current") or {}
    if current.get("temperature_2m") is None:
        raise WeatherClientError("Resposta do Open-Meteo sem current.temperature_2m.")
    temp_c = float(current["temperature_2m"])

    daily = payload.get("daily") or {}
    times = daily.get("time") or []
    precips = daily.get("precipitation_sum") or []
    if len(times) != len(precips) or not times:
        raise WeatherClientError("Resposta do Open-Meteo com série diária inválida.")

    past_values: list[float] = []
    forecast_values: list[float] = []
    for day_str, precip in zip(times, precips):
        day = date.fromisoformat(day_str)
        if past_start <= day <= past_end:
            if precip is None:
                raise WeatherClientError(
                    f"Open-Meteo retornou precipitação nula para o dia histórico {day_str}."
                )
            past_values.append(float(precip))
        elif today <= day <= forecast_end:
            if precip is None:
                raise WeatherClientError(
                    f"Open-Meteo retornou precipitação nula para o dia previsto {day_str}."
                )
            forecast_values.append(float(precip))

    if len(past_values) != past_days:
        raise WeatherClientError(
            f"Open-Meteo retornou {len(past_values)} dias históricos (esperado {past_days})."
        )
    if len(forecast_values) != forecast_days:
        raise WeatherClientError(
            f"Open-Meteo retornou {len(forecast_values)} dias previstos (esperado {forecast_days})."
        )

    return OpenMeteoReading(
        chuva_acumulada_30d_mm=round(sum(past_values), 2),
        chuva_prevista_7d_mm=round(sum(forecast_values), 2),
        temp_open_meteo_c=round(temp_c, 2),
    )


def fetch_open_meteo(
    latitude: float,
    longitude: float,
    municipio: str,
    uf: str,
    session: requests.Session | None = None,
    timeout: int = REQUEST_TIMEOUT_SECONDS,
    reference_today: date | None = None,
) -> OpenMeteoReading:
    """Consulta a API Open-Meteo para um município."""
    client = session or requests
    params = {
        "latitude": latitude,
        "longitude": longitude,
        "past_days": OPEN_METEO_PAST_DAYS,
        "forecast_days": OPEN_METEO_FORECAST_DAYS,
        "daily": "precipitation_sum",
        "current": "temperature_2m",
        "timezone": TIMEZONE,
    }
    try:
        response = client.get(OPEN_METEO_URL, params=params, timeout=timeout)
    except requests.RequestException as exc:
        raise WeatherClientError(
            f"Erro de comunicação com Open-Meteo ({type(exc).__name__}) em {municipio}/{uf}."
        ) from None

    if response.status_code != 200:
        raise WeatherClientError(
            f"Open-Meteo retornou HTTP {response.status_code} para {municipio}/{uf}."
        ) from None

    try:
        payload = response.json()
    except ValueError:
        raise WeatherClientError(
            f"Resposta JSON inválida do Open-Meteo para {municipio}/{uf}."
        ) from None

    return parse_open_meteo_payload(payload, reference_today=reference_today)


def fetch_openweathermap_temperature(
    latitude: float,
    longitude: float,
    municipio: str,
    uf: str,
    api_key: str,
    session: requests.Session | None = None,
    timeout: int = REQUEST_TIMEOUT_SECONDS,
) -> float:
    """Consulta a temperatura atual no OpenWeatherMap sem jamais expor a URL ou a API key."""
    if not api_key or not api_key.strip():
        raise WeatherClientError(
            f"Chave do OpenWeatherMap vazia ao consultar {municipio}/{uf}."
        )

    clean_key = api_key.strip()
    client = session or requests
    params = {
        "lat": latitude,
        "lon": longitude,
        "appid": clean_key,
        "units": "metric",
    }

    try:
        response = client.get(OPENWEATHERMAP_URL, params=params, timeout=timeout)
    except requests.RequestException as exc:
        # `from None` evita que tracebacks encadeados carreguem PreparedRequest.url com appid=...
        raise WeatherClientError(
            f"Erro de comunicação com OpenWeatherMap ({type(exc).__name__}) em {municipio}/{uf}."
        ) from None

    # Tratamento manual de status HTTP: raise_for_status() incluiria a URL com a chave.
    if response.status_code != 200:
        raise WeatherClientError(
            f"OpenWeatherMap retornou HTTP {response.status_code} para {municipio}/{uf}."
        ) from None

    try:
        payload = response.json()
        temp = payload["main"]["temp"]
        if temp is None:
            raise KeyError("temp")
        return round(float(temp), 2)
    except (ValueError, KeyError, TypeError):
        raise WeatherClientError(
            f"Resposta inválida do OpenWeatherMap para {municipio}/{uf}."
        ) from None
