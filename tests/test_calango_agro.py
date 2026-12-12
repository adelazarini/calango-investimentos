"""Testes unitários das regras de negócio, carteira e clientes climáticos."""
from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pytest
import requests
from prefect.testing.utilities import prefect_test_harness

import flows.coleta as coleta_mod
import flows.indenizacao as indenizacao_mod
from flows.business_rules import (
    Policy,
    classify_temperature_divergence,
    evaluate_policy,
    load_portfolio,
    unique_municipalities,
)
from flows.weather_clients import (
    OpenMeteoReading,
    WeatherClientError,
    fetch_openweathermap_temperature,
    parse_open_meteo_payload,
    sanitize_secret,
)

ROOT_DIR = Path(__file__).resolve().parent.parent


def _sample_policy(**overrides) -> Policy:
    base = dict(
        apolice="AGR-TEST",
        municipio="Uberlândia",
        uf="MG",
        latitude=-18.9186,
        longitude=-48.2772,
        cultura="soja",
        limite_chuva_mm=150.0,
        valor_segurado=Decimal("100000"),
        fator=Decimal("0.4"),
    )
    base.update(overrides)
    return Policy(**base)


def test_portfolio_deduplication():
    policies = load_portfolio(ROOT_DIR / "carteira.csv")
    targets = unique_municipalities(policies)
    assert len(policies) == 40
    assert len(targets) == 20
    assert len({(t.municipio, t.uf) for t in targets}) == 20


def test_parse_open_meteo_30_past_days_and_7_forecast_days():
    today = date(2026, 12, 12)
    times = [(today - timedelta(days=30 - i)).isoformat() for i in range(37)]
    # 30 dias anteriores = 2.0 mm/dia -> 60.0 mm; 7 dias (hoje..+6) = 1.0 mm/dia -> 7.0 mm
    precips = [2.0] * 30 + [1.0] * 7
    payload = {
        "current": {"temperature_2m": 25.4},
        "daily": {"time": times, "precipitation_sum": precips},
    }

    reading = parse_open_meteo_payload(payload, reference_today=today)
    assert reading.chuva_acumulada_30d_mm == 60.0
    assert reading.chuva_prevista_7d_mm == 7.0
    assert reading.temp_open_meteo_c == 25.4


def test_parse_open_meteo_rejects_null_precipitation():
    today = date(2026, 12, 12)
    times = [(today - timedelta(days=30 - i)).isoformat() for i in range(37)]
    precips = [2.0] * 29 + [None] + [1.0] * 7
    payload = {
        "current": {"temperature_2m": 25.4},
        "daily": {"time": times, "precipitation_sum": precips},
    }
    with pytest.raises(WeatherClientError):
        parse_open_meteo_payload(payload, reference_today=today)


def test_openweathermap_error_never_exposes_key_or_url():
    secret_key = "SUPER_SECRET_KEY_123456"
    mock_session = MagicMock()
    mock_response = MagicMock()
    mock_response.status_code = 401
    mock_response.url = (
        f"https://api.openweathermap.org/data/2.5/weather?lat=-18.9&lon=-48.2&appid={secret_key}&units=metric"
    )
    mock_session.get.return_value = mock_response

    with pytest.raises(WeatherClientError) as exc_info:
        fetch_openweathermap_temperature(
            latitude=-18.9186,
            longitude=-48.2772,
            municipio="Uberlândia",
            uf="MG",
            api_key=secret_key,
            session=mock_session,
        )

    assert secret_key not in str(exc_info.value)
    assert "appid=" not in str(exc_info.value)
    assert "HTTP 401" in str(exc_info.value)
    assert exc_info.value.__cause__ is None


def test_openweathermap_network_exception_never_exposes_key():
    secret_key = "SECRET_NET_999"
    mock_session = MagicMock()
    mock_session.get.side_effect = requests.ConnectionError(
        f"Failed GET https://api.openweathermap.org/data/2.5/weather?appid={secret_key}"
    )

    with pytest.raises(WeatherClientError) as exc_info:
        fetch_openweathermap_temperature(
            latitude=-18.9186,
            longitude=-48.2772,
            municipio="Uberlândia",
            uf="MG",
            api_key=secret_key,
            session=mock_session,
        )

    assert secret_key not in str(exc_info.value)
    assert exc_info.value.__cause__ is None


def test_sanitize_secret():
    msg = "Error GET https://api.openweathermap.org/data/2.5/weather?lat=1&appid=abc123&units=metric"
    cleaned = sanitize_secret(msg, "abc123")
    assert "abc123" not in cleaned
    assert "appid=***" in cleaned


def test_temperature_divergence_threshold():
    diff_ok, status_ok = classify_temperature_divergence(25.0, 28.0)
    assert diff_ok == 3.0
    assert status_ok == "ok"

    diff_susp, status_susp = classify_temperature_divergence(25.0, 28.01)
    assert diff_susp == 3.01
    assert status_susp == "suspeito"


def test_evaluate_policy_indenizacao():
    policy = _sample_policy(limite_chuva_mm=150.0, valor_segurado=Decimal("100000"), fator=Decimal("0.4"))
    reading = {"status": "ok", "chuva_acumulada_30d_mm": 149.9, "chuva_prevista_7d_mm": 0.0}
    decision = evaluate_policy(policy, reading)
    assert decision.decisao == "indenizacao"
    assert decision.valor_indenizacao == Decimal("40000.00")


def test_evaluate_policy_alerta_boundaries():
    policy = _sample_policy(limite_chuva_mm=150.0)
    # Exatamente no limite (150) e previsão < 5 mm -> alerta
    d1 = evaluate_policy(policy, {"status": "ok", "chuva_acumulada_30d_mm": 150.0, "chuva_prevista_7d_mm": 4.9})
    assert d1.decisao == "alerta"
    assert d1.valor_indenizacao == Decimal("0.00")

    # Exatamente 1.2 * limite (180) e previsão < 5 mm -> alerta
    d2 = evaluate_policy(policy, {"status": "ok", "chuva_acumulada_30d_mm": 180.0, "chuva_prevista_7d_mm": 4.9})
    assert d2.decisao == "alerta"

    # Previsão >= 5 mm -> normal (não é alerta)
    d3 = evaluate_policy(policy, {"status": "ok", "chuva_acumulada_30d_mm": 160.0, "chuva_prevista_7d_mm": 5.0})
    assert d3.decisao == "normal"

    # Acima de 1.2 * limite -> normal
    d4 = evaluate_policy(policy, {"status": "ok", "chuva_acumulada_30d_mm": 180.1, "chuva_prevista_7d_mm": 0.0})
    assert d4.decisao == "normal"


def test_evaluate_policy_suspeito_e_falha_geram_conferencia_manual_sem_indenizacao_nem_alerta():
    policy = _sample_policy(limite_chuva_mm=150.0)
    # Mesmo com chuva abaixo do limite (0 mm), se suspeito ou falha, NÃO paga nem alerta
    d_susp = evaluate_policy(
        policy,
        {
            "status": "suspeito",
            "chuva_acumulada_30d_mm": 0.0,
            "chuva_prevista_7d_mm": 0.0,
            "diferenca_temp_c": 4.5,
        },
    )
    assert d_susp.decisao == "conferencia_manual"
    assert d_susp.valor_indenizacao == Decimal("0.00")

    d_falha = evaluate_policy(policy, {"status": "falha", "erro": "HTTP 503"})
    assert d_falha.decisao == "conferencia_manual"
    assert d_falha.valor_indenizacao == Decimal("0.00")

    d_none = evaluate_policy(policy, None)
    assert d_none.decisao == "conferencia_manual"
    assert d_none.valor_indenizacao == Decimal("0.00")


def test_flows_coleta_e_indenizacao_com_parcial_suspeito_e_falha_acima_20(monkeypatch):
    monkeypatch.setattr(coleta_mod.capturar_municipio_task, "retry_delay_seconds", 0)
    monkeypatch.setattr(coleta_mod.capturar_municipio_task, "retries", 0)

    class FakeSecret:
        def get(self):
            return "fake-key-for-unit-test"

    monkeypatch.setattr(coleta_mod.Secret, "load", lambda name: FakeSecret())

    # 1) Cenário com 1 suspeito (Uberlândia) + 4 falhas (20% <= 20%) -> coleta conclui
    falha_set = {"Uberaba", "Patos de Minas", "Unaí", "Paracatu"}

    def fake_om(latitude, longitude, municipio, uf, **kwargs):
        if municipio in falha_set:
            raise WeatherClientError(f"Erro simulado em {municipio}/{uf}")
        if municipio == "Montes Claros":
            # 140 mm < 150/185 (indenização); alerta em outra cidade
            return OpenMeteoReading(140.0, 20.0, 25.0)
        if municipio == "Janaúba":
            # 160 mm está entre 150 e 180 para banana (alerta com prev < 5 mm) e < 190 para feijão
            return OpenMeteoReading(160.0, 2.0, 25.0)
        return OpenMeteoReading(250.0, 30.0, 25.0)

    def fake_owm(latitude, longitude, municipio, uf, api_key, **kwargs):
        if municipio == "Uberlândia":
            return 29.5  # diferença 4.5 > 3.0 -> suspeito
        return 25.5

    saved_attempts = []
    saved_decisions = []
    vars_store = {}

    def fake_record(**kwargs):
        saved_attempts.append(kwargs)

    def fake_save_decisions(**kwargs):
        saved_decisions.append(kwargs)

    monkeypatch.setattr(coleta_mod, "fetch_open_meteo", fake_om)
    monkeypatch.setattr(coleta_mod, "fetch_openweathermap_temperature", fake_owm)
    monkeypatch.setattr(coleta_mod, "record_collection_attempt", fake_record)
    monkeypatch.setattr(coleta_mod.Variable, "set", lambda k, v, overwrite=True: vars_store.__setitem__(k, v))

    with prefect_test_harness():
        res = coleta_mod.coleta_clima(
            data_referencia="2026-12-12",
            carteira_path=str(ROOT_DIR / "carteira.csv"),
        )
        assert res["total_municipios"] == 20
        assert res["suspeitos"] == 1
        assert res["falhas"] == 4
        assert saved_attempts[-1]["save_canonical_daily"] is True
        assert vars_store["calango_ultima_data_referencia"] == "2026-12-12"

        # Prepara snapshot retornado para indenizacao
        snapshot = {
            (r["municipio"], r["uf"]): r
            for r in saved_attempts[-1]["results"]
        }
        monkeypatch.setattr(indenizacao_mod, "load_daily_collection", lambda d: snapshot)
        monkeypatch.setattr(indenizacao_mod, "save_policy_decisions", fake_save_decisions)
        monkeypatch.setattr(indenizacao_mod.Variable, "get", lambda k, default=None: vars_store.get(k, default))

        res_ind = indenizacao_mod.calculo_indenizacao(
            data_referencia="",
            carteira_path=str(ROOT_DIR / "carteira.csv"),
        )
        # 1 suspeito (2 apólices) + 4 falhas (8 apólices) = 10 em conferência manual
        assert res_ind["conferencia_manual"] == 10
        assert res_ind["indenizacoes"] >= 3
        assert res_ind["alertas"] >= 1
        assert len(saved_decisions) == 1

        # 2) Cenário com 5 falhas (25% > 20%) -> coleta inteira falha e NÃO atualiza snapshot canônico
        falha_set.add("Araxá")
        with pytest.raises(RuntimeError, match="acima do limite de 20%"):
            coleta_mod.coleta_clima(
                data_referencia="2026-12-13",
                carteira_path=str(ROOT_DIR / "carteira.csv"),
            )
        assert saved_attempts[-1]["status"] == "falha"
        assert saved_attempts[-1]["save_canonical_daily"] is False
        assert vars_store["calango_ultima_data_referencia"] == "2026-12-12"

