"""Registra work pool, Secret Block (opcional via env), deployments e Automation no Prefect 3.7.6."""
from __future__ import annotations

import asyncio
import os
from datetime import timedelta
from uuid import UUID

from prefect import flow
from prefect.automations import (
    Automation,
    EventTrigger,
    Posture,
    ResourceSpecification,
    RunDeployment,
)
from prefect.blocks.system import Secret
from prefect.client.orchestration import get_client
from prefect.client.schemas.actions import WorkPoolCreate
from prefect.exceptions import ObjectNotFound
from prefect.schedules import Cron

from flows.config import (
    AUTOMATION_NAME,
    COLETA_DEPLOYMENT_NAME,
    INDENIZACAO_DEPLOYMENT_NAME,
    SECRET_BLOCK_NAME,
    TIMEZONE,
    WORK_POOL_NAME,
)

APP_SOURCE_DIR = "/opt/prefect/app"


async def ensure_work_pool(pool_name: str) -> None:
    """Cria o work pool process caso ainda não exista."""
    async with get_client() as client:
        try:
            await client.read_work_pool(pool_name)
            print(f"Work pool já existente: {pool_name}")
        except ObjectNotFound:
            await client.create_work_pool(
                WorkPoolCreate(name=pool_name, type="process")
            )
            print(f"Work pool criado: {pool_name} (process)")


def ensure_secret_block(block_name: str) -> None:
    """Atualiza o Secret Block se OPENWEATHERMAP_API_KEY estiver no ambiente, sem jamais exibi-la."""
    api_key = os.getenv("OPENWEATHERMAP_API_KEY", "").strip()
    if api_key:
        Secret(value=api_key).save(block_name, overwrite=True)
        print(f"Secret Block '{block_name}' salvo com sucesso (valor protegido).")
        return

    try:
        Secret.load(block_name)
        print(f"Secret Block '{block_name}' já existe no servidor.")
    except (ValueError, ObjectNotFound):
        print(
            f"AVISO: Secret Block '{block_name}' ainda não foi configurado. "
            "Crie na UI do Prefect (Blocks -> Secret -> openweathermap-api-key) "
            "ou rode OPENWEATHERMAP_API_KEY=... ./scripts/deploy.sh."
        )


async def ensure_automation(coleta_deployment_id: UUID, indenizacao_deployment_id: UUID) -> None:
    """Cria ou recria de forma idempotente a Automation de disparo pós-coleta."""
    async with get_client() as client:
        existing = await client.read_automations_by_name(AUTOMATION_NAME)
        for item in existing:
            await client.delete_automation(item.id)

    automation = Automation(
        name=AUTOMATION_NAME,
        description=(
            "Dispara o pipeline de cálculo de indenização somente quando o deployment "
            f"'{COLETA_DEPLOYMENT_NAME}' concluir no estado Completed."
        ),
        enabled=True,
        trigger=EventTrigger(
            expect={"prefect.flow-run.Completed"},
            match_related=ResourceSpecification(
                {
                    "prefect.resource.role": "deployment",
                    "prefect.resource.id": f"prefect.deployment.{coleta_deployment_id}",
                }
            ),
            posture=Posture.Reactive,
            threshold=1,
            within=timedelta(0),
        ),
        actions=[
            RunDeployment(
                source="selected",
                deployment_id=indenizacao_deployment_id,
                parameters={
                    "data_referencia": {
                        "__prefect_kind": "jinja",
                        "template": "{{ flow_run.parameters.get('data_referencia') or '' }}",
                    }
                },
            )
        ],
    )
    created = await automation.acreate()
    print(f"Automation criada: {created.name} (id={created.id})")


def deploy_all() -> None:
    """Executa o provisionamento completo no Prefect Server."""
    asyncio.run(ensure_work_pool(WORK_POOL_NAME))
    ensure_secret_block(SECRET_BLOCK_NAME)

    coleta_flow = flow.from_source(
        source=APP_SOURCE_DIR,
        entrypoint="flows/coleta.py:coleta_clima",
    )
    coleta_dep_id = coleta_flow.deploy(
        name=COLETA_DEPLOYMENT_NAME,
        work_pool_name=WORK_POOL_NAME,
        schedules=[Cron("0 6 * * *", timezone=TIMEZONE)],
        description=(
            "Coleta diária de precipitação (Open-Meteo) e temperatura "
            "(Open-Meteo + OpenWeatherMap) às 06:00 America/Sao_Paulo."
        ),
        tags=["calango-agro", "coleta"],
        build=False,
        push=False,
        ignore_warnings=True,
        print_next_steps=False,
    )
    print(f"Deployment criado/atualizado: {COLETA_DEPLOYMENT_NAME} (id={coleta_dep_id})")

    indenizacao_flow = flow.from_source(
        source=APP_SOURCE_DIR,
        entrypoint="flows/indenizacao.py:calculo_indenizacao",
    )
    indenizacao_dep_id = indenizacao_flow.deploy(
        name=INDENIZACAO_DEPLOYMENT_NAME,
        work_pool_name=WORK_POOL_NAME,
        schedules=[],
        description=(
            "Cálculo de indenizações, alertas e conferência manual a partir dos "
            "dados coletados; sem agendamento próprio (acionado por Automation)."
        ),
        tags=["calango-agro", "indenizacao"],
        build=False,
        push=False,
        ignore_warnings=True,
        print_next_steps=False,
    )
    print(f"Deployment criado/atualizado: {INDENIZACAO_DEPLOYMENT_NAME} (id={indenizacao_dep_id})")

    asyncio.run(ensure_automation(coleta_dep_id, indenizacao_dep_id))


if __name__ == "__main__":
    deploy_all()
