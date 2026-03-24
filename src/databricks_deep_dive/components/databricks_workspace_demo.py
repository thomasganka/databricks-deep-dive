"""Demo subclass of DatabricksWorkspaceComponent that provides simulated state."""

import random
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Annotated

import dagster as dg
from dagster import AssetExecutionContext, AssetKey, AssetsDefinition, MaterializeResult, multi_asset
from dagster.components import Resolver
from dagster.components.utils.defs_state import (
    DefsStateConfig,
    DefsStateConfigArgs,
    ResolvedDefsStateConfig,
)
from dagster_databricks.components.databricks_asset_bundle.configs import (
    DatabricksJob,
    DatabricksNotebookTask,
    DatabricksTaskDependsOnConfig,
)
from dagster_databricks.components.databricks_workspace.component import (
    DatabricksWorkspaceComponent,
    DatabricksWorkspaceData,
)
from dagster_databricks.components.databricks_workspace.schema import ResolvedDatabricksFilter
from dagster_databricks.components.shared import (
    DatabricksWorkspaceArgs,
    resolve_databricks_workspace,
)
from dagster_shared.serdes.serdes import serialize_value
from pydantic import BaseModel


class DemoTaskConfig(BaseModel):
    """Configuration for a simulated Databricks task."""

    task_key: str
    notebook_path: str = "/Workspace/default"
    depends_on: list[str] = []


class DemoJobConfig(BaseModel):
    """Configuration for a simulated Databricks job."""

    job_id: int
    name: str
    tasks: list[DemoTaskConfig]


@dataclass
class DemoDatabricksWorkspaceComponent(DatabricksWorkspaceComponent):
    """Subclass of DatabricksWorkspaceComponent that writes simulated state for demos.

    Use this when you don't have a live Databricks workspace but want to demonstrate
    the DatabricksWorkspaceComponent's asset discovery and orchestration capabilities.
    """

    demo_jobs: Annotated[
        list[DemoJobConfig],
        Resolver.default(
            description="List of simulated Databricks jobs for demo mode",
        ),
    ] = field(default_factory=list)

    async def write_state_to_path(self, state_path: Path) -> None:
        """Write simulated workspace state instead of fetching from Databricks API."""
        jobs = []
        for job_config in self.demo_jobs:
            tasks = []
            for task in job_config.tasks:
                depends_on = [
                    DatabricksTaskDependsOnConfig(task_key=dep, outcome=None)
                    for dep in task.depends_on
                ]
                tasks.append(
                    DatabricksNotebookTask(
                        task_key=task.task_key,
                        task_config={
                            "notebook_task": {"notebook_path": task.notebook_path}
                        },
                        task_parameters={},
                        depends_on=depends_on,
                        job_name=job_config.name,
                        libraries=[],
                    )
                )
            jobs.append(
                DatabricksJob(
                    job_id=job_config.job_id,
                    name=job_config.name,
                    tasks=tasks,
                )
            )

        data = DatabricksWorkspaceData(jobs=jobs)
        state_path.write_text(serialize_value(data))

    def _create_job_asset_def(
        self, job: DatabricksJob, specs: list[Any], task_key_map: dict[AssetKey, str]
    ) -> AssetsDefinition:
        """Override to simulate job execution without connecting to Databricks."""
        asset_name = f"databricks_job_{job.job_id}"
        workspace_host = self.workspace.host
        job_id = job.job_id

        @multi_asset(name=asset_name, specs=specs, can_subset=True)
        def _execution_fn(context: AssetExecutionContext):
            selected_keys = context.selected_asset_keys
            job_task_mapping = (self.assets_by_job_task_key or {}).get(job.name, {})
            tasks_to_run = [
                task_key
                for task_key, task_specs in job_task_mapping.items()
                if any(spec.key in selected_keys for spec in task_specs)
            ]

            demo_run_id = random.randint(100000, 999999)
            run_url = f"{workspace_host}/#job/{job_id}/run/{demo_run_id}"
            context.log.info(
                f"[DEMO] Simulating Databricks job {job_id} for tasks: {tasks_to_run}"
            )
            context.log.info(f"[DEMO] Run URL: {run_url}")
            time.sleep(0.5)

            for spec in specs:
                if spec.key in selected_keys:
                    current_task_key = task_key_map.get(spec.key, "unknown")
                    yield MaterializeResult(
                        asset_key=spec.key,
                        metadata={
                            "dagster-databricks/job_id": dg.MetadataValue.int(job_id),
                            "dagster-databricks/run_id": dg.MetadataValue.int(demo_run_id),
                            "dagster-databricks/run_url": dg.MetadataValue.url(run_url),
                            "dagster-databricks/task_key": current_task_key,
                            "dagster-databricks/mode": "demo",
                        },
                    )

        return _execution_fn
