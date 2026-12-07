from typing import Any, Literal, Sequence

from airflow.exceptions import AirflowSkipException
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk.api.client import Client  # Airflow 3 SDK client
from airflow.utils.context import Context


class TriggerDagRunUnlessRunningOperator(TriggerDagRunOperator):

    def __init__(
            self,
            *,
            check_states: Sequence[str] = ("running", "queued"),
            on_already_running: Literal["skip", "succeed"] = "skip",
            **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.check_states = tuple(check_states)
        self.on_already_running = on_already_running

    def _has_active_run(self) -> bool:
        """Check for existing DAG runs via the Airflow REST API."""
        client = Client()  # Uses AIRFLOW__API__BASE_URL and auth from env
        # The SDK client exposes a method to list DAG runs filtered by state.
        # Adjust the method name if your SDK version uses a slightly different one.
        dag_runs = client.get_dag_runs(
            dag_id=self.trigger_dag_id,
            state=list(self.check_states),
        )
        return len(dag_runs) > 0

    def execute(self, context: Context) -> Any:
        if self._has_active_run():
            self.log.info(
                "Target DAG %s already has active run(s) in states=%s — "
                "not triggering a new run (on_already_running=%r)",
                self.trigger_dag_id,
                list(self.check_states),
                self.on_already_running,
            )
            if self.on_already_running == "skip":
                raise AirflowSkipException(
                    f"Target DAG {self.trigger_dag_id} is already running "
                    f"(states={list(self.check_states)})"
                )
            return None  # on_already_running == "succeed"

        return super().execute(context)