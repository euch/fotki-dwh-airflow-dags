from typing import Any, Literal, Sequence

from airflow.exceptions import AirflowSkipException
from airflow.models import DagRun
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.utils.context import Context
from airflow.utils.session import provide_session
from airflow.utils.state import DagRunState
from sqlalchemy.orm import Session


class TriggerDagRunUnlessRunningOperator(TriggerDagRunOperator):

    def __init__(
            self,
            *,
            check_states: Sequence[str] = (
                    DagRunState.RUNNING,
                    DagRunState.QUEUED,
            ),
            on_already_running: Literal["skip", "succeed"] = "skip",
            **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.check_states = tuple(check_states)
        self.on_already_running = on_already_running

    @provide_session
    def _has_active_run(self, session: Session | None = None) -> bool:
        assert session is not None
        return (
                session.query(DagRun.id)
                .filter(
                    DagRun.dag_id == self.trigger_dag_id,
                    DagRun.state.in_(self.check_states),
                )
                .first()
                is not None
        )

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
