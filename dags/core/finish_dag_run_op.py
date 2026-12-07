from typing import Any

from airflow.sdk import BaseOperator
from airflow.settings import Session
from airflow.utils.state import TaskInstanceState


class FinishDagRunOperator(BaseOperator):
    """
    Завершает текущий DagRun: как только эта таска запускается,
    все ещё running/deferred задачи этого DagRun помечаются как skipped,
    чтобы DAG Run смог перейти в терминальное состояние.
    """

    template_fields: tuple[str, ...] = ()

    def __init__(
            self,
            *,
            skip_states: tuple[str, ...] = (
                    TaskInstanceState.RUNNING,
                    TaskInstanceState.DEFERRED,
            ),
            **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.skip_states = tuple(skip_states)

    def execute(self, context) -> list[str]:
        dag_run = context["dag_run"]

        session = Session()
        try:
            stopped: list[str] = []
            for ti in dag_run.get_task_instances(session=session):
                if ti.task_id == self.task_id:
                    continue
                if ti.state in self.skip_states:
                    self.log.info("Marking task %s (state=%s) as skipped", ti.task_id, ti.state)
                    ti.set_state(TaskInstanceState.SKIPPED, session=session)
                    stopped.append(ti.task_id)
            session.commit()
        finally:
            session.close()

        self.log.info("Stopped running task instances: %s", stopped)
        return stopped