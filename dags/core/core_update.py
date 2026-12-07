import base64
import io
import json
import logging

from airflow.exceptions import AirflowFailException
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import dag, task, TriggerRule
from airflow.timetables.trigger import CronTriggerTimetable

from assets import (
    CORE_CAPTION_UPDATED,
    CORE_METADATA_UPDATED,
    CORE_TREE_UPDATED, )
from connections import POSTGRES
from core import (
    ImageMetadata,
    caption_insert,
    caption_select_conf,
    caption_select_missing,
    get_captions,
    metadata_get,
    metadata_insert,
    metadata_select_missing,
    metadata_update_log,
)
from core.finish_dag_run_op import FinishDagRunOperator
from core.trigger_dag_run_unless_running_op import TriggerDagRunUnlessRunningOperator

logger = logging.getLogger(__name__)


@dag(max_active_runs=1, schedule=CronTriggerTimetable("*/10 * * * *", timezone="UTC"))
def core_sensor():
    tree_diff_sensor = SqlSensor(
        task_id="tree_diff_sensor",
        conn_id=POSTGRES,
        mode="poke",
        poke_interval=60 * 10,
        soft_fail=True,
        sql="sql/tree_select_diff.sql",
        timeout=60 * 60 * 24 * 7,
    )

    metadata_sensor = SqlSensor(
        task_id="metadata_select_missing_exists",
        conn_id=POSTGRES,
        mode="poke",
        poke_interval=60 * 10,
        soft_fail=True,
        sql="sql/metadata_select_missing_exists.sql",
        timeout=60 * 60 * 24 * 7,
    )

    caption_sensor = SqlSensor(
        task_id="caption_select_missing_exists",
        conn_id=POSTGRES,
        mode="poke",
        poke_interval=60 * 10,
        soft_fail=True,
        sql="sql/caption_select_missing_exists.sql",
        timeout=60 * 60 * 24 * 7,
    )

    trigger_tree_update = TriggerDagRunUnlessRunningOperator(
        task_id="trigger_core_tree_update",
        trigger_dag_id="core_tree_update",
        wait_for_completion=True,
        poke_interval=30,
        deferrable=True,
        fail_when_dag_is_paused=True,
    )

    trigger_metadata_update = TriggerDagRunUnlessRunningOperator(
        task_id="trigger_core_metadata_update",
        trigger_dag_id="core_metadata_update",
        wait_for_completion=True,
        poke_interval=30,
        deferrable=True,
        fail_when_dag_is_paused=True,
    )

    trigger_caption_update = TriggerDagRunUnlessRunningOperator(
        task_id="trigger_core_caption_update",
        trigger_dag_id="core_caption_update",
        wait_for_completion=True,
        poke_interval=30,
        deferrable=True,
        fail_when_dag_is_paused=True,
    )

    finish = FinishDagRunOperator(
        task_id="finish",
        trigger_rule=TriggerRule.ONE_SUCCESS,
    )

    tree_diff_sensor >> trigger_tree_update
    metadata_sensor >> trigger_metadata_update
    caption_sensor >> trigger_caption_update

    [trigger_tree_update, trigger_metadata_update, trigger_caption_update] >> finish


@dag(max_active_runs=1, schedule=None)
def core_tree_update():
    SQLExecuteQueryOperator(
        task_id="tree_update",
        conn_id=POSTGRES,
        sql="sql/tree_update.sql",
        outlets=[CORE_TREE_UPDATED],
    )


@dag(max_active_runs=1, schedule=None)
def core_metadata_update():
    @task(outlets=[CORE_METADATA_UPDATED])
    def add_missing_metadata():
        metadata_service_error: set[str] = set()
        total = 0

        def result_dict() -> str:
            return json.dumps(
                obj={
                    "total": total,
                    "metadata_service_error": list(metadata_service_error),
                },
                indent=4,
            )

        while True:
            records = metadata_select_missing(list(metadata_service_error))

            if not records:
                return result_dict()

            for r in records:
                abs_filename, has_more_records = r[0], r[1]
                metadata: ImageMetadata | None = metadata_get(abs_filename)

                if metadata:
                    metadata_insert(abs_filename, metadata)
                    metadata_update_log(abs_filename, metadata.hash)
                else:
                    metadata_service_error.add(abs_filename)

                total += 1

                if not has_more_records:
                    return result_dict()

    add_missing_metadata()


@dag(max_active_runs=1, schedule=None)
def core_caption_update():
    @task
    def get_caption_conf():
        rows = caption_select_conf()
        if len(rows) != 1:
            raise AirflowFailException("Caption configuration is not set properly")
        else:
            row = rows[0]
            return {"caption_conf_id": row[0], "model": row[1], "prompt": row[2]}

    @task(outlets=[CORE_CAPTION_UPDATED])
    def add_missing_caption(caption_conf: dict):
        total = 0

        def result_dict() -> str:
            return json.dumps(
                obj={
                    "total": total,
                },
                indent=4,
            )

        while True:
            records = caption_select_missing()

            if not records:
                if total == 0:
                    logger.warning("No missing captions found")
                return result_dict()

            for _hash, preview, abs_filename, has_more_records in records:
                image_base64 = base64.b64encode(io.BytesIO(preview).read()).decode(
                    "utf-8"
                )
                captions = get_captions(caption_conf, image_base64)
                caption_insert(abs_filename, _hash, caption_conf, captions)
                total += 1

                if not has_more_records:
                    return result_dict()

    add_missing_caption(get_caption_conf())


core_sensor()
core_tree_update()
core_metadata_update()
core_caption_update()
