import json
import logging
from datetime import datetime
from pathlib import Path
from time import time

import pyarrow as pa

from ._paths import safe_filename
from .build import BuildInfo, BuiltHyper, build_hyper_database
from .plan import PlanInfo, SchemaMap, define_tableau_schema
from .publish import (
    PublishInfo,
    PublishMode,
    TableauPatCredentials,
    publish_hyper_datasource,
)

logger = logging.getLogger("arrow_tab")

StepInfo = PlanInfo | BuildInfo | PublishInfo


def _now() -> datetime:
    return datetime.now().astimezone()


def _describe(error: Exception) -> str:
    return f"{type(error).__name__}: {error}"


class ArrowTabPipeline:
    """Plan -> build -> publish an Arrow stream as a Tableau published datasource.

    Each step returns an info object and stores it as JSON under
    `<pipelines_dir>/<pipeline_name>/<step>/<datasource_name>.json`.

    The reader is a stream: build() consumes it, so a pipeline object builds once.
    Calling build() or run() again raises an error instead of building (and
    publishing) an empty extract. To retry a failed publish, call publish() again:
    it reuses the .hyper file that was already built.
    """

    def __init__(
        self,
        pipeline_name: str,
        datasource_name: str | None,
        reader: pa.RecordBatchReader,
        datasource_project: str,
        pipelines_dir: Path | None = None,
        override_hyper_logs_path: Path | None = None,
        is_dev: bool = False,
        credentials: TableauPatCredentials | None = None,
        publish_mode: PublishMode = "Overwrite",
    ):
        self.pipeline_id = time()
        # Compact timestamp: isoformat() contains ":" which Windows forbids in
        # file and folder names, and these names end up in paths.
        dev_suffix = (
            "_" + datetime.fromtimestamp(self.pipeline_id).strftime("%Y%m%dT%H%M%S")
            if is_dev
            else ""
        )
        self.pipeline_name = pipeline_name + dev_suffix
        self.datasource_name = (datasource_name or pipeline_name) + dev_suffix
        self.arrow_reader = reader
        self.datasource_project = datasource_project
        self.pipelines_dir = (pipelines_dir or Path.home() / ".arrow-tab") / (
            safe_filename(self.pipeline_name)
        )
        self.hyper_logs_path = (
            override_hyper_logs_path or self.pipelines_dir / "hyper-logs"
        )
        self.is_dev = is_dev
        # None -> read from TABLEAU_* environment variables when publishing.
        self.credentials = credentials
        self.publish_mode: PublishMode = publish_mode

        self.schema_map: SchemaMap | None = None
        self.built_hyper: BuiltHyper | None = None
        self._reader_consumed = False

    # ------------------------------------------------------------------ helpers

    def _step_dir(self, step: str) -> Path:
        path = self.pipelines_dir / step
        path.mkdir(parents=True, exist_ok=True)
        return path

    def _info_path(self, step: str) -> Path:
        return self._step_dir(step) / f"{safe_filename(self.datasource_name)}.json"

    @staticmethod
    def _store(info: StepInfo, path: Path) -> None:
        path.write_text(
            json.dumps(info.to_dict(), indent=2, ensure_ascii=False), encoding="utf-8"
        )

    # -------------------------------------------------------------------- steps

    def plan(self) -> PlanInfo:
        start = _now()
        info_path = self._info_path("plan")
        error = None
        try:
            self.schema_map = define_tableau_schema(self.arrow_reader.schema)
        except Exception as exc:
            logger.exception("ARROW-TAB: planning of %s failed", self.pipeline_name)
            error = _describe(exc)
        info = PlanInfo(
            datasource_name=self.datasource_name,
            pipeline=self,
            schema_map=self.schema_map,
            start_time=start,
            end_time=_now(),
            was_succesful=error is None,
            plan_path=info_path,
            error=error,
        )
        self._store(info, info_path)
        return info

    def build(self) -> BuildInfo:
        start = _now()
        build_dir = self._step_dir("build")
        info_path = self._info_path("build")
        error = None
        try:
            if self.schema_map is None:
                raise RuntimeError("No schema map: run plan() successfully first.")
            if self._reader_consumed:
                raise RuntimeError(
                    "The Arrow reader was already consumed by an earlier build(); "
                    "building again would produce an empty extract. Create a new "
                    "pipeline with a fresh reader, or call publish() to retry "
                    "publishing the existing .hyper file."
                )
            # Mark before reading: even a build that fails halfway has used up
            # part of the stream, so a second attempt would silently miss rows.
            self._reader_consumed = True
            self.built_hyper = build_hyper_database(
                self.pipeline_name,
                self.arrow_reader,
                self.datasource_name,
                self.schema_map.tableau_table_definition,
                self.schema_map.arrow_schema,
                build_dir,
                build_dir,
                self.hyper_logs_path,
            )
        except Exception as exc:
            logger.exception("ARROW-TAB: build of %s failed", self.pipeline_name)
            error = _describe(exc)
        info = BuildInfo(
            datasource_name=self.datasource_name,
            pipeline=self,
            built_hyper=self.built_hyper,
            start_time=start,
            end_time=_now(),
            was_succesful=error is None,
            build_path=info_path,
            error=error,
        )
        self._store(info, info_path)
        return info

    def publish(self) -> PublishInfo:
        start = _now()
        info_path = self._info_path("publish")
        error = None
        datasource = None
        try:
            if self.built_hyper is None:
                raise RuntimeError("No hyper file: run build() successfully first.")
            credentials = self.credentials or TableauPatCredentials.from_env()
            datasource = publish_hyper_datasource(
                self.built_hyper.hyper_path,
                self.datasource_name,
                self.datasource_project,
                credentials,
                mode=self.publish_mode,
            )
        except Exception as exc:
            logger.exception("ARROW-TAB: publish of %s failed", self.pipeline_name)
            error = _describe(exc)
        info = PublishInfo(
            datasource_name=self.datasource_name,
            pipeline=self,
            project=self.datasource_project,
            mode=self.publish_mode,
            datasource=datasource,
            start_time=start,
            end_time=_now(),
            was_succesful=error is None,
            publish_path=info_path,
            error=error,
        )
        self._store(info, info_path)
        return info

    def run(self) -> StepInfo:
        """Run plan, build and publish, stopping at the first step that fails.

        Returns the info of the last step that ran: a PublishInfo when everything
        succeeded, otherwise the info of the failed step (check `was_succesful`).
        """
        plan_info = self.plan()
        logger.info("%s", plan_info)
        if not plan_info.was_succesful:
            return plan_info

        build_info = self.build()
        logger.info("%s", build_info)
        if not build_info.was_succesful:
            return build_info

        publish_info = self.publish()
        logger.info("%s", publish_info)
        return publish_info
