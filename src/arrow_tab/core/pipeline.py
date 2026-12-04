from pathlib import Path

import pyarrow as pa

from .build import BuildInfo
from .plan import PlanInfo
from .publish import PublishInfo


class ArrowTabPipeline:
    def __init__(
        self,
        datasource_name: str,
        datasource_project: str,
        reader: pa.RecordBatchReader,
        pipelines_dir: Path | None = None,
    ):
        self.datasource_name = datasource_name
        self.datasource_project = datasource_project
        self.arrow_reader = reader
        self.pipelines_dir = (
            pipelines_dir or Path.home() / ".arrow-tab"
        ) / datasource_name

    def plan(self):
        return PlanInfo()

    def build(self):
        return BuildInfo()

    def publish(self):
        return PublishInfo()

    def run(self):
        self.plan()
        self.build()
        return self.publish()
