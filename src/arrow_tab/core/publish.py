"""Publish a .hyper extract to Tableau Server / Tableau Cloud, authenticating with a PAT."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import tableauserverclient as TSC

if TYPE_CHECKING:
    from arrow_tab.core.pipeline import ArrowTabPipeline

PublishMode = Literal["Overwrite", "CreateNew", "Append"]


class TableauProjectError(LookupError):
    """The target project does not exist, or its name matches more than one project."""


@dataclass(frozen=True)
class TableauPatCredentials:
    """Personal Access Token sign-in details.

    server_url:       e.g. "https://10ax.online.tableau.com" or "https://tableau.mycompany.com"
    site_content_url: the site part of the URL ("/#/site/<this>/..."); "" for the
                      default site on Tableau Server. Tableau Cloud always needs it.
    """

    server_url: str
    site_content_url: str
    token_name: str
    token_secret: str = field(repr=False)  # keep the secret out of logs and tracebacks

    @classmethod
    def from_env(cls, prefix: str = "TABLEAU_") -> "TableauPatCredentials":
        """Read {prefix}SERVER_URL, {prefix}SITE, {prefix}PAT_NAME and {prefix}PAT_SECRET."""
        names = {
            "server_url": f"{prefix}SERVER_URL",
            "token_name": f"{prefix}PAT_NAME",
            "token_secret": f"{prefix}PAT_SECRET",
        }
        missing = [env for env in names.values() if not os.environ.get(env)]
        if missing:
            raise KeyError(f"Missing environment variables: {', '.join(missing)}")
        return cls(
            server_url=os.environ[names["server_url"]],
            site_content_url=os.environ.get(f"{prefix}SITE", ""),
            token_name=os.environ[names["token_name"]],
            token_secret=os.environ[names["token_secret"]],
        )


def _project_path(project: TSC.ProjectItem, by_id: dict[str, TSC.ProjectItem]) -> str:
    parts = [project.name]
    parent_id = project.parent_id
    while parent_id:
        parent = by_id[parent_id]
        parts.append(parent.name)
        parent_id = parent.parent_id
    return "/".join(reversed(parts))


def find_project(server: TSC.Server, project: str) -> TSC.ProjectItem:
    """Find a project by name, or by its full path "Parent/Child/Grandchild".

    Nested projects may share a name; a bare name that matches more than one
    project raises, and the message lists the full paths to choose from.
    """
    projects = list(TSC.Pager(server.projects))
    by_id = {p.id: p for p in projects}

    if "/" in project:
        matches = [p for p in projects if _project_path(p, by_id) == project.strip("/")]
    else:
        matches = [p for p in projects if p.name == project]

    if not matches:
        raise TableauProjectError(f"Tableau project {project!r} was not found.")
    if len(matches) > 1:
        paths = ", ".join(sorted(_project_path(p, by_id) for p in matches))
        raise TableauProjectError(
            f"Tableau project name {project!r} is ambiguous; use the full path. "
            f"Candidates: {paths}"
        )
    return matches[0]


def publish_hyper_datasource(
    hyper_path: Path,
    datasource_name: str,
    project: str,
    credentials: TableauPatCredentials,
    mode: PublishMode = "Overwrite",
) -> TSC.DatasourceItem:
    """Publish a .hyper file as the published datasource `datasource_name` in `project`.

    mode:
      Overwrite - create the datasource, or replace it if it already exists (default).
      CreateNew - fail if a datasource with that name already exists in the project.
      Append    - add the rows to the existing datasource; the schema must match.

    Files over 64 MB are uploaded in chunks by tableauserverclient automatically.
    """
    hyper_path = Path(hyper_path)
    if not hyper_path.is_file():
        raise FileNotFoundError(f"Hyper file not found: {hyper_path}")

    auth = TSC.PersonalAccessTokenAuth(
        token_name=credentials.token_name,
        personal_access_token=credentials.token_secret,
        site_id=credentials.site_content_url,
    )
    server = TSC.Server(credentials.server_url, use_server_version=True)

    # The context manager signs out at the end, even if publishing fails.
    with server.auth.sign_in(auth):
        target_project = find_project(server, project)
        datasource = TSC.DatasourceItem(
            project_id=target_project.id, name=datasource_name
        )
        return server.datasources.publish(
            datasource,
            str(hyper_path),
            mode=getattr(TSC.Server.PublishMode, mode),
        )


@dataclass(frozen=True)
class PublishInfo:
    datasource_name: str
    pipeline: ArrowTabPipeline
    project: str
    mode: PublishMode
    datasource: TSC.DatasourceItem | None
    start_time: datetime
    end_time: datetime
    was_succesful: bool
    publish_path: Path
    error: str | None = None

    @property
    def pipeline_name(self):
        return self.pipeline.pipeline_name

    @property
    def datasource_id(self) -> str | None:
        return self.datasource.id if self.datasource else None

    def to_dict(self) -> dict[str, Any]:
        return {
            "step": "publish",
            "pipeline_name": self.pipeline_name,
            "datasource_name": self.datasource_name,
            "project": self.project,
            "mode": self.mode,
            "was_succesful": self.was_succesful,
            "start_time": self.start_time.isoformat(),
            "end_time": self.end_time.isoformat(),
            "duration_seconds": (self.end_time - self.start_time).total_seconds(),
            "datasource_id": self.datasource_id,
            "error": self.error,
        }

    def __str__(self):
        header = (
            f"The PUBLISH of the {self.pipeline_name} pipeline "
            f"for the {self.datasource_name} datasource "
        )
        if self.was_succesful:
            outcome = (
                f"was completed SUCCESSFULLY ({self.mode}) to the {self.project} "
                f"project, datasource id {self.datasource_id}."
            )
        else:
            outcome = f"was completed with ERRORS: {self.error}"
        return (
            header
            + outcome
            + "\n"
            + f"For more details, look at the stored PUBLISH INFO in: {self.publish_path}"
        )
