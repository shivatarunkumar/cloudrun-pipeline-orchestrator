"""Pipeline configuration: which files start which pipeline, and its stages in order."""

import os
from fnmatch import fnmatchcase
from pathlib import Path
from string import Template
from typing import Literal

import yaml
from pydantic import BaseModel, ConfigDict, Field, model_validator


class ConfigError(Exception):
    pass


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Match(_Strict):
    bucket: str
    pattern: str


class Stage(_Strict):
    name: str
    job: str
    target_table: str


class Pipeline(_Strict):
    pipeline_id: str
    match: Match
    file_format: Literal["CSV"]
    max_attempts: int = Field(ge=1)
    stages: list[Stage] = Field(min_length=1)

    @model_validator(mode="after")
    def _unique_stages(self):
        names = [s.name for s in self.stages]
        if len(names) != len(set(names)):
            raise ValueError(f"duplicate stage names in {self.pipeline_id}")
        return self

    def _index(self, name: str) -> int:
        for i, stage in enumerate(self.stages):
            if stage.name == name:
                return i
        raise ConfigError(f"{self.pipeline_id} has no stage {name!r}")

    def stage(self, name: str) -> Stage:
        return self.stages[self._index(name)]

    def next_stage(self, name: str) -> Stage | None:
        return next(iter(self.stages[self._index(name) + 1 :]), None)

    def previous_stage(self, name: str) -> Stage:
        i = self._index(name)
        if i == 0:
            raise ConfigError(f"{name!r} is the first stage of {self.pipeline_id}")
        return self.stages[i - 1]

    def source_of(self, name: str, source_file: str) -> str:
        """What a stage reads: the file for the first stage, the previous table after that."""
        return self.previous_stage(name).target_table if self._index(name) else source_file


class PipelineConfig(_Strict):
    pipelines: list[Pipeline]

    @model_validator(mode="after")
    def _unique_pipelines(self):
        ids = [p.pipeline_id for p in self.pipelines]
        if len(ids) != len(set(ids)):
            raise ValueError("duplicate pipeline_id")
        return self

    def get(self, pipeline_id: str) -> Pipeline:
        for pipeline in self.pipelines:
            if pipeline.pipeline_id == pipeline_id:
                return pipeline
        raise ConfigError(f"unknown pipeline {pipeline_id!r}")

    def match(self, bucket: str, object_name: str) -> Pipeline | None:
        found = [
            p
            for p in self.pipelines
            if p.match.bucket == bucket and fnmatchcase(object_name, p.match.pattern)
        ]
        if len(found) > 1:
            ids = ", ".join(p.pipeline_id for p in found)
            raise ConfigError(f"{object_name!r} matches several pipelines: {ids}")
        return found[0] if found else None


CONFIG_FILE = Path(__file__).parent.parent / "config/pipelines.yaml"


def load_config(path: str | Path = CONFIG_FILE) -> PipelineConfig:
    text = Path(path).read_text()
    try:
        return PipelineConfig.model_validate(yaml.safe_load(Template(text).substitute(os.environ)))
    except KeyError as exc:
        raise ConfigError(f"environment variable {exc} is not set") from exc
