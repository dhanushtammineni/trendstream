import os

from pydantic import Field

from intelligence.config import Input


class Settings(Input):
    enabled: bool = False
    provider: bool = False
    iterations: int = Field(3, ge=1, le=5)
    calls: int = Field(12, ge=1, le=20)
    planning: int = Field(2, ge=1, le=3)
    synthesis: int = Field(2, ge=1, le=3)
    deadline: float = Field(90, gt=0, le=120)
    tool_timeout: float = Field(10, gt=0, le=20)
    concurrency: int = Field(2, ge=1, le=4)

    @classmethod
    def from_env(cls):
        return cls(**{key: os.environ["RESEARCH_" + key.upper()] for key in cls.model_fields
                      if "RESEARCH_" + key.upper() in os.environ})
