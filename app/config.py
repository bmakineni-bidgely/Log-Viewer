from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    base_url: str
    access_token: str
    auth_header: str = "Authorization"
    auth_scheme: str = "Bearer"

    s3_logs_path: str
    aws_region: str | None = None
    aws_profile: str | None = None
    components: str = ""
    # scanned only when the user's gateways say so (see gateways.py)
    pydisagg_components: str = ""      # set in .env (PYDISAGG_COMPONENTS)
    nsm_disagg_components: str = ""    # set in .env (NSM_DISAGG_COMPONENTS)
    default_window_hours: int = 24
    max_workers: int = 16
    # parallel parts per large S3 file (1 = single stream per file). Pool = max_workers * this.
    download_threads: int = 4
    execution_gap_seconds: int = 300
    # "component:hours,component:hours" -> look this many hours BEFORE createdOn for that component
    component_lookback_hours: str = ""  # set in .env (COMPONENT_LOOKBACK_HOURS)

    # Set to keep downloaded S3 files on disk and reuse them across requests (e.g. ".cache").
    # Empty = per-request temp dir that is deleted afterwards.
    cache_dir: str = ""
    result_ttl_seconds: int = 900

    @property
    def lookback(self) -> dict[str, float]:
        out = {}
        for item in self.component_lookback_hours.split(","):
            if ":" in item:
                name, hours = item.rsplit(":", 1)
                out[name.strip()] = float(hours)
        return out

    @property
    def pydisagg_list(self) -> list[str]:
        return [c.strip() for c in self.pydisagg_components.split(",") if c.strip()]

    @property
    def nsm_disagg_list(self) -> list[str]:
        return [c.strip() for c in self.nsm_disagg_components.split(",") if c.strip()]

    @property
    def component_list(self) -> list[str]:
        return [c.strip() for c in self.components.split(",") if c.strip()]


@lru_cache
def get_settings() -> Settings:
    return Settings()
