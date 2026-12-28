from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

ROOT = Path(__file__).parent


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=ROOT / ".env", extra="ignore")

    live_feeds: bool = True
    lookups: bool = True                    # on-demand calls to outside services (imagery, weather, news); off in tests
    ais_contact: str = ""                   # URL or email sent to Open Waters (required from 2027-02-01) and Wikidata in the User-Agent
    telegram_bot_token: str = ""            # Jarvis's bot, for sign-in messages
    telegram_allowed_chat_id: str = ""
    anthropic_api_key: str = ""
    analyst_model: str = "claude-haiku-5-5"
    analyst_daily_limit: int = 200          # questions per UTC day, all users together

    db_path: str = str(ROOT / "var" / "maritime.db")
    cookie_secure: bool = True              # set false only for http://localhost
    track_days: int = 14                    # position history kept
    alert_days: int = 180                   # closed alerts kept
    live_hours: int = 24                    # a vessel silent for longer leaves the live map
    egress_budget_gb: float = 1.0           # GCP free tier, per month

    # Detection
    gap_minutes: int = 90
    loiter_hours: float = 4.0
    loiter_radius_nm: float = 2.5
    sts_minutes: int = 120
    sts_distance_nm: float = 0.27           # 500 m
    cable_minutes: int = 45
    identity_hours: float = 6               # a new IMO number must last this long to count as a change
    watch_flags: str = "IR,KP,SY,RU,CU,VE,BY,MM"   # flag states scored as elevated risk


settings = Settings()
