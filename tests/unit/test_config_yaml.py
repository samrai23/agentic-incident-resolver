"""config/config.yaml: non-secret tunables, below .env and the environment."""

from __future__ import annotations

import pytest

from pipeline.logging_setup import quiet_loggers
from pipeline.settings import DEFAULT_CONFIG, Settings, load_config_file, load_settings


def test_shipped_config_is_valid_and_matches_code_defaults() -> None:
    flat = load_config_file(DEFAULT_CONFIG)
    assert flat, "config/config.yaml must exist"
    defaults = Settings()
    for key, value in flat.items():
        expected = getattr(defaults, key)
        got = tuple(value) if isinstance(value, list) else value
        assert got == expected, f"{key}: config.yaml {got!r} != code default {expected!r}"


def test_no_secrets_in_config_yaml() -> None:
    secret_fields = {n for n, f in Settings.model_fields.items() if "Secret" in str(f.annotation)}
    assert not secret_fields & set(load_config_file(DEFAULT_CONFIG))


def test_precedence_env_over_dotenv_over_config(tmp_path) -> None:
    cfg = tmp_path / "config.yaml"
    cfg.write_text("pipeline:\n  top_k: 7\n  router_threshold: 0.6\n  date_window_days: 3\n")
    dotenv = tmp_path / ".env"
    dotenv.write_text("ROUTER_THRESHOLD=0.7\nDATE_WINDOW_DAYS=4\n")
    s = load_settings(env={"DATE_WINDOW_DAYS": "5"}, dotenv=dotenv, config=cfg)
    assert (s.top_k, s.router_threshold, s.date_window_days) == (7, 0.7, 5)


def test_unknown_or_duplicate_keys_fail_loudly(tmp_path) -> None:
    cfg = tmp_path / "config.yaml"
    cfg.write_text("pipeline:\n  similarity_treshold: 0.7\n")
    with pytest.raises(ValueError, match="unknown setting"):
        load_config_file(cfg)
    cfg.write_text("a:\n  top_k: 1\nb:\n  top_k: 2\n")
    with pytest.raises(ValueError, match="twice"):
        load_config_file(cfg)


def test_list_settings_accept_comma_separated_env() -> None:
    s = load_settings(env={"STEPS_TO_IGNORE": "a, b,,c"}, config=DEFAULT_CONFIG)
    assert s.steps_to_ignore == ("a", "b", "c")


def test_logging_yaml_caps_library_loggers() -> None:
    quiet = quiet_loggers()
    assert quiet["httpx"] == "WARNING" and "botocore" in quiet
