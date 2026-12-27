#!/usr/bin/env python3
"""Provision existing Edge function settings without putting values on the CLI."""

import argparse
import os
import re
import subprocess
import tempfile


CRON_SECRET = "SB_UK_AQ_CRON_SECRET"
ENV_NAME = re.compile(r"[A-Z][A-Z0-9_]*")


def dotenv_value(name, value):
    if "\n" in value or "\r" in value:
        raise SystemExit(f"{name} must be a single line")
    if "'" not in value and not value.endswith("\\"):
        return "'" + value + "'"
    if value.endswith("\\"):
        raise SystemExit(f"{name} cannot be passed verbatim in the CLI env file")
    escaped = value.replace("\\", "\\\\").replace('"', '\\"').replace("$", "\\$")
    return '"' + escaped + '"'


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project_ref")
    parser.add_argument("settings", nargs="*", metavar="NAME[=SOURCE_ENV_NAME]")
    args = parser.parse_args()

    secret = os.environ.get(CRON_SECRET, "")
    if not secret or all(char.isspace() or char == "\ufeff" for char in secret):
        raise SystemExit(f"{CRON_SECRET} must be configured")
    if secret != secret.strip(" \t") or any(
        ord(char) < 32 or ord(char) == 127 or ord(char) > 255 for char in secret
    ):
        raise SystemExit(f"{CRON_SECRET} must be a valid HTTP header value")

    settings = {CRON_SECRET: secret}
    for setting in args.settings:
        name, separator, source = setting.partition("=")
        if not separator:
            source = name
        if not ENV_NAME.fullmatch(name) or not ENV_NAME.fullmatch(source) or name == CRON_SECRET:
            parser.error("Expected an additional NAME or NAME=SOURCE_ENV_NAME")
        value = os.environ.get(source)
        if not value:
            raise SystemExit(f"{source} must be configured")
        settings[name] = value

    # Supabase CLI can include the raw input in errors. Keep the input in a
    # private, short-lived file and report only a bounded failure.
    payload = "".join(f"{name}={dotenv_value(name, value)}\n" for name, value in settings.items())
    try:
        with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8") as env_file:
            env_file.write(payload)
            env_file.flush()
            subprocess.run(
                ["supabase", "secrets", "set", "--project-ref", args.project_ref,
                 "--env-file", env_file.name, "--yes"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                check=True,
            )
    except (OSError, subprocess.CalledProcessError):
        raise SystemExit("Supabase Edge secret provisioning failed") from None


if __name__ == "__main__":
    main()
