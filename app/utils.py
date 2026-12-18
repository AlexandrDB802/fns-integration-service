from datetime import datetime, timedelta, timezone


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def utc_now_iso() -> str:
    return utc_now().isoformat(timespec="milliseconds")


def iso_in(seconds: float) -> str:
    return (utc_now() + timedelta(seconds=seconds)).isoformat(timespec="milliseconds")
