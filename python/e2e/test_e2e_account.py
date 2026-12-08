"""Account: GET /regions, GET /limits, GET /usage."""

from __future__ import annotations

import re

import pytest

import sbbox

LIMIT_KEYS = ("maxConcurrentSandboxes", "maxCpu", "maxMemoryMB", "maxDiskGB", "maxConcurrentBuilds")
DIRECT_KEYS = ("runSec", "cpuCoreSec", "memGBSec", "diskGBSec", "credits")


def test_regions(client: sbbox.Client) -> None:
    regions = client.regions()
    assert regions.regions, "the account sees no region"
    assert all(isinstance(r, str) and r for r in regions.regions)
    assert isinstance(regions.default, str) and regions.default


def test_limits(client: sbbox.Client) -> None:
    lim = client.limits()
    assert isinstance(lim.plan, str) and lim.plan
    assert "planRequired" in lim.raw
    for key in LIMIT_KEYS:
        value = lim.limits.get(key)
        assert isinstance(value, (int, float)) and value > 0, f"limits.{key} = {value!r}"
    for key in ("runningSandboxes", "buildingTemplates"):
        value = lim.usage.get(key)
        assert isinstance(value, int) and value >= 0, f"usage.{key} = {value!r}"


def test_usage_default_window(client: sbbox.Client) -> None:
    usage = client.usage()
    assert usage.days == 30
    assert usage.from_ and usage.to
    assert isinstance(usage.rate_card, dict) and usage.rate_card
    for key in DIRECT_KEYS:
        assert isinstance(usage.direct.get(key), (int, float)), f"direct.{key} = {usage.direct.get(key)!r}"
    assert usage.credits >= 0
    for day in usage.daily:
        assert re.fullmatch(r"\d{8}", str(day.get("day"))), f"daily.day = {day.get('day')!r}"
        assert isinstance(day.get("direct"), dict)


@pytest.mark.parametrize("days", [1, 7, 366])
def test_usage_days(client: sbbox.Client, days: int) -> None:
    usage = client.usage(days)
    assert usage.days == days
    assert len(usage.daily) <= days + 1


@pytest.mark.parametrize("days", [0, 367])
def test_usage_days_out_of_range(client: sbbox.Client, days: int) -> None:
    with pytest.raises(ValueError):
        client.usage(days)
