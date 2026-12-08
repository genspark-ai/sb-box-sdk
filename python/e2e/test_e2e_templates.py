"""Templates: POST /templates/build, GET /templates, /templates/shared, /templates/{id},
DELETE /templates/{id}."""

from __future__ import annotations

from typing import Any, Dict

import pytest

import sbbox

from .support import BUILD_IMAGE, BUILD_TIMEOUT, Run, SandboxMaker, fail, sh, template_gone, wait_until

STATUSES = ("building", "ready", "error")


def _check_record(tpl: sbbox.Template) -> None:
    assert isinstance(tpl, sbbox.Template)
    assert tpl.id
    assert tpl.status in STATUSES, f"template {tpl.id}: status {tpl.status!r}"
    assert tpl.namespace in ("public", "private"), f"template {tpl.id}: namespace {tpl.namespace!r}"


def test_list(client: sbbox.Client) -> None:
    templates = client.templates.list()
    assert isinstance(templates, list)
    for tpl in templates:
        _check_record(tpl)


def test_shared(client: sbbox.Client) -> None:
    shared = client.templates.shared()
    assert isinstance(shared, list)
    for tpl in shared:
        _check_record(tpl)


def test_get_a_ready_template(client: sbbox.Client) -> None:
    usable = [t for t in client.templates.list() if t.status == "ready" and t.can_create]
    if not usable:
        pytest.skip("templates.list() shows no ready template the account can create from")
    tpl = client.templates.get(usable[0].id)
    _check_record(tpl)
    assert tpl.id == usable[0].id
    assert tpl.name == usable[0].name
    assert tpl.status == "ready"
    assert tpl.can_create is True
    for field in ("cpu_count", "memory_mb", "disk_size_gb"):
        value = getattr(tpl, field)
        assert isinstance(value, int) and value > 0, f"{field} = {value!r}"


def test_get_and_delete_an_unknown_template(client: sbbox.Client) -> None:
    with pytest.raises(sbbox.NotFoundError):
        client.templates.get("tpl-sdk-e2e-does-not-exist")
    with pytest.raises(sbbox.NotFoundError):
        client.templates.delete("tpl-sdk-e2e-does-not-exist")


def test_build_needs_exactly_one_source(client: sbbox.Client) -> None:
    with pytest.raises(ValueError):
        client.templates.build(name="x")
    with pytest.raises(ValueError):
        client.templates.build(image="a", dockerfile="FROM a")
    with pytest.raises(ValueError):
        client.templates.build(image="a", log_paths=[f"/var/log/{i}.log" for i in range(9)])


def test_build_beyond_the_plan(client: sbbox.Client, run: Run, limits: Dict[str, Any]) -> None:
    """A template with more CPUs than the plan allows is refused with the plan's limit."""
    too_many = int(limits["maxCpu"]) + 1
    try:
        build = client.templates.build(
            name=run.template_name("toobig"), image=BUILD_IMAGE, cpu_count=too_many
        )
    except sbbox.LimitError as e:
        assert e.status == 409
        assert e.code == "sb_box_spec_limit"
        assert e.limit is not None
        return
    run.templates[build.template_id] = "toobig"
    run.delete_template(build.template_id)
    fail(
        f"a build with cpuCount={too_many} was accepted (plan maximum {limits['maxCpu']}): {build.template_id}"
    )


@pytest.mark.slow
def test_build_reaches_ready(
    client: sbbox.Client,
    run: Run,
    built_template: sbbox.Template,
    template_builds: Dict[str, sbbox.TemplateBuild],
) -> None:
    build = template_builds["main"]
    assert isinstance(build, sbbox.TemplateBuild)
    assert build.template_id
    assert build.status == "building"
    assert build.region

    tpl = built_template
    _check_record(tpl)
    assert tpl.id == build.template_id
    assert tpl.status == "ready"
    assert tpl.build_error is None
    assert tpl.name == run.template_name("main")
    assert tpl.namespace == "private"
    assert tpl.is_owner is True
    assert tpl.can_create is True
    assert tpl.region == build.region
    assert tpl.description and run.template_name("main") in tpl.description
    assert tpl.cpu_count in (1, 2)
    assert tpl.memory_mb and tpl.disk_size_gb

    assert client.templates.get(tpl.id).status == "ready"
    listed = [t for t in client.templates.list() if t.id == tpl.id]
    assert len(listed) == 1, "the built template is not in templates.list()"
    assert listed[0].name == tpl.name
    assert tpl.id not in [t.id for t in client.templates.shared()]


@pytest.mark.slow
def test_create_a_sandbox_from_the_built_template(
    new_sandbox: SandboxMaker, built_template: sbbox.Template
) -> None:
    sb = new_sandbox.create(template_id=built_template.id)
    assert sb.state == "running"
    assert sb.template_id == built_template.id
    assert sb.region == built_template.region
    assert sb.cpu_count == built_template.cpu_count
    assert sh(sb, "echo from-my-template").strip() == "from-my-template"
    assert int(sh(sb, "nproc")) == built_template.cpu_count


@pytest.mark.slow
def test_create_a_sandbox_by_template_name(new_sandbox: SandboxMaker, built_template: sbbox.Template) -> None:
    assert built_template.name
    sb = new_sandbox.create(template=built_template.name, region=built_template.region)
    assert sb.template_id == built_template.id


@pytest.mark.slow
def test_delete_template(client: sbbox.Client, disposable_template: sbbox.Template) -> None:
    tpl = disposable_template
    assert tpl.status == "ready"
    client.templates.delete(tpl.id)
    wait_until(lambda: template_gone(client, tpl.id), 60, f"template {tpl.id} gone after delete")
    assert tpl.id not in [t.id for t in client.templates.list()]
    with pytest.raises(sbbox.NotFoundError):
        client.templates.delete(tpl.id)


@pytest.mark.slow
def test_failed_build_raises_and_can_be_deleted(client: sbbox.Client, run: Run) -> None:
    """An image that does not exist: the build ends in ``error`` and ``wait_ready`` raises."""
    name = run.template_name("broken")
    try:
        build = client.templates.build(
            name=name,
            image=f"sdk-e2e.invalid/no-such-image-{run.id}:0",
            description=f"{name} (SDK end-to-end test)",
        )
    except sbbox.ValidationError:
        return  # refused before any build was started: nothing was made
    except sbbox.LimitError as e:
        pytest.skip(f"the account cannot start a template build ({e.code}: limit={e.limit})")
    run.templates[build.template_id] = "broken"
    try:
        with pytest.raises(sbbox.TemplateBuildError) as failed:
            client.templates.wait_ready(build.template_id, timeout=BUILD_TIMEOUT / 2)
        err = failed.value
        assert err.template_id == build.template_id
        assert err.build_error
        assert isinstance(err.template, sbbox.Template) and err.template.status == "error"
        assert client.templates.get(build.template_id).build_error
    finally:
        run.delete_template(build.template_id)
    wait_until(
        lambda: template_gone(client, build.template_id),
        60,
        f"template {build.template_id} gone after delete",
    )
