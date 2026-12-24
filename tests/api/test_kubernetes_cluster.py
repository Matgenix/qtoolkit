"""Tests of KubernetesIO on a local cluster created with ``kind create cluster``."""

from __future__ import annotations

import time

import pytest

from qtoolkit.api import KubernetesIO
from qtoolkit.core.data_objects import QCloudResources, QState, SubmissionStatus

CONTEXT = "kind-kind"
TEMPLATE = {
    "spec": {
        "backoffLimit": 2,
        # A pod removed from its node starts again. Other failures end the job.
        "podFailurePolicy": {
            "rules": [
                {"action": "Count", "onPodConditions": [{"type": "DisruptionTarget"}]},
                {
                    "action": "FailJob",
                    "onExitCodes": {
                        "operator": "NotIn",  # codespell:ignore
                        "values": [0],
                    },
                },
            ]
        },
        "template": {
            "spec": {
                "restartPolicy": "Never",
                "terminationGracePeriodSeconds": 1,
                "containers": [{"name": "job", "image": "debian:stable-slim"}],
            }
        },
    }
}


@pytest.fixture(scope="module")
def pods_api():
    """The client for pods. Skip the tests if the local cluster does not exist."""
    kubernetes = pytest.importorskip("kubernetes")
    try:
        api_client = kubernetes.config.new_client_from_config(context=CONTEXT)
    except kubernetes.config.ConfigException:
        pytest.skip(f"the context {CONTEXT} does not exist")
    return kubernetes.client.CoreV1Api(api_client)


@pytest.fixture()
def submit(pods_api):
    """Submit a job and return its ID. The jobs are deleted after the test."""
    io = KubernetesIO(context=CONTEXT, job_template=TEMPLATE)
    job_ids = []

    def _submit(commands, **resources):
        result = io.submit(commands, options=QCloudResources(**resources))
        assert result.status == SubmissionStatus.SUCCESSFUL, result.stderr
        job_ids.append(result.job_id)
        return result.job_id

    _submit.io = io
    yield _submit
    for job_id in job_ids:
        io.cancel(job_id)


def wait_for(function, timeout=120):
    end = time.monotonic() + timeout
    while not (result := function()):
        assert time.monotonic() < end, "timeout"
        time.sleep(0.5)
    return result


def get_pods(pods_api, job_id):
    return pods_api.list_namespaced_pod(
        "default", label_selector=f"job-name={job_id}"
    ).items


def test_success(submit, pods_api):
    job_id = submit(
        ["X=3", 'echo "$X $(echo 4) $$ $A"', "sleep 10"],
        job_name="Phonon static 1/4",
        vcpus=0.1,
        memory=64,
        environment={"A": "$(X) $$"},
    )
    assert job_id.startswith("phonon-static-1-4-")
    io = submit.io
    wait_for(lambda: io.get_job(job_id).state == QState.RUNNING)
    assert job_id in [job.job_id for job in io.get_jobs_list()]
    wait_for(lambda: io.get_job(job_id).state == QState.DONE)
    assert [job.state for job in io.get_jobs_list([job_id])] == [QState.DONE]
    (pod,) = get_pods(pods_api, job_id)
    log = pods_api.read_namespaced_pod_log(pod.metadata.name, "default")
    # bash is the first process of the container, so $$ is 1
    assert log == "3 4 1 $(X) $$\n"


def test_failure_and_time_limit(submit, pods_api):
    io = submit.io
    failed = submit("exit 3")
    too_long = submit("sleep 600", time_limit=10)
    for job_id in (failed, too_long):
        wait_for(lambda job_id=job_id: io.get_job(job_id).state == QState.FAILED)
        assert len(get_pods(pods_api, job_id)) == 1
    assert "exit code 3" in io.get_job(failed).state_reason


def test_cancel(submit, pods_api):
    job_id = submit("sleep 600")
    wait_for(lambda: submit.io.get_job(job_id).state == QState.RUNNING)
    submit.io.cancel(job_id)
    wait_for(lambda: not get_pods(pods_api, job_id))
    assert submit.io.get_job(job_id) is None


def test_eviction(submit, pods_api):
    """A pod removed from its node, e.g. for a Spot reclaim, starts again."""
    job_id = submit("sleep 600")
    wait_for(lambda: submit.io.get_job(job_id).state == QState.RUNNING)
    (pod,) = get_pods(pods_api, job_id)
    metadata = {"name": pod.metadata.name, "namespace": "default"}
    pods_api.create_namespaced_pod_eviction(
        pod.metadata.name, "default", {"metadata": metadata}
    )
    wait_for(
        lambda: any(
            new.metadata.uid != pod.metadata.uid and new.status.phase == "Running"
            for new in get_pods(pods_api, job_id)
        )
    )


def test_rejected(submit):
    result = submit.io.submit("ls", options={"spec": {"backofLimit": 1}})
    assert result.status == SubmissionStatus.FAILED
    assert "backofLimit" in result.stderr
