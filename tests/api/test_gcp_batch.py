from __future__ import annotations

import pickle
import sys
from unittest.mock import DEFAULT, MagicMock

import pytest

from qtoolkit.api import GCPBatchIO, GCPBatchState, api_scheduler_mapping
from qtoolkit.api.gcp_batch import generate_job_id
from qtoolkit.core.data_objects import (
    CancelStatus,
    QCloudResources,
    QState,
    SubmissionStatus,
)
from qtoolkit.core.exceptions import APIError, UnsupportedResourcesError

try:
    import monty
except ModuleNotFoundError:
    monty = None

PARENT = "projects/my-project/locations/us-central1"
TEMPLATE = {
    "taskGroups": [
        {
            "taskSpec": {
                "runnables": [{"container": {"imageUri": "python:3.12-slim"}}],
                "computeResource": {"cpuMilli": 2000, "memoryMib": 2048},
                "environment": {"variables": {"A": "1", "B": "2"}},
                "volumes": [
                    {
                        "nfs": {"server": "10.0.0.2", "remotePath": "/jfr"},
                        "mountPath": "/mnt/jfr",
                    }
                ],
            }
        }
    ],
    "allocationPolicy": {
        "instances": [
            {"policy": {"machineType": "e2-standard-2", "provisioningModel": "SPOT"}}
        ]
    },
}


@pytest.fixture()
def batch_io():
    """A GCPBatchIO with a mock client. The jobs are google-cloud-batch objects."""
    pytest.importorskip("google.cloud.batch_v1")
    from google.api_core.exceptions import NotFound

    io = GCPBatchIO(
        project_id="my-project", region="us-central1", job_template=TEMPLATE
    )
    io._client = MagicMock()
    io._client.get_job.side_effect = NotFound("no job")
    return io


def make_job(state, job_id="relax-1", events=(), **task_spec):
    from google.cloud import batch_v1

    return batch_v1.Job(
        name=f"{PARENT}/jobs/{job_id}",
        task_groups=[{"task_spec": task_spec}],
        status={
            "state": state,
            "run_duration": {"seconds": 90},
            "status_events": [
                {"description": text, "event_time": {"seconds": seconds}}
                for seconds, text in events
            ],
        },
    )


class TestGCPBatchState:
    def test_state_mapping(self):
        assert GCPBatchState.QUEUED.qstate == QState.QUEUED
        assert GCPBatchState.SCHEDULED.qstate == QState.QUEUED
        assert GCPBatchState.RUNNING.qstate == QState.RUNNING
        assert GCPBatchState.SUCCEEDED.qstate == QState.DONE
        assert GCPBatchState.FAILED.qstate == QState.FAILED
        assert GCPBatchState.DELETION_IN_PROGRESS.qstate == QState.RUNNING
        assert GCPBatchState.CANCELLATION_IN_PROGRESS.qstate == QState.RUNNING
        assert GCPBatchState.CANCELLED.qstate == QState.FAILED

    def test_all_states_of_the_api(self):
        batch_v1 = pytest.importorskip("google.cloud.batch_v1")
        names = {state.name for state in batch_v1.JobStatus.State}
        assert names - {"STATE_UNSPECIFIED"} == {state.value for state in GCPBatchState}

    @pytest.mark.skipif(monty is None, reason="monty is not installed")
    def test_msonable(self, test_utils):
        for state in GCPBatchState:
            assert test_utils.is_msonable(state)


class TestGCPBatchIO:
    def test_mapping(self):
        assert api_scheduler_mapping["gcp_batch"] is GCPBatchIO

    @pytest.mark.skipif(monty is None, reason="monty is not installed")
    def test_msonable(self, test_utils):
        io = GCPBatchIO(
            project_id="my-project",
            region="us-central1",
            job_template=TEMPLATE,
            default_job_name="calc",
            shell_cmd=["/bin/bash", "-l"],
        )
        assert test_utils.is_msonable(io)

    def test_pickle_drops_the_client(self):
        io = GCPBatchIO(project_id="p", region="r")
        io._client = object()
        assert pickle.loads(pickle.dumps(io))._client is None  # noqa: S301

    def test_generate_job_id(self):
        assert generate_job_id("Phonon static 1/4").startswith("phonon-static-1-4-")
        assert generate_job_id("2D relax").startswith("job-2d-relax-")
        assert generate_job_id("__").startswith("job-")
        assert generate_job_id("a") != generate_job_id("a")
        io = GCPBatchIO(project_id="p", region="r")
        for name in ("Phonon static 1/4", "__", "a" * 49 + "-b", "x" * 200):
            assert io.is_valid_job_id(generate_job_id(name))

    def test_submit(self, batch_io):
        resources = QCloudResources(
            job_name="Tight relax 1",
            vcpus=0.5,
            memory=1024,
            time_limit=3600,
            max_retries=2,
            environment={"B": 3},
        )
        result = batch_io.submit(["cd /tmp", "echo hi"], options=resources)
        assert result.status == SubmissionStatus.SUCCESSFUL
        assert result.job_id.startswith("tight-relax-1-")
        kwargs = batch_io._client.create_job.call_args.kwargs
        assert kwargs["parent"] == PARENT
        assert kwargs["job_id"] == result.job_id

        task_spec = kwargs["job"].task_groups[0].task_spec
        container = task_spec.runnables[0].container
        assert container.image_uri == "python:3.12-slim"
        assert list(container.commands) == ["/bin/bash", "-c", "cd /tmp\necho hi"]
        assert task_spec.compute_resource.cpu_milli == 500
        assert task_spec.compute_resource.memory_mib == 1024
        assert task_spec.max_run_duration.total_seconds() == 3600
        assert task_spec.max_retry_count == 2
        assert dict(task_spec.environment.variables) == {"A": "1", "B": "3"}
        assert task_spec.volumes[0].nfs.server == "10.0.0.2"

        # the template is not changed
        batch_io.submit("echo hi")
        kwargs = batch_io._client.create_job.call_args.kwargs
        assert kwargs["job_id"].startswith("qtoolkit-job-")
        task_spec = kwargs["job"].task_groups[0].task_spec
        assert task_spec.compute_resource.cpu_milli == 2000
        assert dict(task_spec.environment.variables) == {"A": "1", "B": "2"}

        # without commands the container runs its own command
        batch_io.submit(None)
        job = batch_io._client.create_job.call_args.kwargs["job"]
        assert not job.task_groups[0].task_spec.runnables[0].container.commands

    def test_scheduler_kwargs(self, batch_io):
        policy = {"provisioningModel": "STANDARD"}
        resources = QCloudResources(
            scheduler_kwargs={
                "allocationPolicy": {"instances": [{"policy": policy}]},
                "taskGroups": [{"taskSpec": {"volumes": []}}],
            }
        )
        batch_io.submit("echo hi", options=resources)
        job = batch_io._client.create_job.call_args.kwargs["job"]
        policy = job.allocation_policy.instances[0].policy
        assert policy.provisioning_model.name == "STANDARD"
        assert policy.machine_type == "e2-standard-2"
        assert not job.task_groups[0].task_spec.volumes

    def test_submit_invalid_options(self, batch_io):
        with pytest.raises(UnsupportedResourcesError, match="gpus, queue_name"):
            batch_io.submit("ls", options=QCloudResources(queue_name="q", gpus=1))
        with pytest.raises(ValueError, match="at most 10 retries"):
            batch_io.submit("ls", options=QCloudResources(max_retries=11))
        with pytest.raises(ValueError, match="one task only"):
            batch_io.submit("ls", options={"taskGroups": [{"taskCount": "2"}]})
        script = {"taskGroups": [{"taskSpec": {"runnables": [{"script": {}}] * 2}}]}
        with pytest.raises(ValueError, match="one runnable with a container"):
            batch_io.submit("ls", options=script)
        runnable = {"container": {"commands": ["ls"]}}
        command = {"taskGroups": [{"taskSpec": {"runnables": [runnable]}}]}
        with pytest.raises(ValueError, match="not both"):
            batch_io.submit("ls", options=command)
        with pytest.raises(ValueError, match="one task group"):
            GCPBatchIO(project_id="p", region="r").submit("ls")
        batch_io._client.create_job.assert_not_called()

        # a wrong key is found before the request is sent
        for key in ("wrong", "task_count"):
            result = batch_io.submit("ls", options={"taskGroups": [{key: 5}]})
            assert result.status == SubmissionStatus.FAILED
            assert key in result.stderr
        batch_io._client.create_job.assert_not_called()

    def test_submit_errors(self, batch_io):
        from google.api_core.exceptions import (
            AlreadyExists,
            Cancelled,
            InvalidArgument,
            PermissionDenied,
            ServiceUnavailable,
            TooManyRequests,
        )

        create_job = batch_io._client.create_job
        create_job.side_effect = InvalidArgument("bad machine type")
        result = batch_io.submit("ls")
        assert result.status == SubmissionStatus.FAILED
        assert result.job_id is None
        assert "bad machine type" in result.stderr

        # the job may have been created
        for error in (AlreadyExists, Cancelled, ServiceUnavailable):
            create_job.side_effect = error("connection lost")
            result = batch_io.submit("ls")
            assert result.status == SubmissionStatus.JOB_ID_UNKNOWN
            assert result.job_id == create_job.call_args.kwargs["job_id"]
            assert "connection lost" in result.stderr

        create_job.side_effect = TooManyRequests("try later")
        with pytest.raises(APIError, match="try later"):
            batch_io.submit("ls")

        # without a connection the job is not sent
        create_job.reset_mock()
        batch_io._client.get_job.side_effect = ServiceUnavailable("no connection")
        with pytest.raises(APIError, match="no connection"):
            batch_io.submit("ls")
        create_job.assert_not_called()
        # the default retry waits 60 s
        assert batch_io._client.get_job.call_args.kwargs["retry"] is None

        # with an answer to get_job there is a connection
        create_job.side_effect = None
        batch_io._client.get_job.side_effect = PermissionDenied("not allowed")
        assert batch_io.submit("ls").status == SubmissionStatus.SUCCESSFUL

    def test_repeated_requests(self, batch_io, monkeypatch):
        from google.api_core.exceptions import NotFound, ServiceUnavailable
        from google.auth.credentials import AnonymousCredentials
        from google.cloud import batch_v1

        # The real client with its retries. Only the gRPC calls are replaced.
        transport = batch_v1.BatchServiceClient.get_transport_class()
        for method, effect in {
            "get_job": NotFound("no job"),
            "create_job": [ServiceUnavailable("connection lost"), None],
            "cancel_job": [ServiceUnavailable("try later"), DEFAULT],
        }.items():
            monkeypatch.setattr(transport, method, MagicMock(side_effect=effect))
        batch_io._client = batch_v1.BatchServiceClient(
            credentials=AnonymousCredentials()
        )
        # not sent again, since the first request may have created the job
        assert batch_io.submit("ls").status == SubmissionStatus.JOB_ID_UNKNOWN
        assert transport.create_job.call_count == 1
        assert batch_io.cancel("relax-1").status == CancelStatus.SUCCESSFUL

    def test_cancel(self, batch_io):
        from google.api_core.exceptions import NotFound, ServiceUnavailable

        assert batch_io.cancel("relax-1").status == CancelStatus.SUCCESSFUL
        kwargs = batch_io._client.cancel_job.call_args.kwargs
        assert kwargs["name"] == f"{PARENT}/jobs/relax-1"
        batch_io._client.cancel_job.side_effect = NotFound("no job")
        assert batch_io.cancel("relax-1").status == CancelStatus.FAILED
        batch_io._client.cancel_job.side_effect = ServiceUnavailable("try later")
        with pytest.raises(APIError, match="try later"):
            batch_io.cancel("relax-1")

    def test_get_job(self, batch_io):
        from google.api_core.exceptions import NotFound, ServiceUnavailable

        batch_io._client.get_job.side_effect = None
        batch_io._client.get_job.return_value = make_job(
            "FAILED",
            events=[(20, "failed with exit code 1"), (10, "scheduled")],
            compute_resource={"cpu_milli": 64000, "memory_mib": 1024},
            max_run_duration={"seconds": 3600},
        )
        job = batch_io.get_job("relax-1")
        batch_io._client.get_job.assert_called_once_with(name=f"{PARENT}/jobs/relax-1")
        assert job.job_id == job.name == "relax-1"
        assert job.state == QState.FAILED
        assert job.sub_state == GCPBatchState.FAILED
        assert job.state_reason == "failed with exit code 1"
        assert job.runtime == 90
        assert job.info.nodes == 1
        assert job.info.cpus == 64
        assert job.info.memory == 1024 * 1024
        assert job.info.time_limit == 3600

        batch_io._client.get_job.return_value = make_job(
            "STATE_UNSPECIFIED", compute_resource={"cpu_milli": 500}
        )
        job = batch_io.get_job("relax-1")
        assert job.state == QState.UNDETERMINED
        assert job.sub_state is job.state_reason is None
        assert job.info.cpus is job.info.memory is job.info.time_limit is None

        # a state that the client does not know
        batch_io._client.get_job.return_value = make_job(99)
        assert batch_io.get_job("relax-1").state == QState.UNDETERMINED

        batch_io._client.get_job.side_effect = NotFound("no job")
        assert batch_io.get_job("relax-1") is None
        batch_io._client.get_job.side_effect = ServiceUnavailable("try later")
        with pytest.raises(APIError, match="try later"):
            batch_io.get_job("relax-1")

    def test_get_jobs_list(self, batch_io):
        from google.api_core.exceptions import NotFound, ServiceUnavailable

        jobs = {
            "a": make_job("SCHEDULED", "a"),
            "b": make_job("RUNNING", "b"),
            "c": make_job("SUCCEEDED", "c"),
        }

        def get_job(name):
            job_id = name.rsplit("/", 1)[-1]
            if job_id not in jobs:
                raise NotFound("no job")
            return jobs[job_id]

        def ids(**kwargs):
            return [job.job_id for job in batch_io.get_jobs_list(**kwargs)]

        batch_io._client.get_job.side_effect = get_job
        batch_io._client.list_jobs.return_value = list(jobs.values())
        assert ids(jobs=["c", "a", "c", "missing"]) == ["c", "a"]
        assert ids(jobs=["c", "a"], states=[QState.QUEUED]) == ["a"]
        batch_io._client.list_jobs.assert_not_called()
        assert ids() == ["a", "b"]
        batch_io._client.list_jobs.assert_called_once_with(parent=PARENT)
        assert ids(states=[QState.DONE]) == ["c"]
        assert ids(states=[]) == []

        with pytest.raises(NotImplementedError):
            batch_io.get_jobs_list(user="me")
        with pytest.raises(NotImplementedError):
            batch_io.get_jobs_list(queue="q")
        batch_io._client.list_jobs.side_effect = ServiceUnavailable("try later")
        with pytest.raises(APIError, match="try later"):
            batch_io.get_jobs_list()

    def test_create_client(self, monkeypatch):
        batch_v1 = pytest.importorskip("google.cloud.batch_v1")
        from google.auth.exceptions import DefaultCredentialsError

        client_cls = MagicMock()
        monkeypatch.setattr(batch_v1, "BatchServiceClient", client_cls)
        io = GCPBatchIO(project_id="p", region="r", job_template=TEMPLATE)
        assert io._get_client() is io._get_client()
        client_cls.assert_called_once_with()

        client_cls.side_effect = DefaultCredentialsError("no credentials")
        io._client = None
        with pytest.raises(APIError, match="no credentials"):
            io.submit("ls")

    def test_missing_package(self, monkeypatch):
        monkeypatch.setitem(sys.modules, "google.cloud", None)
        io = GCPBatchIO(project_id="p", region="r", job_template=TEMPLATE)
        with pytest.raises(ImportError, match=r"qtoolkit\[gcp\]"):
            io.submit("ls")
