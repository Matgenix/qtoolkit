from __future__ import annotations

import sys
from unittest.mock import MagicMock

import pytest

from qtoolkit.api import KubernetesIO, api_scheduler_mapping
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

TEMPLATE = {
    "spec": {
        "backoffLimit": 2,
        "template": {
            "spec": {
                "restartPolicy": "Never",
                "containers": [
                    {
                        "name": "job",
                        "image": "python:3.12-slim",
                        "args": ["python", "-V"],
                        "env": [
                            {"name": "A", "value": "1"},
                            {"name": "B", "value": "2"},
                        ],
                        "volumeMounts": [{"name": "jfr", "mountPath": "/mnt/jfr"}],
                    }
                ],
                "volumes": [
                    {"name": "jfr", "nfs": {"server": "10.0.0.2", "path": "/jfr"}}
                ],
            }
        },
    }
}


@pytest.fixture()
def kubernetes_io():
    """A KubernetesIO with a mock client. The jobs are V1Job objects."""
    pytest.importorskip("kubernetes")
    io = KubernetesIO(namespace="jobs", job_template=TEMPLATE)
    io._client = MagicMock()
    io._client.create_namespaced_job.side_effect = lambda _namespace, job, **_: (
        MagicMock(data=job["metadata"]["name"].encode())
    )
    return io


def api_error(status):
    from kubernetes.client.exceptions import ApiException

    return ApiException(status=status, reason=f"error {status}")


def make_job(name="relax-1", conditions=(), ready=None, requests=None):
    from kubernetes import client

    container = client.V1Container(
        name="job", resources=client.V1ResourceRequirements(requests=requests)
    )
    return client.V1Job(
        metadata=client.V1ObjectMeta(name=name),
        spec=client.V1JobSpec(
            template=client.V1PodTemplateSpec(
                spec=client.V1PodSpec(
                    containers=[container], active_deadline_seconds=3600
                )
            )
        ),
        status=client.V1JobStatus(
            ready=ready,
            conditions=[
                client.V1JobCondition(
                    type=kind, status=status, reason="Reason", message="the message"
                )
                for kind, status in conditions
            ],
        ),
    )


class TestKubernetesIO:
    def test_mapping(self):
        assert api_scheduler_mapping["kubernetes"] is KubernetesIO

    @pytest.mark.skipif(monty is None, reason="monty is not installed")
    def test_msonable(self, test_utils):
        io = KubernetesIO(
            namespace="jobs",
            job_template=TEMPLATE,
            context="my-cluster",
            default_job_name="calc",
            shell_cmd=["/bin/bash", "-l"],
        )
        assert test_utils.is_msonable(io)

    def test_submit(self, kubernetes_io):
        resources = QCloudResources(
            job_name="Tight relax 1",
            vcpus=0.5,
            memory=1024,
            gpus=1,
            time_limit=3600,
            max_retries=0,
            environment={"B": 3, "C": "a$b"},
        )
        result = kubernetes_io.submit(["cd /tmp", "echo $B"], options=resources)
        assert result.status == SubmissionStatus.SUCCESSFUL
        assert result.job_id.startswith("tight-relax-1-")
        call = kubernetes_io._client.create_namespaced_job.call_args
        namespace, job = call.args
        assert namespace == "jobs"
        assert call.kwargs["field_validation"] == "Strict"
        assert job["metadata"] == {"name": result.job_id}
        assert job["spec"]["backoffLimit"] == 0

        pod_spec = job["spec"]["template"]["spec"]
        assert pod_spec["restartPolicy"] == "Never"
        assert pod_spec["activeDeadlineSeconds"] == 3600
        container = pod_spec["containers"][0]
        assert container["image"] == "python:3.12-slim"
        assert container["args"] == ["/bin/bash", "-c", "cd /tmp\necho $$B"]
        assert container["resources"] == {
            "requests": {"cpu": "500m", "memory": "1024Mi", "nvidia.com/gpu": "1"},
            "limits": {"memory": "1024Mi", "nvidia.com/gpu": "1"},
        }
        assert container["env"] == [
            {"name": "A", "value": "1"},
            {"name": "B", "value": "3"},
            {"name": "C", "value": "a$$b"},
        ]

        # the template is not changed, and without commands there are no args
        kubernetes_io.submit(None)
        _, job = kubernetes_io._client.create_namespaced_job.call_args.args
        assert job["metadata"]["name"].startswith("qtoolkit-job-")
        assert job["spec"] == TEMPLATE["spec"]

    def test_scheduler_kwargs(self, kubernetes_io):
        container = {
            "env": [{"name": "B", "value": "4"}],
            "volumeMounts": [{"name": "shm", "mountPath": "/dev/shm"}],  # noqa: S108
        }
        pod_spec = {
            "nodeSelector": {"machine": "large"},
            "containers": [container],
            "volumes": [{"name": "shm", "emptyDir": {"medium": "Memory"}}],
        }
        resources = QCloudResources(
            vcpus=60,
            environment={"B": 3},
            scheduler_kwargs={"spec": {"template": {"spec": pod_spec}}},
        )
        kubernetes_io.submit("ls", options=resources)
        _, job = kubernetes_io._client.create_namespaced_job.call_args.args
        pod_spec = job["spec"]["template"]["spec"]
        assert pod_spec["nodeSelector"] == {"machine": "large"}
        assert [volume["name"] for volume in pod_spec["volumes"]] == ["jfr", "shm"]
        container = pod_spec["containers"][0]
        assert container["resources"]["requests"] == {"cpu": "60000m"}
        assert container["env"][1] == {"name": "B", "value": "4"}
        assert [mount["name"] for mount in container["volumeMounts"]] == ["jfr", "shm"]

    def test_submit_invalid_options(self, kubernetes_io):
        with pytest.raises(UnsupportedResourcesError, match="queue_name"):
            kubernetes_io.submit("ls", options=QCloudResources(queue_name="q"))
        for key in ("parallelism", "completions"):
            with pytest.raises(ValueError, match="one pod only"):
                kubernetes_io.submit("ls", options={"spec": {key: 2}})
        pod_spec = {"containers": [{"args": ["ls"]}]}
        with pytest.raises(ValueError, match="not both"):
            kubernetes_io.submit(
                "ls", options={"spec": {"template": {"spec": pod_spec}}}
            )
        with pytest.raises(ValueError, match="Set one container"):
            KubernetesIO().submit("ls")
        kubernetes_io._client.create_namespaced_job.assert_not_called()

    def test_submit_errors(self, kubernetes_io):
        from urllib3.exceptions import (
            MaxRetryError,
            NewConnectionError,
            ProtocolError,
            ProxyError,
            SSLError,
        )

        create = kubernetes_io._client.create_namespaced_job
        for exc in (api_error(422), api_error(404), ValueError("error in a field")):
            create.side_effect = exc
            result = kubernetes_io.submit("ls")
            assert result.status == SubmissionStatus.FAILED
            assert result.job_id is None
            assert "error" in result.stderr
        # the job may have been created
        for exc in (
            api_error(409),
            api_error(500),
            ProtocolError("error"),
            MaxRetryError(None, "url", ProxyError("error", None)),
            MaxRetryError(None, "url", SSLError("error")),
        ):
            create.side_effect = exc
            result = kubernetes_io.submit("ls")
            assert result.status == SubmissionStatus.JOB_ID_UNKNOWN
            assert result.job_id == create.call_args.args[1]["metadata"]["name"]
            assert "error" in result.stderr
        no_connection = NewConnectionError(None, "error")
        for exc in (
            api_error(401),
            api_error(429),
            MaxRetryError(None, "url", no_connection),
        ):
            create.side_effect = exc
            with pytest.raises(APIError, match="error"):
                kubernetes_io.submit("ls")

    def test_repeated_requests(self, monkeypatch):
        pytest.importorskip("kubernetes")
        from kubernetes import config
        from urllib3 import HTTPConnectionPool, HTTPResponse
        from urllib3.exceptions import NewConnectionError, ReadTimeoutError, SSLError

        def load_config(context, client_configuration):
            client_configuration.host = "http://localhost"
            client_configuration.proxy = None
            client_configuration.api_key = {"authorization": "Bearer token"}

        # The real client with its retries. Only the HTTP requests are replaced.
        send = MagicMock()
        monkeypatch.setattr(config, "load_kube_config", load_config)
        monkeypatch.setattr(HTTPConnectionPool, "_make_request", send)
        io = KubernetesIO(job_template=TEMPLATE)
        # not sent again, since the first request may have created the job
        for effect in (
            ReadTimeoutError(None, "url", "error"),
            SSLError("error"),
            [HTTPResponse(b"error", status=503)],
            [HTTPResponse(b"no job", status=201)],
        ):
            send.reset_mock()
            send.side_effect = effect
            assert io.submit("ls").status == SubmissionStatus.JOB_ID_UNKNOWN
            assert send.call_count == 1
        # Kubernetes did not get the request
        send.reset_mock()
        send.side_effect = NewConnectionError(None, "error")
        with pytest.raises(APIError):
            io.submit("ls")
        assert send.call_count == 4

        send.side_effect = [HTTPResponse(status=503), HTTPResponse(b"{}", status=200)]
        assert io.cancel("relax-1").status == CancelStatus.SUCCESSFUL
        # the error of Kubernetes is kept after the last try
        send.side_effect = lambda *_, **__: HTTPResponse(b"overloaded", status=503)
        with pytest.raises(APIError, match="overloaded"):
            io.cancel("relax-1")

    def test_cancel(self, kubernetes_io):
        delete = kubernetes_io._client.delete_namespaced_job
        assert kubernetes_io.cancel("relax-1").status == CancelStatus.SUCCESSFUL
        assert delete.call_args.args == ("relax-1", "jobs")
        assert delete.call_args.kwargs["propagation_policy"] == "Background"
        delete.side_effect = api_error(404)
        assert kubernetes_io.cancel("relax-1").status == CancelStatus.FAILED
        delete.side_effect = api_error(500)
        with pytest.raises(APIError, match="error 500"):
            kubernetes_io.cancel("relax-1")

    def test_get_job(self, kubernetes_io):
        read = kubernetes_io._client.read_namespaced_job
        read.return_value = make_job(
            conditions=[("FailureTarget", "True"), ("Failed", "True")],
            requests={"cpu": "60000m", "memory": "2Gi"},
        )
        job = kubernetes_io.get_job("relax-1")
        assert read.call_args.args == ("relax-1", "jobs")
        assert job.job_id == job.name == "relax-1"
        assert job.state == QState.FAILED
        assert job.state_reason == "Reason: the message"
        assert job.info.nodes == 1
        assert job.info.cpus == 60
        assert job.info.memory == 2 * 1024 * 1024
        assert job.info.time_limit == 3600

        read.return_value = make_job(requests={"cpu": "500m"})
        job = kubernetes_io.get_job("relax-1")
        assert job.state_reason is job.info.cpus is job.info.memory is None

        read.side_effect = api_error(404)
        assert kubernetes_io.get_job("relax-1") is None
        read.side_effect = api_error(403)
        with pytest.raises(APIError, match="error 403"):
            kubernetes_io.get_job("relax-1")

    @pytest.mark.parametrize(
        ("kwargs", "state"),
        [
            ({}, QState.QUEUED),
            ({"ready": 0, "conditions": [("Failed", "False")]}, QState.QUEUED),
            ({"ready": 1}, QState.RUNNING),
            ({"conditions": [("SuccessCriteriaMet", "True")]}, QState.RUNNING),
            ({"conditions": [("FailureTarget", "True")]}, QState.RUNNING),
            ({"conditions": [("Complete", "True")]}, QState.DONE),
            ({"conditions": [("Failed", "True")]}, QState.FAILED),
        ],
    )
    def test_states(self, kubernetes_io, kwargs, state):
        kubernetes_io._client.read_namespaced_job.return_value = make_job(**kwargs)
        assert kubernetes_io.get_job("relax-1").state == state

    def test_get_jobs_list(self, kubernetes_io):
        def ids(**kwargs):
            return [job.job_id for job in kubernetes_io.get_jobs_list(**kwargs)]

        list_jobs = kubernetes_io._client.list_namespaced_job
        list_jobs.return_value.items = [
            make_job("a"),
            make_job("b", ready=1),
            make_job("c", conditions=[("Complete", "True")]),
        ]
        assert ids(jobs=["c", "a", "missing"]) == ["a", "c"]
        assert list_jobs.call_args.args == ("jobs",)
        assert ids(jobs=["c", "a"], states=[QState.QUEUED]) == ["a"]
        assert ids() == ["a", "b"]
        assert ids(states=[QState.DONE]) == ["c"]

        with pytest.raises(NotImplementedError):
            kubernetes_io.get_jobs_list(user="me")
        with pytest.raises(NotImplementedError):
            kubernetes_io.get_jobs_list(queue="q")
        list_jobs.side_effect = api_error(500)
        with pytest.raises(APIError, match="error 500"):
            kubernetes_io.get_jobs_list()

    def test_create_client(self, monkeypatch):
        pytest.importorskip("kubernetes")
        from kubernetes import config

        def set_token(context, client_configuration):
            client_configuration.api_key = {"authorization": "Bearer token"}

        load_config = MagicMock(side_effect=set_token)
        monkeypatch.setattr(config, "load_kube_config", load_config)
        io = KubernetesIO(context="my-cluster", job_template=TEMPLATE)
        assert io._get_client() is io._get_client()
        load_config.assert_called_once()
        assert load_config.call_args.kwargs["context"] == "my-cluster"

        # the command that gets the token failed
        load_config.side_effect = None
        io._client = None
        with pytest.raises(APIError, match="No credentials"):
            io.submit("ls")

        load_config.side_effect = config.ConfigException("no context")
        io._client = None
        with pytest.raises(APIError, match="no context"):
            io.submit("ls")

    def test_missing_package(self, monkeypatch):
        monkeypatch.setitem(sys.modules, "kubernetes", None)
        io = KubernetesIO(job_template=TEMPLATE)
        with pytest.raises(ImportError, match=r"qtoolkit\[kubernetes\]"):
            io.submit("ls")
