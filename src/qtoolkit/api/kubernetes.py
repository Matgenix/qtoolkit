from __future__ import annotations

from typing import Any, cast

from qtoolkit.api.base import BaseAPISchedulerIO, generate_job_id, merge_job
from qtoolkit.core.data_objects import (
    BaseQResources,
    CancelResult,
    CancelStatus,
    QCloudResources,
    QJob,
    QJobInfo,
    QState,
    SubmissionResult,
    SubmissionStatus,
)
from qtoolkit.core.exceptions import APIError

try:
    from kubernetes.client.exceptions import ApiException
    from urllib3.exceptions import ConnectTimeoutError, HTTPError

    # Recent versions of the client raise a ValueError if a job has a wrong format.
    _KUBERNETES_ERRORS: tuple[type[Exception], ...] = (
        ApiException,
        HTTPError,
        ValueError,
    )
except ModuleNotFoundError:
    _KUBERNETES_ERRORS = ()

# Lists of a job that are merged instead of replaced, see merge_job.
_LIST_KEYS = {
    "containers": None,
    "env": "name",
    "volumes": "name",
    "volumeMounts": "mountPath",
}
# Timeout in seconds of the requests. The client has none by default.
_REQUEST_TIMEOUT = 30


def _is_rejected(exc: Exception) -> bool:
    """Return whether the request itself was rejected.

    A rejected request did not change anything and fails again if repeated
    unchanged. A job with a wrong format is not sent and raises a ``ValueError``.
    """
    return isinstance(exc, ValueError) or getattr(exc, "status", None) in (
        400,
        404,
        422,
    )


def _job_may_exist(exc: Any) -> bool:
    """Return whether a failed submission may have created the job.

    This is the case for server errors and if the connection was lost after the
    request was sent. SSL and proxy errors also count, since they can come before
    or after that. The status is 409 if a proxy sent the request again and the
    first one had created the job.
    """
    if isinstance(exc, HTTPError):
        # If the connection failed, the client raises a MaxRetryError with this reason.
        return not isinstance(getattr(exc, "reason", None), ConnectTimeoutError)
    return exc.status == 409 or exc.status >= 500


def _escape(value: str) -> str:
    """Escape ``$``, since Kubernetes replaces ``$(NAME)`` and ``$$``."""
    return value.replace("$", "$$")


def _get_containers(job: dict[str, Any]) -> list[dict[str, Any]]:
    """Return the containers of a job, or an empty list if it has none."""
    pod_template = job.get("spec", {}).get("template", {})
    return pod_template.get("spec", {}).get("containers") or []


class KubernetesIO(BaseAPISchedulerIO):
    """Scheduler IO for single-pod Kubernetes Jobs.

    It works with any Kubernetes cluster, for example Amazon EKS and Google GKE.
    Each request describes the whole Job, so the image, the volumes, the machine
    type, and the handling of failed pods are set in ``job_template``. The
    options of a job are merged into it: dicts key by key, ``containers`` if both
    have a single item, ``env`` and ``volumes`` by ``name``, and ``volumeMounts``
    by ``mountPath``. Other lists are replaced. For example, this
    ``scheduler_kwargs`` of :class:`~qtoolkit.QCloudResources` runs one job on a
    given machine type::

        {
            "spec": {
                "template": {
                    "spec": {
                        "nodeSelector": {"node.kubernetes.io/instance-type": "c7a.16xlarge"}
                    }
                }
            }
        }

    The client uses the kubeconfig files set in ``KUBECONFIG``, or
    ``~/.kube/config``. See
    https://kubernetes.io/docs/concepts/configuration/organize-cluster-access-kubeconfig/.

    The job ID is the name of the Job. It is the job name, changed to the format
    of :func:`~qtoolkit.api.base.generate_job_id`, with a random suffix.

    :meth:`submit` with ``commands=None`` does not set the ``args`` of the
    container, so the job runs the command of the options, the template, or the
    image.

    ``vcpus`` is the CPU request of the container, without a limit. ``memory`` is
    its request and its limit. ``gpus`` is the request and the limit of
    ``nvidia.com/gpu``.

    ``time_limit`` is the ``activeDeadlineSeconds`` of the pod. It includes the
    download of the image, but not the time spent waiting for a node. Without a
    time limit, a job whose image cannot be downloaded stays ``QUEUED`` and keeps
    its node.

    ``max_retries`` is the ``backoffLimit`` of the Job. If it is not set here or
    in the template, Kubernetes uses 6 retries. A job that reached its time limit
    is also retried, unless the ``podFailurePolicy`` of the template ends it. With
    the ``restartPolicy`` ``Never``, each retry has the full time limit.

    :meth:`cancel` deletes the Job and its pod.

    Parameters
    ----------
    namespace
        Namespace of the jobs.
    job_template
        The options of all jobs, in the JSON format of the ``Job`` resource. See
        https://kubernetes.io/docs/reference/kubernetes-api/batch/job-v1/.
        It must have one container and the ``restartPolicy`` ``Never`` or
        ``OnFailure``.
    context
        Context of the kubeconfig. ``None`` uses the current context. Set it if
        ``KUBECONFIG`` has several files, since the current context then depends
        on the version of the client.
    default_job_name
        Job name used when none is provided in ``options``.
    shell_cmd
        Shell that runs the commands, see
        :class:`~qtoolkit.api.base.BaseAPISchedulerIO`.
    """

    job_id_regex: str | None = r"^[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?$"

    def __init__(
        self,
        namespace: str = "default",
        job_template: dict[str, Any] | None = None,
        context: str | None = None,
        default_job_name: str = "qtoolkit-job",
        shell_cmd: str | list[str] = "/bin/bash",
    ) -> None:
        super().__init__(shell_cmd=shell_cmd)
        self.namespace = namespace
        self.job_template = job_template or {}
        self.context = context
        self.default_job_name = default_job_name

    def _create_client(self) -> Any:
        """Create the Kubernetes client for Jobs.

        Raises
        ------
        APIError
            If the kubeconfig file, the context, or the credentials are not found.
        """
        try:
            from kubernetes import client, config
            from urllib3.util import Retry
        except ImportError as exc:
            msg = (
                "KubernetesIO needs the kubernetes package. Install it with "
                "'pip install qtoolkit[kubernetes]'."
            )
            raise ImportError(msg) from exc
        configuration = client.Configuration()
        # By default, a request is sent again after SSL and proxy errors. The second
        # answer then hides that the first request may have created the job.
        # A request that does not create a job is sent again after a server error.
        configuration.retries = Retry(
            3, other=0, status_forcelist=(500, 502, 503, 504), raise_on_status=False
        )
        try:
            config.load_kube_config(
                context=self.context, client_configuration=configuration
            )
        except config.ConfigException as exc:
            raise APIError(f"Failed to create the Kubernetes client: {exc}") from exc
        # If the command that gets the token fails, load_kube_config only logs the
        # error.
        if not (configuration.api_key or configuration.cert_file):
            raise APIError("No credentials found for the Kubernetes cluster.")
        return client.BatchV1Api(client.ApiClient(configuration))

    @property
    def supported_qresources_keys(self) -> list[str]:
        return [
            "job_name",
            "vcpus",
            "memory",
            "gpus",
            "time_limit",
            "max_retries",
            "environment",
            "scheduler_kwargs",
        ]

    def _convert_qresources(self, resources: BaseQResources) -> dict:
        resources = cast("QCloudResources", resources)

        payload: dict[str, Any] = {}
        job_spec: dict[str, Any] = {}
        pod_spec: dict[str, Any] = {}
        container: dict[str, Any] = {}
        requests: dict[str, str] = {}
        limits: dict[str, str] = {}

        if resources.job_name is not None:
            payload["metadata"] = {"name": resources.job_name}
        if resources.vcpus is not None:
            requests["cpu"] = f"{round(resources.vcpus * 1000)}m"
        if resources.memory is not None:
            requests["memory"] = limits["memory"] = f"{resources.memory}Mi"
        if resources.gpus is not None:
            requests["nvidia.com/gpu"] = limits["nvidia.com/gpu"] = str(resources.gpus)
        if requests:
            container["resources"] = {"requests": requests, "limits": limits}
        if resources.environment:
            container["env"] = [
                {"name": str(k), "value": _escape(str(v))}
                for k, v in resources.environment.items()
            ]
        if container:
            pod_spec["containers"] = [container]
        if resources.time_limit is not None:
            pod_spec["activeDeadlineSeconds"] = resources.time_limit
        if pod_spec:
            job_spec["template"] = {"spec": pod_spec}
        if resources.max_retries is not None:
            job_spec["backoffLimit"] = resources.max_retries
        if job_spec:
            payload["spec"] = job_spec

        return merge_job(payload, resources.scheduler_kwargs, _LIST_KEYS)

    def _submit(
        self, commands: str | list[str] | None, options: dict
    ) -> SubmissionResult:
        payload = merge_job(self.job_template, options, _LIST_KEYS)
        name = payload.get("metadata", {}).get("name") or self.default_job_name
        job_id = generate_job_id(name)
        payload = merge_job(payload, {"metadata": {"name": job_id}}, _LIST_KEYS)

        spec = payload.get("spec", {})
        if spec.get("parallelism", 1) != 1 or spec.get("completions", 1) != 1:
            raise ValueError("KubernetesIO submits jobs with one pod only.")
        if len(_get_containers(payload)) != 1:
            raise ValueError(
                "Set one container in the job_template of KubernetesIO or in options."
            )
        if commands is not None:
            if any("args" in container for container in _get_containers(options)):
                raise ValueError(
                    "Pass the command either as commands or as args of the "
                    "container in the options, not both."
                )
            container = {
                "args": [_escape(arg) for arg in self.format_command(commands)]
            }
            payload = merge_job(
                payload,
                {"spec": {"template": {"spec": {"containers": [container]}}}},
                _LIST_KEYS,
            )

        client = self._get_client()
        try:
            # The client does not parse the answer of a successful request. An
            # unreadable answer then does not raise a ValueError.
            answer = client.create_namespaced_job(
                self.namespace,
                payload,
                field_validation="Strict",
                _request_timeout=_REQUEST_TIMEOUT,
                _preload_content=False,
            ).data
        except _KUBERNETES_ERRORS as exc:
            if _is_rejected(exc):
                return SubmissionResult(
                    status=SubmissionStatus("FAILED"), stderr=str(exc)
                )
            if _job_may_exist(exc):
                return SubmissionResult(
                    job_id=job_id,
                    status=SubmissionStatus("JOB_ID_UNKNOWN"),
                    stderr=str(exc),
                )
            raise APIError(f"Failed to submit the Kubernetes Job: {exc}") from exc
        if job_id.encode() not in answer:
            return SubmissionResult(
                job_id=job_id,
                status=SubmissionStatus("JOB_ID_UNKNOWN"),
                stderr=f"The answer of Kubernetes does not contain the Job {job_id}.",
            )
        return SubmissionResult(job_id=job_id, status=SubmissionStatus("SUCCESSFUL"))

    def _cancel(self, job_id: str, reason: str | None = None) -> CancelResult:
        """Delete a job. ``reason`` is not used, since the API does not take it."""
        client = self._get_client()
        try:
            # By default the pod of a deleted Job is kept and continues to run.
            client.delete_namespaced_job(
                job_id,
                self.namespace,
                propagation_policy="Background",
                _request_timeout=_REQUEST_TIMEOUT,
            )
        except _KUBERNETES_ERRORS as exc:
            if _is_rejected(exc):
                return CancelResult(
                    job_id=job_id, status=CancelStatus("FAILED"), stderr=str(exc)
                )
            raise APIError(f"Failed to delete Kubernetes Job {job_id}: {exc}") from exc
        return CancelResult(job_id=job_id, status=CancelStatus("SUCCESSFUL"))

    def _get_job(self, job_id: str) -> QJob | None:
        client = self._get_client()
        try:
            return self._parse_job(
                client.read_namespaced_job(
                    job_id, self.namespace, _request_timeout=_REQUEST_TIMEOUT
                )
            )
        except _KUBERNETES_ERRORS as exc:
            if getattr(exc, "status", None) == 404:
                return None
            raise APIError(f"Failed to get Kubernetes Job {job_id}: {exc}") from exc

    def _get_jobs_list(
        self,
        job_ids: list[str] | None = None,
        user: str | None = None,
        queue: str | None = None,
        states: list[QState] | None = None,
    ) -> list[QJob]:
        if user is not None or queue is not None:
            raise NotImplementedError(
                "Kubernetes has no users and queues to filter the jobs by."
            )

        client = self._get_client()
        try:
            raw_jobs = client.list_namespaced_job(
                self.namespace, _request_timeout=_REQUEST_TIMEOUT
            ).items
        except _KUBERNETES_ERRORS as exc:
            raise APIError(f"Failed to list the Kubernetes Jobs: {exc}") from exc

        jobs = [self._parse_job(raw) for raw in raw_jobs]
        if job_ids is not None:
            jobs = [job for job in jobs if job.job_id in job_ids]
        elif states is None:
            states = [QState("QUEUED"), QState("RUNNING")]
        if states is None:
            return jobs
        return [job for job in jobs if job.state in states]

    @staticmethod
    def _parse_job(raw: Any) -> QJob:
        """Convert a ``kubernetes.client.V1Job`` to a ``QJob``.

        A Job whose container has just ended is ``QUEUED`` for a few seconds, until
        Kubernetes updates the conditions of the Job.
        """
        from kubernetes.utils import parse_quantity

        conditions = {
            condition.type: condition
            for condition in raw.status.conditions or []
            if condition.status == "True"
        }
        if "Complete" in conditions:
            state = QState("DONE")
        elif "Failed" in conditions:
            state = QState("FAILED")
        elif (
            raw.status.ready
            # The result is known, but the pod has not stopped yet.
            or "SuccessCriteriaMet" in conditions
            or "FailureTarget" in conditions
        ):
            state = QState("RUNNING")
        else:
            state = QState("QUEUED")

        pod_spec = raw.spec.template.spec
        resources = pod_spec.containers[0].resources
        requests = (resources and resources.requests) or {}
        info = QJobInfo(nodes=1, time_limit=pod_spec.active_deadline_seconds)
        cpus = parse_quantity(requests.get("cpu", 0))
        # QJobInfo.cpus is int-only, so fractional vCPUs map to None.
        info.cpus = int(cpus) if cpus and cpus == int(cpus) else None
        info.memory = int(parse_quantity(requests.get("memory", 0)) / 1024) or None

        failed = conditions.get("Failed")
        return QJob(
            name=raw.metadata.name,
            job_id=raw.metadata.name,
            state=state,
            info=info,
            state_reason=f"{failed.reason}: {failed.message}" if failed else None,
        )
