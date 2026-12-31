from __future__ import annotations

import json
import re
import uuid
from typing import Any, cast

from qtoolkit.api.base import BaseAPISchedulerIO
from qtoolkit.core.data_objects import (
    BaseQResources,
    CancelResult,
    CancelStatus,
    QCloudResources,
    QJob,
    QJobInfo,
    QState,
    QSubState,
    SubmissionResult,
    SubmissionStatus,
)
from qtoolkit.core.exceptions import APIError

try:
    from google.api_core.exceptions import (
        AlreadyExists,
        Cancelled,
        ClientError,
        FailedPrecondition,
        GoogleAPIError,
        InvalidArgument,
        NotFound,
        ServerError,
    )
    from google.api_core.retry import Retry
    from google.auth.exceptions import GoogleAuthError
    from google.protobuf.json_format import ParseError  # type: ignore

    _GCP_ERRORS: tuple[type[Exception], ...] = (GoogleAPIError, GoogleAuthError)
    # A rejected request did not change anything and fails again if repeated
    # unchanged.
    _REJECTED_ERRORS: tuple[type[Exception], ...] = (
        FailedPrecondition,
        InvalidArgument,
        NotFound,
    )
    # With these errors of a submission, the job may have been created.
    _JOB_MAY_EXIST_ERRORS: tuple[type[Exception], ...] = (
        AlreadyExists,
        Cancelled,
        ServerError,
    )
except ModuleNotFoundError:
    _GCP_ERRORS = ()
    _REJECTED_ERRORS = ()
    _JOB_MAY_EXIST_ERRORS = ()


class GCPBatchState(QSubState):
    """Job states in Google Cloud Batch mapped to :class:`~qtoolkit.QState` values."""

    QUEUED = "QUEUED"
    SCHEDULED = "SCHEDULED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    DELETION_IN_PROGRESS = "DELETION_IN_PROGRESS"
    CANCELLATION_IN_PROGRESS = "CANCELLATION_IN_PROGRESS"
    CANCELLED = "CANCELLED"

    @property
    def qstate(self) -> QState:
        return _STATUS_MAPPING[self]  # type: ignore


_STATUS_MAPPING = {
    GCPBatchState.QUEUED: QState.QUEUED,
    GCPBatchState.SCHEDULED: QState.QUEUED,
    GCPBatchState.RUNNING: QState.RUNNING,
    GCPBatchState.SUCCEEDED: QState.DONE,
    GCPBatchState.FAILED: QState.FAILED,
    GCPBatchState.DELETION_IN_PROGRESS: QState.RUNNING,
    GCPBatchState.CANCELLATION_IN_PROGRESS: QState.RUNNING,
    GCPBatchState.CANCELLED: QState.FAILED,
}

# Lists of a job whose single items are merged instead of replaced.
_MERGED_LISTS = ("taskGroups", "runnables", "instances")


def generate_job_id(name: str) -> str:
    """Return a new Google Cloud Batch job ID that starts with ``name``.

    Job IDs are unique in a project and region, have at most 63 characters,
    start with a lowercase letter, and contain only lowercase letters, digits,
    and hyphens. Other characters of ``name`` are replaced with ``-``, and a
    random suffix is added.
    """
    name = re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
    if not name[:1].isalpha():
        name = f"job-{name}"
    return f"{name[:50].rstrip('-')}-{uuid.uuid4().hex[:12]}"


def _merge_job(base: dict[str, Any], extra: dict[str, Any]) -> dict[str, Any]:
    """Merge the job ``extra`` into the job ``base``.

    Dicts are merged key by key. ``taskGroups``, ``runnables``, and
    ``instances`` are merged if both lists have a single item. Other values of
    ``extra`` replace those of ``base``.
    """
    merged = dict(base)
    for key, value in extra.items():
        old = merged.get(key)
        if isinstance(old, dict) and isinstance(value, dict):
            merged[key] = _merge_job(old, value)
        elif (
            key in _MERGED_LISTS
            and isinstance(old, list)
            and isinstance(value, list)
            and len(old) == len(value) == 1
        ):
            merged[key] = [_merge_job(old[0], value[0])]
        else:
            merged[key] = value
    return merged


def _check_names(message: dict[str, Any], descriptor: Any) -> None:
    """Raise a ``ParseError`` for a name such as ``task_count``.

    The client accepts it, but :func:`_merge_job` does not merge ``task_count``
    with ``taskCount``.
    """
    fields = {field.json_name: field for field in descriptor.fields}
    for name, value in message.items():
        if name not in fields:
            json_name = descriptor.fields_by_name[name].json_name
            raise ParseError(f"Use the name {json_name} instead of {name}.")
        field = fields[name]
        # The keys of a map, for example of the labels, are chosen by the user.
        if field.message_type and not field.message_type.GetOptions().map_entry:
            for item in value if isinstance(value, list) else [value]:
                if isinstance(item, dict):
                    _check_names(item, field.message_type)


def _get_runnables(job: dict[str, Any]) -> list[dict[str, Any]]:
    """Return the runnables of the first task group, or an empty list."""
    task_groups = job.get("taskGroups") or [{}]
    return task_groups[0].get("taskSpec", {}).get("runnables") or []


class GCPBatchIO(BaseAPISchedulerIO):
    """Scheduler IO for single Google Cloud Batch container jobs.

    Google Cloud Batch has no job queues and no job definitions. Each request
    describes the whole job, so the image, the machine type, the GPUs, the
    provisioning model (Spot or standard), and the volumes are set in
    ``job_template``. The options of a job are merged into it: dicts key by key,
    and ``taskGroups``, ``runnables``, and ``instances`` item by item if both have
    a single item. Other lists are replaced. For example, this ``scheduler_kwargs`` of
    :class:`~qtoolkit.QCloudResources` runs one job on a standard VM if the
    template uses Spot VMs::

        {"allocationPolicy": {"instances": [{"policy": {"provisioningModel": "STANDARD"}}]}}

    The client uses the Application Default Credentials: the file set in
    ``GOOGLE_APPLICATION_CREDENTIALS``, the credentials created by
    ``gcloud auth application-default login``, or the service account of the VM
    where the code runs. See
    https://cloud.google.com/docs/authentication/application-default-credentials.

    The job ID is the job name, changed to the format of
    :func:`generate_job_id`, with a random suffix. A ``jobId`` in the options is
    used as the job name.

    ``vcpus`` and ``memory`` do not change a ``machineType`` set in
    ``job_template``. This machine type must have enough vCPUs and memory for the
    job.

    ``max_retries`` is the ``maxRetryCount`` of the task. The
    ``lifecyclePolicies`` of the template are kept. Without them, every failure
    counts for the retries, also if the job reached its ``time_limit``.

    :meth:`submit` with ``commands=None`` does not set the container command,
    so the job runs the ``commands`` of the options, the template, or the image.

    Parameters
    ----------
    project_id
        ID of the Google Cloud project.
    region
        Region of the jobs, for example ``us-central1``.
    job_template
        The options of all jobs, in the JSON format of the ``Job`` resource. See
        https://cloud.google.com/batch/docs/reference/rest/v1/projects.locations.jobs.
        It must have one task group with one container.
    default_job_name
        Job name used when none is provided in ``options``.
    shell_cmd
        Shell that runs the commands, see
        :class:`~qtoolkit.api.base.BaseAPISchedulerIO`.
    """

    job_id_regex: str | None = r"^[a-z]([a-z0-9-]{0,61}[a-z0-9])?$"

    def __init__(
        self,
        project_id: str,
        region: str,
        job_template: dict[str, Any] | None = None,
        default_job_name: str = "qtoolkit-job",
        shell_cmd: str | list[str] = "/bin/bash",
    ) -> None:
        super().__init__(shell_cmd=shell_cmd)
        self.project_id = project_id
        self.region = region
        self.job_template = job_template or {}
        self.default_job_name = default_job_name

    @property
    def _parent(self) -> str:
        return f"projects/{self.project_id}/locations/{self.region}"

    def _create_client(self) -> Any:
        """Create the Google Cloud Batch client.

        Raises
        ------
        APIError
            If the client cannot be created, for example without credentials.
        """
        try:
            from google.cloud import batch_v1
        except ImportError as exc:
            msg = (
                "GCPBatchIO needs google-cloud-batch. Install it with "
                "'pip install qtoolkit[gcp]'."
            )
            raise ImportError(msg) from exc
        try:
            return batch_v1.BatchServiceClient()
        except _GCP_ERRORS as exc:
            raise APIError(
                f"Failed to create the Google Cloud Batch client: {exc}"
            ) from exc

    @property
    def supported_qresources_keys(self) -> list[str]:
        return [
            "job_name",
            "vcpus",
            "memory",
            "time_limit",
            "max_retries",
            "environment",
            "scheduler_kwargs",
        ]

    def _convert_qresources(self, resources: BaseQResources) -> dict:
        resources = cast("QCloudResources", resources)

        payload: dict[str, Any] = {}
        task_spec: dict[str, Any] = {}
        compute_resource: dict[str, int] = {}

        if resources.job_name is not None:
            payload["jobId"] = resources.job_name
        if resources.vcpus is not None:
            compute_resource["cpuMilli"] = round(resources.vcpus * 1000)
        if resources.memory is not None:
            compute_resource["memoryMib"] = resources.memory
        if compute_resource:
            task_spec["computeResource"] = compute_resource
        if resources.time_limit is not None:
            task_spec["maxRunDuration"] = f"{resources.time_limit}s"
        if resources.max_retries is not None:
            if resources.max_retries > 10:
                raise ValueError("Google Cloud Batch supports at most 10 retries.")
            task_spec["maxRetryCount"] = resources.max_retries
        if resources.environment:
            task_spec["environment"] = {
                "variables": {str(k): str(v) for k, v in resources.environment.items()}
            }
        if task_spec:
            payload["taskGroups"] = [{"taskSpec": task_spec}]

        return _merge_job(payload, resources.scheduler_kwargs)

    def _submit(
        self, commands: str | list[str] | None, options: dict
    ) -> SubmissionResult:
        payload = _merge_job(self.job_template, options)
        job_id = generate_job_id(payload.pop("jobId", None) or self.default_job_name)

        task_groups = payload.get("taskGroups") or []
        if len(task_groups) != 1 or int(task_groups[0].get("taskCount", 1)) != 1:
            raise ValueError(
                "GCPBatchIO submits jobs with one task group and one task only."
            )
        runnables = _get_runnables(payload)
        if len(runnables) != 1 or "container" not in runnables[0]:
            raise ValueError(
                "Set one runnable with a container in the job_template of GCPBatchIO "
                "or in options."
            )
        if commands is not None:
            if any(
                "commands" in r.get("container", {}) for r in _get_runnables(options)
            ):
                raise ValueError(
                    "Pass the command either as commands or as commands of the "
                    "container in the options, not both."
                )
            command = {"container": {"commands": self.format_command(commands)}}
            payload = _merge_job(
                payload, {"taskGroups": [{"taskSpec": {"runnables": [command]}}]}
            )

        client = self._get_client()
        from google.cloud import batch_v1

        # If the answer is lost, create_job raises the same error as without a
        # connection or with expired credentials. This request finds the last two
        # before the job is sent.
        try:
            client.get_job(name=f"{self._parent}/jobs/{job_id}", retry=None)
        except ClientError:
            pass  # Google Cloud answered, for example that there is no such job.
        except _GCP_ERRORS as exc:
            raise APIError(
                f"Failed to submit the Google Cloud Batch job: {exc}"
            ) from exc

        try:
            job = batch_v1.Job.from_json(json.dumps(payload))
            _check_names(payload, batch_v1.Job.pb(job).DESCRIPTOR)
            client.create_job(parent=self._parent, job=job, job_id=job_id)
        except (ParseError, *_REJECTED_ERRORS) as exc:
            return SubmissionResult(status=SubmissionStatus("FAILED"), stderr=str(exc))
        except _JOB_MAY_EXIST_ERRORS as exc:
            return SubmissionResult(
                job_id=job_id,
                status=SubmissionStatus("JOB_ID_UNKNOWN"),
                stderr=str(exc),
            )
        except _GCP_ERRORS as exc:
            raise APIError(
                f"Failed to submit the Google Cloud Batch job: {exc}"
            ) from exc
        return SubmissionResult(job_id=job_id, status=SubmissionStatus("SUCCESSFUL"))

    def _cancel(self, job_id: str, reason: str | None = None) -> CancelResult:
        """Cancel a job. ``reason`` is not used, since the API does not take it."""
        client = self._get_client()
        try:
            # The client repeats get_job and list_jobs by default, but not cancel_job.
            client.cancel_job(
                name=f"{self._parent}/jobs/{job_id}", retry=Retry(timeout=60)
            )
        except _REJECTED_ERRORS as exc:
            return CancelResult(
                job_id=job_id, status=CancelStatus("FAILED"), stderr=str(exc)
            )
        except _GCP_ERRORS as exc:
            raise APIError(
                f"Failed to cancel Google Cloud Batch job {job_id}: {exc}"
            ) from exc
        return CancelResult(job_id=job_id, status=CancelStatus("SUCCESSFUL"))

    def _get_job(self, job_id: str) -> QJob | None:
        client = self._get_client()
        try:
            return self._parse_job(client.get_job(name=f"{self._parent}/jobs/{job_id}"))
        except _GCP_ERRORS as exc:
            if isinstance(exc, NotFound):
                return None
            raise APIError(
                f"Failed to get Google Cloud Batch job {job_id}: {exc}"
            ) from exc

    def _get_jobs_list(
        self,
        job_ids: list[str] | None = None,
        user: str | None = None,
        queue: str | None = None,
        states: list[QState] | None = None,
    ) -> list[QJob]:
        if user is not None or queue is not None:
            raise NotImplementedError(
                "Google Cloud Batch has no users and queues to filter the jobs by."
            )

        if job_ids is not None:
            # The API has no request that takes a list of job IDs.
            found = [self._get_job(job_id) for job_id in dict.fromkeys(job_ids)]
            jobs = [job for job in found if job is not None]
        else:
            if states is None:
                states = [QState("QUEUED"), QState("RUNNING")]
            client = self._get_client()
            try:
                jobs = [
                    self._parse_job(raw)
                    for raw in client.list_jobs(parent=self._parent)
                ]
            except _GCP_ERRORS as exc:
                raise APIError(
                    f"Failed to list the Google Cloud Batch jobs: {exc}"
                ) from exc
        if states is None:
            return jobs
        return [job for job in jobs if job.state in states]

    @staticmethod
    def _parse_job(raw: Any) -> QJob:
        """Convert a ``google.cloud.batch_v1.Job`` to a ``QJob``."""
        job_id = raw.name.rsplit("/", 1)[-1]
        try:
            sub_state: GCPBatchState | None = GCPBatchState(
                # The client returns an int for a state that it does not know.
                getattr(raw.status.state, "name", None)
            )
            state = sub_state.qstate
        except ValueError:
            sub_state = None
            state = QState("UNDETERMINED")

        # The last event says why a job failed, e.g. the exit code of the task.
        events = sorted(raw.status.status_events, key=lambda event: event.event_time)
        run_duration = raw.status.run_duration

        info = QJobInfo(nodes=1)
        if raw.task_groups:
            task_spec = raw.task_groups[0].task_spec
            cpus, rest = divmod(task_spec.compute_resource.cpu_milli, 1000)
            # QJobInfo.cpus is int-only, so fractional vCPUs map to None.
            info.cpus = cpus if cpus and not rest else None
            info.memory = task_spec.compute_resource.memory_mib * 1024 or None
            if task_spec.max_run_duration:
                info.time_limit = int(task_spec.max_run_duration.total_seconds())

        return QJob(
            name=job_id,
            job_id=job_id,
            state=state,
            sub_state=sub_state,
            info=info,
            runtime=int(run_duration.total_seconds()) if run_duration else None,
            state_reason=(events[-1].description or None) if events else None,
        )
