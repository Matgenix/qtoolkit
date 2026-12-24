from qtoolkit.api.aws_batch import AWSBatchIO, AWSBatchState
from qtoolkit.api.base import BaseAPISchedulerIO
from qtoolkit.api.gcp_batch import GCPBatchIO, GCPBatchState
from qtoolkit.api.kubernetes import KubernetesIO

api_scheduler_mapping = {
    "aws_batch": AWSBatchIO,
    "gcp_batch": GCPBatchIO,
    "kubernetes": KubernetesIO,
}
