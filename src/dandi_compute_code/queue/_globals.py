import json
import pathlib
import re

import beartype

_AIND_EPHYS_PARAMS_REGISTRY_PATH = (
    pathlib.Path(__file__).parent.parent / "aind_ephys_pipeline" / "registries" / "registered_params.json"
)
_AIND_EPHYS_CONFIGS_REGISTRY_PATH = (
    pathlib.Path(__file__).parent.parent / "aind_ephys_pipeline" / "registries" / "registered_configs.json"
)
_LFP_PARAMS_REGISTRY_PATH = (
    pathlib.Path(__file__).parent.parent / "lfp_pipeline" / "registries" / "registered_params.json"
)
_RAW_ARRAY_DISPATCH_TEMPLATE_FILE_PATH = pathlib.Path(__file__).parent / "templates" / "array_dispatch_template.txt"
#: Prefix of the SLURM job name carried by every pipeline's array dispatcher.
_DISPATCH_JOB_NAME_PREFIX = "dc-dispatch"
#: The dispatch prefix used before the ``dc-`` rename. Dispatch directories formed before the
#: rename, and dispatchers still queued or running under the old name when it deploys, carry it.
#: :data:`_DISPATCH_DIRECTORY_RE` keeps matching it so in-flight capsules are not orphaned. Drop it
#: once no ``dandicompute-dispatch-*`` directory remains under any base directory's ``processing/``.
_LEGACY_DISPATCH_JOB_NAME_PREFIX = "dandicompute-dispatch"
#: Characters outside this set are replaced in a pipeline name to keep SLURM job names simple.
_DISPATCH_JOB_NAME_SANITIZE_RE = re.compile(r"[^A-Za-z0-9._-]+")
#: SLURM states in which a dispatcher still owns its array and must not be resubmitted.
_ACTIVE_SLURM_JOB_STATES = "PENDING,RUNNING,SUSPENDED,COMPLETING,CONFIGURING,RESIZING,REQUEUED"
#: Job ID line written by ``sbatch`` on a successful submission.
_SBATCH_JOB_ID_RE = re.compile(r"Submitted batch job (?P<job_id>\d+)")
#: One ``#SBATCH`` directive in a submission template. The separator is ``=`` or whitespace,
#: since the packaged templates use both.
_SBATCH_DIRECTIVE_RE = re.compile(r"^#SBATCH\s+--(?P<name>[A-Za-z-]+)(?:=|\s+)(?P<value>\S+)\s*$", re.MULTILINE)
#: A dispatch directory name, which carries its dispatcher's job name and when it was formed. Both
#: the current and the legacy dispatch prefix are accepted, so a directory left by a dispatcher
#: formed before the ``dc-`` rename is still recognized until it ages out and is cleaned.
_DISPATCH_DIRECTORY_RE = re.compile(
    rf"^(?P<job_name>(?:{_DISPATCH_JOB_NAME_PREFIX}|{_LEGACY_DISPATCH_JOB_NAME_PREFIX})-.+)"
    rf"-(?P<timestamp>\d{{8}}-\d{{6}})$"
)
#: How the timestamp in a dispatch directory name is written.
_DISPATCH_DIRECTORY_TIMESTAMP_FORMAT = "%Y%m%d-%H%M%S"
#: Directory under the base directory's ``processing/`` that holds every dispatcher's logs, manifests and
#: scripts. It mirrors where the Dandiset keeps its other dispatch-level records, alongside
#: ``derivatives/jobs.tsv``. Its name does not match a dispatch directory, so cleaning never
#: removes it.
_DISPATCH_LOG_DIRECTORY_RELATIVE_PATH = pathlib.PurePosixPath("derivatives", "logs")
# Packaged pipeline configuration, committed directly to this repo. This is the canonical
# source of truth for the queue's pipeline definitions. There is no local override for this
# file; see ``_load_pipeline_config``.
_PACKAGED_PIPELINE_CONFIGS_PATH = pathlib.Path(__file__).parent / "pipeline_configs.json"
_DURATION_PART_RE = re.compile(r"(?P<value>\d+(?:\.\d+)?)\s*(?P<unit>ms|s|m|h|d)\b")
#: The claim ID a dispatch task writes into a capsule's ``code/submitted_date-*`` marker.
_CLAIM_ID_RE = re.compile(r"\d+_\d+")
#: Release tags of the form ``v1.2.3``, optionally with a pre-release or build suffix.
_VERSION_TAG_RE = re.compile(r"v?\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.+-]+)?")
TEST_QUEUE_CONTENT_ID = "048d1ee9-83b7-491f-8f02-1ca615b1d455"
_QUALIFYING_AIND_CONTENT_IDS_URL = (
    "https://raw.githubusercontent.com/dandi-cache/qualifying-aind-content-ids/dist/"
    "derivatives/qualifying_aind_content_ids.jsonl.gz"
)
_QUALIFYING_LFP_CONTENT_IDS_URL = (
    "https://raw.githubusercontent.com/dandi-cache/qualifying-lfp-content-ids/dist/"
    "derivatives/qualifying_lfp_content_ids.jsonl.gz"
)


@beartype.beartype
def _load_registry(registry_path: pathlib.Path, /) -> dict:
    """Read a packaged registry file, falling back to an empty registry when it is unreadable."""
    try:
        registry: dict = json.loads(registry_path.read_text())
    except (OSError, json.JSONDecodeError):
        registry = {}
    return registry


#: Registered parameters per pipeline, keyed by the pipeline name used in job provenance.
_PARAMS_REGISTRIES: dict[str, dict] = {
    "aind+ephys": _load_registry(_AIND_EPHYS_PARAMS_REGISTRY_PATH),
    "lfp": _load_registry(_LFP_PARAMS_REGISTRY_PATH),
}

#: Registered configs per pipeline. The LFP pipeline has no config of its own.
_CONFIGS_REGISTRIES: dict[str, dict] = {"aind+ephys": _load_registry(_AIND_EPHYS_CONFIGS_REGISTRY_PATH)}
