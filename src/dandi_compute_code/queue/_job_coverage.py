"""
Counting how many of a pipeline's qualifying assets have been processed.

The figures behind :meth:`~._pipeline_queue.PipelineQueue.summarize_job_coverage`, which reads
the inputs from the network. Everything here works on content IDs already in memory.
"""

import collections
import logging

import beartype

_log = logging.getLogger(__name__)


@beartype.beartype
def _group_content_ids_by_dandiset(
    *, content_ids: list[str], content_id_to_dandiset_path: dict[str, dict[str, str]]
) -> dict[str, set[str]]:
    """
    Group *content_ids* by source Dandiset, sorted by Dandiset ID.

    An asset used in several Dandisets belongs to the first one listed, as it does when its job
    capsule is formed. A content ID that maps to no Dandiset can get no capsule and is left out.
    """
    content_ids_by_dandiset: dict[str, set[str]] = collections.defaultdict(set)
    unmapped_content_ids = set()
    for content_id in content_ids:
        dandiset_path = content_id_to_dandiset_path.get(content_id)
        if not dandiset_path:
            unmapped_content_ids.add(content_id)
            continue
        content_ids_by_dandiset[next(iter(dandiset_path))].add(content_id)
    if unmapped_content_ids:
        _log.warning("Left out %d qualifying content IDs that map to no Dandiset", len(unmapped_content_ids))
    return dict(sorted(content_ids_by_dandiset.items()))


@beartype.beartype
def _count_job_coverage(
    *,
    qualifying_content_ids: set[str],
    successful_content_ids: set[str],
    successful_content_ids_by_params: dict[str, set[str]],
) -> dict:
    """The coverage figures of one set of qualifying assets, a single Dandiset's or all of them."""
    counts = {
        "qualifying": len(qualifying_content_ids),
        "successful": len(qualifying_content_ids & successful_content_ids),
        "successful_by_params": {
            params_key: len(qualifying_content_ids & content_ids)
            for params_key, content_ids in successful_content_ids_by_params.items()
        },
    }
    return counts
