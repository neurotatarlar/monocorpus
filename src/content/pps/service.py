"""Postpostprocess extracted markdown archives and upload updates to S3."""

from dataclasses import dataclass, field
from datetime import datetime
from collections import Counter
from typing import Any, Dict, List, Optional, Tuple
import hashlib
import json
import os
import re
import shutil
import tempfile
import zipfile
from urllib.parse import urlparse

import mdformat
from rich import print
from rich.progress import Progress, BarColumn, TextColumn, TimeElapsedColumn
from sqlalchemy import select, func

from dirs import Dirs
from models import Document
from .text import (
    mask_math_segments,
    normalize_mixed_script_lookalikes,
    restore_math_segments,
    truncate_underscore_runs,
)
from content.postprocess_text import repair_inline_escaped_footnote_defs
from integrations.s3 import create_session, upload_file
from core.paths import get_in_workdir
from core.db import get_session
from core.config import read_config


TOC_MARKER_RE = re.compile(r"<!--\s*mdformat-toc start --no-anchors\s*-->")
REPLACEMENT_CHAR_RE = re.compile(r"\uFFFD+")
H1_LINE_RE = re.compile(r"^#\s+")
FENCE_RE = re.compile(r"^(?P<fence>`{3,}|~{3,})")
FOOTNOTE_DEF_RE = re.compile(r"^\[\^([^\]]+)\]:")
FOOTNOTE_REF_RE = re.compile(r"\[\^([^\]]+)\]")
STRICT_FOOTNOTE_REF_RE = re.compile(r"(?<!\\)\[\^([^\]\\]+)\]")
TATAR_LETTERS = set("әөүҗңһӘӨҮҖҢҺäöüñğşçıÄÖÜÑĞŞÇI")
FASTTEXT_LABEL_TATAR = "__label__tat"
FASTTEXT_MODEL_ENV = "FASTTEXT_LID_PATH"
_FASTTEXT_MODEL = None
MIXED_SCRIPT_DEBUG_LINE_LIMIT = 5
MIXED_SCRIPT_DEBUG_CHAR_LIMIT = 10
MIXED_SCRIPT_DEBUG_CONTEXT = 24
REPAIR_PREVIEW_LINE_LIMIT = 6
REPAIR_PREVIEW_CHAR_LIMIT = 240
REPEATED_BLOCK_DETAIL_LIMIT = 20
REPEATED_BLOCK_PREVIEW_LIMIT = 180

@dataclass
class PpsStats:
    processed: int = 0
    changed: int = 0
    unchanged: int = 0
    downloaded: int = 0
    backup_created: int = 0
    read_errors: int = 0
    download_errors: int = 0
    upload_errors: int = 0
    write_errors: int = 0
    issue_counts: Dict[str, int] = field(default_factory=dict)
    issue_docs: Dict[str, List[str]] = field(default_factory=dict)
    errors: List[Dict[str, str]] = field(default_factory=list)
    repair_candidates: List[Dict[str, Any]] = field(default_factory=list)
    applied_repairs: List[Dict[str, Any]] = field(default_factory=list)
    skipped_repairs: List[Dict[str, Any]] = field(default_factory=list)
    repeated_blocks: List[Dict[str, Any]] = field(default_factory=list)
    requested_md5s: List[str] = field(default_factory=list)
    missing_requested_md5s: List[str] = field(default_factory=list)

    def add_issue(self, name: str, count: int = 1) -> None:
        self.issue_counts[name] = self.issue_counts.get(name, 0) + count

    def add_issue_doc(self, name: str, md5: str) -> None:
        if name not in self.issue_docs:
            self.issue_docs[name] = []
        if md5 not in self.issue_docs[name]:
            self.issue_docs[name].append(md5)

    def add_error(self, md5: str, stage: str, error: str) -> None:
        self.errors.append({"md5": md5, "stage": stage, "error": error})


def run(
    force_download: bool,
    report_path: Optional[str],
    *,
    md5: Optional[str] = None,
    md5s: Optional[List[str]] = None,
    fix_inline_footnotes: bool = False,
    check_repeated_paragraphs: bool = False,
    apply: bool = False,
    max_updates: int = 100,
) -> None:
    """Run postpostprocessing for all documents with extracted content."""
    if md5 and md5s:
        raise ValueError("Use either md5 or md5s, not both.")
    if apply and not fix_inline_footnotes:
        raise ValueError("--apply requires --fix-inline-footnotes.")
    if max_updates <= 0:
        raise ValueError("max_updates must be greater than zero.")

    config = read_config()
    s3client = create_session(config)
    stats = PpsStats()
    content_bucket = config["yandex"]["cloud"]["bucket"]["content"]

    if not report_path:
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        report_path = get_in_workdir(Dirs.LOGS, file=f"pps_report_{timestamp}.json")

    filters = [
        Document.content_url.is_not(None),
        Document.mime_type == "application/pdf",
    ]
    selected_md5s: Optional[List[str]] = None
    if md5:
        selected_md5s = [md5]
        filters.append(Document.md5 == md5)
    elif md5s:
        selected_md5s = sorted(set(md5s))
        filters.append(Document.md5.in_(selected_md5s))
    if selected_md5s:
        stats.requested_md5s = selected_md5s

    with get_session() as session:
        total = session.scalar(select(func.count()).select_from(Document).where(*filters))

        if not total:
            if selected_md5s:
                stats.missing_requested_md5s = selected_md5s
            print("No documents with content_url to process.")
            _write_report(report_path, stats)
            print(f"Report saved to {report_path}")
            return

        stmt = (
            select(Document)
            .where(*filters)
            .order_by(Document.md5.asc())
            .execution_options(stream_results=True)
        )
        if selected_md5s:
            found_md5s = set(
                session.scalars(select(Document.md5).where(*filters)).all()
            )
            stats.missing_requested_md5s = sorted(set(selected_md5s) - found_md5s)
        docs = session.scalars(stmt).yield_per(200)

        with Progress(
            TextColumn("[progress.description]{task.description}"),
            BarColumn(),
            TextColumn("{task.completed}/{task.total}"),
            TimeElapsedColumn(),
        ) as progress:
            task_id = progress.add_task("Postpostprocessing docs", total=total)
            for doc in docs:
                _process_doc(
                    doc,
                    config,
                    s3client,
                    content_bucket,
                    force_download,
                    stats,
                    fix_inline_footnotes=fix_inline_footnotes,
                    check_repeated_paragraphs=check_repeated_paragraphs,
                    apply=apply,
                    max_updates=max_updates,
                )
                progress.advance(task_id, 1)

    _write_report(report_path, stats)
    _print_summary(report_path, stats)


def _process_doc(
    doc,
    config,
    s3client,
    content_bucket,
    force_download: bool,
    stats: PpsStats,
    *,
    fix_inline_footnotes: bool = False,
    check_repeated_paragraphs: bool = False,
    apply: bool = False,
    max_updates: int = 100,
) -> None:
    stats.processed += 1
    md5 = doc.md5

    try:
        local_zip, bucket, key = _ensure_local_zip(
            doc, config, s3client, content_bucket, force_download, stats
        )
    except Exception as e:
        stats.download_errors += 1
        stats.add_error(md5, "download", str(e))
        return

    try:
        content, md_name = _read_markdown_from_zip(local_zip, md5)
    except Exception as e:
        stats.read_errors += 1
        stats.add_error(md5, "read", str(e))
        return

    report_issues = _check_missing_footnotes(content)
    if check_repeated_paragraphs:
        repeated_scan = _scan_repeated_paragraph_blocks(content)
        if repeated_scan["match_count"]:
            report_issues["repeated_paragraph_blocks"] = repeated_scan[
                "match_count"
            ]
            stats.repeated_blocks.append(
                {
                    "md5": md5,
                    "match_count": repeated_scan["match_count"],
                    "details_truncated": repeated_scan["details_truncated"],
                    "match_summary": repeated_scan["summary"],
                    "matches": repeated_scan["matches"],
                }
            )
    for name, count in report_issues.items():
        stats.add_issue(name, count)
        stats.add_issue(f"{name}_docs", 1)
        stats.add_issue_doc(name, md5)

    if fix_inline_footnotes:
        repair = _validate_inline_footnote_repair(content)
        if repair is not None:
            candidate = {
                "md5": md5,
                "repair_count": repair["repair_count"],
                "footnote_ids": repair["footnote_ids"],
                "valid": repair["valid"],
                "validation_errors": repair["validation_errors"],
                "missing_before": repair["missing_before"],
                "missing_after": repair["missing_after"],
                "preview": repair["preview"],
            }
            stats.repair_candidates.append(candidate)
            stats.add_issue(
                "inline_escaped_footnote_candidates", repair["repair_count"]
            )
            stats.add_issue("inline_escaped_footnote_candidate_docs", 1)
            stats.add_issue_doc("inline_escaped_footnote_candidates", md5)

            if not repair["valid"]:
                stats.skipped_repairs.append(
                    {"md5": md5, "reason": "validation_failed"}
                )
                stats.add_error(
                    md5,
                    "validation",
                    "; ".join(repair["validation_errors"]),
                )
                stats.unchanged += 1
                return

            stats.add_issue(
                "inline_escaped_footnote_validated", repair["repair_count"]
            )
            stats.add_issue("inline_escaped_footnote_validated_docs", 1)
            if not apply:
                stats.unchanged += 1
                return
            if len(stats.applied_repairs) >= max_updates:
                stats.skipped_repairs.append(
                    {"md5": md5, "reason": "update_limit"}
                )
                stats.unchanged += 1
                return

            _apply_validated_footnote_repair(
                doc=doc,
                local_zip=local_zip,
                md_name=md_name,
                new_content=repair["new_content"],
                repair=repair,
                bucket=bucket,
                key=key,
                s3client=s3client,
                stats=stats,
            )
            return
        stats.unchanged += 1
        return

    new_content, issues = _apply_rules(content)
    if not issues and new_content == content:
        stats.unchanged += 1
        return
    formatted = _format_markdown(new_content)
    # mdformat expands underscore-only lines; re-truncate after formatting.
    formatted, post_truncated = truncate_underscore_runs(formatted)
    if post_truncated:
        issues["underscore_runs_truncated"] = issues.get("underscore_runs_truncated", 0) + post_truncated
    new_content = formatted
    
    backup_path = _backup_path(local_zip)
    try:
        if not os.path.exists(backup_path):
            shutil.copy2(local_zip, backup_path)
            stats.backup_created += 1
    except Exception as e:
        stats.write_errors += 1
        stats.add_error(md5, "backup", str(e))
        return

    try:
        _write_zip_with_updated_md(local_zip, md_name, new_content)
    except Exception as e:
        stats.write_errors += 1
        stats.add_error(md5, "write", str(e))
        return

    try:
        upload_file(local_zip, bucket, key, s3client, skip_if_exists=False)
    except Exception as e:
        stats.upload_errors += 1
        stats.add_error(md5, "upload", str(e))
        return

    stats.changed += 1
    for name, count in issues.items():
        stats.add_issue(name, count)
        stats.add_issue(f"{name}_docs", 1)
        stats.add_issue_doc(name, md5)


def _log_mixed_script_debug(doc, replaced: int, before: str, after: str) -> None:
    """Print compact mixed-script replacement examples for manual review."""
    print(
        f"[yellow]Mixed-script match detected[/yellow] md5={doc.md5} "
        f"replacements={replaced} ya_path={getattr(doc, 'ya_path', None)}"
    )
    char_changes = _collect_char_replacements(
        before,
        after,
        limit=MIXED_SCRIPT_DEBUG_CHAR_LIMIT,
        context=MIXED_SCRIPT_DEBUG_CONTEXT,
    )
    if char_changes:
        print("[yellow]First replacements:[/yellow]")
        for line_no, col_no, old_ch, new_ch, old_ctx, new_ctx in char_changes:
            print(
                f"  line {line_no}, col {col_no}: {old_ch!r} -> {new_ch!r}\n"
                f"    before: {old_ctx}\n"
                f"    after:  {new_ctx}"
            )
        return

    changes = _collect_line_changes(before, after, limit=MIXED_SCRIPT_DEBUG_LINE_LIMIT)
    if not changes:
        print("[yellow]No diff preview available.[/yellow]")
        return
    print("[yellow]Changed lines:[/yellow]")
    for idx, old_line, new_line in changes:
        print(f"  line {idx} before: {old_line}")
        print(f"  line {idx} after:  {new_line}")


def _collect_line_changes(before: str, after: str, limit: int) -> List[Tuple[int, str, str]]:
    """Return the first changed lines between two texts."""
    changes: List[Tuple[int, str, str]] = []
    before_lines = before.splitlines()
    after_lines = after.splitlines()
    max_len = max(len(before_lines), len(after_lines))
    for idx in range(max_len):
        old_line = before_lines[idx] if idx < len(before_lines) else ""
        new_line = after_lines[idx] if idx < len(after_lines) else ""
        if old_line != new_line:
            changes.append((idx + 1, old_line, new_line))
            if len(changes) >= limit:
                break
    return changes


def _collect_char_replacements(
    before: str, after: str, limit: int, context: int
) -> List[Tuple[int, int, str, str, str, str]]:
    """Return the first changed characters with compact surrounding context."""
    changes: List[Tuple[int, int, str, str, str, str]] = []
    before_lines = before.splitlines()
    after_lines = after.splitlines()
    max_len = max(len(before_lines), len(after_lines))

    for line_idx in range(max_len):
        old_line = before_lines[line_idx] if line_idx < len(before_lines) else ""
        new_line = after_lines[line_idx] if line_idx < len(after_lines) else ""
        if old_line == new_line:
            continue

        width = max(len(old_line), len(new_line))
        for col_idx in range(width):
            old_ch = old_line[col_idx] if col_idx < len(old_line) else ""
            new_ch = new_line[col_idx] if col_idx < len(new_line) else ""
            if old_ch == new_ch:
                continue
            start = max(0, col_idx - context)
            end = col_idx + context + 1
            old_ctx = old_line[start:end]
            new_ctx = new_line[start:end]
            changes.append(
                (line_idx + 1, col_idx + 1, old_ch, new_ch, old_ctx, new_ctx)
            )
            if len(changes) >= limit:
                return changes

    return changes


def _validate_inline_footnote_repair(text: str) -> Optional[Dict[str, Any]]:
    """Build and validate a conservative inline-footnote repair candidate."""
    new_text, repair_count = repair_inline_escaped_footnote_defs(text)
    if not repair_count:
        return None

    refs_before, defs_before = _footnote_state(text)
    refs_after, defs_after = _footnote_state(new_text)
    added_defs = sorted(defs_after - defs_before, key=_footnote_id_sort_key)
    missing_before = set(refs_before) - defs_before
    missing_after = set(refs_after) - defs_after
    validation_errors = []

    if refs_before != refs_after:
        validation_errors.append("footnote references changed")
    if len(added_defs) != repair_count:
        validation_errors.append(
            "added definition count does not match repair count"
        )
    if not set(added_defs).issubset(missing_before):
        validation_errors.append("repair added a definition that was not missing")
    if missing_after != missing_before - set(added_defs):
        validation_errors.append("missing footnote set changed unexpectedly")

    second_pass, second_count = repair_inline_escaped_footnote_defs(new_text)
    if second_count or second_pass != new_text:
        validation_errors.append("repair is not idempotent")

    try:
        _validate_markdown(new_text)
    except Exception as exc:
        validation_errors.append(f"markdown validation failed: {exc}")

    return {
        "new_content": new_text,
        "repair_count": repair_count,
        "footnote_ids": added_defs,
        "missing_before": sorted(missing_before, key=_footnote_id_sort_key),
        "missing_after": sorted(missing_after, key=_footnote_id_sort_key),
        "preview": _repair_preview(text, new_text),
        "validation_errors": validation_errors,
        "valid": not validation_errors,
    }


def _footnote_state(text: str) -> Tuple[Counter, set[str]]:
    """Return reference counts and definition IDs outside fenced code."""
    references = Counter()
    definitions = set()
    in_fence = False
    fence_char = None
    fence_len = 0

    for line in text.splitlines():
        fence_match = FENCE_RE.match(line)
        if fence_match:
            fence = fence_match.group("fence")
            if not in_fence:
                in_fence = True
                fence_char = fence[0]
                fence_len = len(fence)
            elif fence_char and line.startswith(fence_char * fence_len):
                in_fence = False
                fence_char = None
                fence_len = 0
            continue
        if in_fence:
            continue

        stripped = line.lstrip()
        definition = FOOTNOTE_DEF_RE.match(stripped)
        if definition:
            definitions.add(definition.group(1))
            continue
        references.update(STRICT_FOOTNOTE_REF_RE.findall(line))

    return references, definitions


def _footnote_id_sort_key(value: str) -> Tuple[int, Any]:
    return (0, int(value)) if value.isdigit() else (1, value)


def _validate_markdown(text: str) -> None:
    """Validate Markdown without persisting mdformat's normalized output."""
    masked, _ = mask_math_segments(text)
    mdformat.text(
        masked,
        codeformatters=(),
        extensions=["toc", "footnote"],
        options={
            "wrap": "keep",
            "number": "keep",
            "validate": True,
            "end_of_line": "lf",
        },
    )


def _repair_preview(before: str, after: str) -> List[Dict[str, Any]]:
    preview = []
    for line_no, old_line, new_line in _collect_line_changes(
        before, after, limit=REPAIR_PREVIEW_LINE_LIMIT
    ):
        preview.append(
            {
                "line": line_no,
                "before": old_line[:REPAIR_PREVIEW_CHAR_LIMIT],
                "after": new_line[:REPAIR_PREVIEW_CHAR_LIMIT],
            }
        )
    return preview


def _apply_validated_footnote_repair(
    *,
    doc,
    local_zip: str,
    md_name: str,
    new_content: str,
    repair: Dict[str, Any],
    bucket: str,
    key: str,
    s3client,
    stats: PpsStats,
) -> None:
    """Upload a validated candidate archive while retaining a rollback copy."""
    md5 = doc.md5
    backup_path = _backup_path(local_zip)
    if os.path.exists(backup_path):
        stats.skipped_repairs.append(
            {
                "md5": md5,
                "reason": "preexisting_backup",
                "backup_path": backup_path,
            }
        )
        stats.unchanged += 1
        return

    candidate_path = None
    try:
        candidate_path = _write_candidate_zip(local_zip, md_name, new_content)
        before_members = _zip_member_hashes(local_zip, exclude={md_name})
        after_members = _zip_member_hashes(candidate_path, exclude={md_name})
        if before_members != after_members:
            raise ValueError("non-Markdown ZIP members changed")
        with zipfile.ZipFile(candidate_path, "r") as zf:
            if zf.testzip() is not None:
                raise ValueError("candidate ZIP failed integrity validation")
        shutil.copy2(local_zip, backup_path)
        if _sha256_file(local_zip) != _sha256_file(backup_path):
            raise ValueError("backup hash does not match source archive")
        stats.backup_created += 1
    except Exception as exc:
        stats.write_errors += 1
        stats.add_error(md5, "candidate", str(exc))
        if candidate_path and os.path.exists(candidate_path):
            os.remove(candidate_path)
        if os.path.exists(backup_path):
            os.remove(backup_path)
        return

    try:
        upload_file(candidate_path, bucket, key, s3client, skip_if_exists=False)
        remote_size = s3client.head_object(Bucket=bucket, Key=key)["ContentLength"]
        if remote_size != os.path.getsize(candidate_path):
            raise ValueError(
                f"uploaded object size mismatch: local={os.path.getsize(candidate_path)} "
                f"remote={remote_size}"
            )
        os.replace(candidate_path, local_zip)
        candidate_path = None
    except Exception as exc:
        stats.upload_errors += 1
        stats.add_error(md5, "upload", str(exc))
        try:
            upload_file(backup_path, bucket, key, s3client, skip_if_exists=False)
        except Exception as rollback_exc:
            stats.add_error(md5, "rollback", str(rollback_exc))
        if candidate_path and os.path.exists(candidate_path):
            os.remove(candidate_path)
        return

    stats.changed += 1
    stats.add_issue("inline_escaped_footnotes_fixed", repair["repair_count"])
    stats.add_issue("inline_escaped_footnotes_fixed_docs", 1)
    stats.add_issue_doc("inline_escaped_footnotes_fixed", md5)
    stats.applied_repairs.append(
        {
            "md5": md5,
            "repair_count": repair["repair_count"],
            "footnote_ids": repair["footnote_ids"],
            "backup_path": backup_path,
            "bucket": bucket,
            "key": key,
            "local_zip": local_zip,
        }
    )


def _write_candidate_zip(zip_path: str, md_name: str, content: str) -> str:
    """Write a candidate archive beside the source without modifying it."""
    tmp_dir = os.path.dirname(zip_path)
    with tempfile.NamedTemporaryFile(
        dir=tmp_dir, delete=False, suffix=".candidate.zip"
    ) as tmp:
        tmp_path = tmp.name

    try:
        with zipfile.ZipFile(zip_path, "r") as src, zipfile.ZipFile(
            tmp_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9
        ) as dst:
            for item in src.infolist():
                if item.filename == md_name:
                    continue
                dst.writestr(item, src.read(item.filename))
            dst.writestr(md_name, content)
        return tmp_path
    except Exception:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)
        raise


def _zip_member_hashes(
    zip_path: str, *, exclude: set[str]
) -> Dict[str, Tuple[int, str]]:
    """Hash ZIP members so candidate validation catches collateral changes."""
    hashes = {}
    with zipfile.ZipFile(zip_path, "r") as zf:
        for name in zf.namelist():
            if name in exclude:
                continue
            digest = hashlib.sha256()
            with zf.open(name) as member:
                for chunk in iter(lambda: member.read(1024 * 1024), b""):
                    digest.update(chunk)
            hashes[name] = (zf.getinfo(name).file_size, digest.hexdigest())
    return hashes


def _sha256_file(path: str) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _apply_rules(text: str) -> Tuple[str, Dict[str, int]]:
    issues: Dict[str, int] = {}

    # # complete
    # text, removed = _remove_duplicate_toc_markers(text)
    # if removed:
    #     issues["duplicate_toc_markers_removed"] = removed

    # # complete
    # text, truncated = truncate_underscore_runs(text)
    # if truncated:
    #     issues["underscore_runs_truncated"] = truncated

    # # complete 
    # text, removed = _remove_replacement_chars(text)
    # if removed:
    #     issues["replacement_chars_removed"] = removed

    # # complete
    # text, demoted = _normalize_multiple_titles(text)
    # if demoted:
    #     issues["multiple_titles_normalized"] = demoted

    # text, replaced = normalize_mixed_script_lookalikes(text)
    # if replaced:
    #     issues["mixed_script_lookalikes_fixed"] = replaced

    return text, issues


def _remove_duplicate_toc_markers(text: str) -> Tuple[str, int]:
    count = 0

    def _repl(match: re.Match) -> str:
        nonlocal count
        count += 1
        return match.group(0) if count == 1 else ""

    updated = TOC_MARKER_RE.sub(_repl, text)
    removed = max(0, count - 1)
    return updated, removed


def _remove_replacement_chars(text: str) -> Tuple[str, int]:
    removed = 0

    def _repl(match: re.Match) -> str:
        nonlocal removed
        removed += len(match.group(0))
        return ""

    updated = REPLACEMENT_CHAR_RE.sub(_repl, text)
    return updated, removed


def _normalize_multiple_titles(text: str) -> Tuple[str, int]:
    lines = text.splitlines()
    h1_indices = []
    h1_titles = []
    in_fence = False
    fence_char = None
    fence_len = 0

    for idx, line in enumerate(lines):
        fence_match = FENCE_RE.match(line)
        if fence_match:
            fence = fence_match.group("fence")
            if not in_fence:
                in_fence = True
                fence_char = fence[0]
                fence_len = len(fence)
            else:
                if fence_char and line.startswith(fence_char * fence_len):
                    in_fence = False
                    fence_char = None
                    fence_len = 0
            continue

        if in_fence:
            continue

        if H1_LINE_RE.match(line):
            title = line[2:]
            h1_indices.append(idx)
            h1_titles.append(title)

    if len(h1_indices) <= 1:
        return text, 0

    keep_pos = _choose_title_index(h1_titles)
    keep_idx = h1_indices[keep_pos]
    demoted = 0

    for idx in h1_indices:
        if idx == keep_idx:
            continue
        line = lines[idx]
        if line.startswith("# "):
            lines[idx] = line[2:]
            demoted += 1

    if demoted == 0:
        return text, 0

    new_text = "\n".join(lines)
    if text.endswith("\n"):
        new_text += "\n"
    return new_text, demoted


def _choose_title_index(titles: List[str]) -> int:
    letter_scores = [_tatar_letter_score(t) for t in titles]
    max_score = max(letter_scores)
    if max_score > 0:
        return letter_scores.index(max_score)

    ft_scores = _fasttext_tatar_scores(titles)
    if ft_scores:
        best_score = max(ft_scores)
        if best_score > 0:
            return ft_scores.index(best_score)

    return 0


def _tatar_letter_score(text: str) -> int:
    return sum(1 for ch in text if ch in TATAR_LETTERS)


def _fasttext_tatar_scores(titles: List[str]) -> Optional[List[float]]:
    model = _load_fasttext_model()
    if not model:
        return None
    scores = []
    for title in titles:
        scores.append(_fasttext_tatar_score(title, model))
    return scores


def _fasttext_tatar_score(text: str, model) -> float:
    try:
        labels, probs = model.predict(text.replace("\n", " "), k=10)
        for label, prob in zip(labels, probs):
            if label == FASTTEXT_LABEL_TATAR:
                return float(prob)
    except Exception:
        return 0.0
    return 0.0


def _load_fasttext_model():
    global _FASTTEXT_MODEL
    if _FASTTEXT_MODEL is not None:
        return _FASTTEXT_MODEL
    path = os.environ.get(FASTTEXT_MODEL_ENV)
    if not path:
        path = get_in_workdir("misc", "models", file="lid.176.ftz")
    if not os.path.exists(path):
        return None
    try:
        import fasttext
    except Exception:
        return None
    try:
        _FASTTEXT_MODEL = fasttext.load_model(path)
    except Exception:
        _FASTTEXT_MODEL = None
    return _FASTTEXT_MODEL


def _format_markdown(text: str) -> str:
    masked, math_placeholders = mask_math_segments(text)
    formatted = mdformat.text(
        masked,
        codeformatters=(),
        extensions=["toc", "footnote"],
        options={"wrap": "keep", "number": "keep", "validate": True, "end_of_line": "lf"},
    )
    # Keep behavior aligned with pdf_postprocess.
    formatted = formatted.replace("\\\\", "\\").replace("\\_", "_").replace("\\<", "<")
    return restore_math_segments(formatted, math_placeholders)


def _check_missing_footnotes(text: str) -> Dict[str, int]:
    ref_ids = set()
    def_ids = set()
    suspicious_continuations = 0
    in_fence = False
    fence_char = None
    fence_len = 0
    prev_was_def = False

    for line in text.splitlines():
        fence_match = FENCE_RE.match(line)
        if fence_match:
            fence = fence_match.group("fence")
            if not in_fence:
                in_fence = True
                fence_char = fence[0]
                fence_len = len(fence)
            else:
                if fence_char and line.startswith(fence_char * fence_len):
                    in_fence = False
                    fence_char = None
                    fence_len = 0
            continue

        if in_fence:
            continue

        stripped = line.lstrip()
        if prev_was_def:
            if line.startswith("    ") or line.startswith("\t"):
                if stripped:
                    suspicious_continuations += 1
            prev_was_def = False
        def_match = FOOTNOTE_DEF_RE.match(stripped)
        if def_match:
            def_ids.add(def_match.group(1))
            prev_was_def = True
            continue

        for ref_id in FOOTNOTE_REF_RE.findall(line):
            ref_ids.add(ref_id)

    missing_defs = ref_ids - def_ids

    numeric_defs = sorted({int(i) for i in def_ids if i.isdigit()})
    missing_gaps = set()
    if len(numeric_defs) >= 2:
        for n in range(numeric_defs[0], numeric_defs[-1] + 1):
            if n not in numeric_defs:
                missing_gaps.add(str(n))

    issues: Dict[str, int] = {}
    total_missing = len(missing_defs) + len(missing_gaps)
    if total_missing:
        issues["missing_footnotes"] = total_missing
    if suspicious_continuations:
        issues["suspicious_footnote_continuations"] = suspicious_continuations
    return issues


def _check_repeated_paragraph_blocks(
    text: str, min_paragraphs: int = 3, min_chars: int = 100
) -> Dict[str, int]:
    scan = _scan_repeated_paragraph_blocks(
        text,
        min_paragraphs=min_paragraphs,
        min_chars=min_chars,
    )
    if scan["match_count"]:
        return {"repeated_paragraph_blocks": scan["match_count"]}
    return {}


def _find_repeated_paragraph_blocks(
    text: str,
    min_paragraphs: int = 3,
    min_chars: int = 100,
    detail_limit: int = REPEATED_BLOCK_DETAIL_LIMIT,
) -> List[Dict[str, Any]]:
    """Return evidence for repeated exact paragraph sequences."""
    return _scan_repeated_paragraph_blocks(
        text,
        min_paragraphs=min_paragraphs,
        min_chars=min_chars,
        detail_limit=detail_limit,
    )["matches"]


def _scan_repeated_paragraph_blocks(
    text: str,
    min_paragraphs: int = 3,
    min_chars: int = 100,
    detail_limit: int = REPEATED_BLOCK_DETAIL_LIMIT,
) -> Dict[str, Any]:
    """Count every repeated sequence while retaining bounded evidence."""
    paragraphs = [p.strip() for p in re.split(r"\n\s*\n", text) if p.strip()]
    if len(paragraphs) < min_paragraphs * 2:
        return {
            "match_count": 0,
            "details_truncated": False,
            "summary": _empty_repeated_match_summary(),
            "matches": [],
        }

    normalized = [re.sub(r"\s+", " ", p) for p in paragraphs]
    lengths = [len(p) for p in normalized]
    seen: Dict[Tuple[str, ...], int] = {}
    occurrences: Counter = Counter()
    matches: List[Dict[str, Any]] = []
    match_count = 0
    summary = _empty_repeated_match_summary()

    for i in range(len(normalized) - min_paragraphs + 1):
        total_len = sum(lengths[i : i + min_paragraphs])
        if total_len < min_chars:
            continue
        seq = tuple(normalized[i : i + min_paragraphs])
        occurrences[seq] += 1
        if seq in seen:
            first_index = seen[seq]
            if i - first_index < min_paragraphs:
                continue
            match_count += 1
            block_text = "\n\n".join(seq)
            gap = i - (first_index + min_paragraphs)
            adjacent = gap == 0
            contains_structural_markers = any(
                _has_structural_marker(paragraph) for paragraph in seq
            )
            block_chars = len(block_text)
            summary["adjacent_matches"] += int(adjacent)
            summary["structural_matches"] += int(contains_structural_markers)
            if block_chars < 200:
                summary["chars_100_199"] += 1
            elif block_chars < 500:
                summary["chars_200_499"] += 1
            else:
                summary["chars_500_plus"] += 1
            if len(matches) >= detail_limit:
                continue
            matches.append(
                {
                    "first_paragraph": first_index + 1,
                    "repeated_paragraph": i + 1,
                    "paragraph_count": min_paragraphs,
                    "paragraph_gap": gap,
                    "adjacent": adjacent,
                    "occurrence": occurrences[seq],
                    "block_chars": block_chars,
                    "block_hash": hashlib.sha256(
                        block_text.encode("utf-8")
                    ).hexdigest(),
                    "contains_structural_markers": contains_structural_markers,
                    "preview": [
                        paragraph[:REPEATED_BLOCK_PREVIEW_LIMIT]
                        for paragraph in seq
                    ],
                }
            )
        else:
            seen[seq] = i

    return {
        "match_count": match_count,
        "details_truncated": match_count > len(matches),
        "summary": summary,
        "matches": matches,
    }


def _empty_repeated_match_summary() -> Dict[str, int]:
    return {
        "adjacent_matches": 0,
        "structural_matches": 0,
        "chars_100_199": 0,
        "chars_200_499": 0,
        "chars_500_plus": 0,
    }


def _has_structural_marker(paragraph: str) -> bool:
    first_line = paragraph.lstrip().splitlines()[0] if paragraph.strip() else ""
    return bool(
        re.match(
            r"^(?:#{1,6}\s|[-*+]\s|\d+[.)]\s|>\s|<!--|<table|\[\^[^\]]+\]:)",
            first_line,
            flags=re.IGNORECASE,
        )
    )


def _read_markdown_from_zip(zip_path: str, md5: str) -> Tuple[str, str]:
    with zipfile.ZipFile(zip_path, "r") as zf:
        md_name = f"{md5}.md"
        names = zf.namelist()
        if md_name not in names:
            md_candidates = [n for n in names if n.lower().endswith(".md")]
            if not md_candidates:
                raise ValueError("No markdown file found in archive")
            md_name = md_candidates[0]
        content = zf.read(md_name).decode("utf-8", errors="replace")
        return content, md_name


def _write_zip_with_updated_md(zip_path: str, md_name: str, content: str) -> None:
    tmp_dir = os.path.dirname(zip_path)
    with tempfile.NamedTemporaryFile(dir=tmp_dir, delete=False, suffix=".zip") as tmp:
        tmp_path = tmp.name

    try:
        with zipfile.ZipFile(zip_path, "r") as src, zipfile.ZipFile(
            tmp_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9
        ) as dst:
            for item in src.infolist():
                if item.filename == md_name:
                    continue
                dst.writestr(item, src.read(item.filename))
            dst.writestr(md_name, content)
        os.replace(tmp_path, zip_path)
    finally:
        if os.path.exists(tmp_path):
            os.remove(tmp_path)


def _ensure_local_zip(doc, config, s3client, content_bucket: str, force_download: bool, stats: PpsStats):
    local_zip = get_in_workdir(Dirs.CONTENT, file=f"{doc.md5}.zip")
    if force_download or not os.path.exists(local_zip):
        bucket, key = _parse_s3_location(doc.content_url, content_bucket, f"{doc.md5}.zip")
        s3client.download_file(bucket, key, local_zip)
        stats.downloaded += 1
        return local_zip, bucket, key

    bucket, key = _parse_s3_location(doc.content_url, content_bucket, f"{doc.md5}.zip")
    return local_zip, bucket, key


def _parse_s3_location(content_url: str, fallback_bucket: str, fallback_key: str) -> Tuple[str, str]:
    if content_url:
        try:
            parsed = urlparse(content_url)
            if parsed.scheme and parsed.netloc:
                path = parsed.path.lstrip("/")
                if path:
                    parts = path.split("/", 1)
                    bucket = parts[0]
                    key = parts[1] if len(parts) > 1 and parts[1] else fallback_key
                    return bucket, key
        except Exception:
            pass
    return fallback_bucket, fallback_key


def _backup_path(zip_path: str) -> str:
    dir_name = os.path.dirname(zip_path)
    base_name = os.path.basename(zip_path)
    return os.path.join(dir_name, f"_backup{base_name}")


def _write_report(path: str, stats: PpsStats) -> None:
    report_dir = os.path.dirname(path)
    if report_dir:
        os.makedirs(report_dir, exist_ok=True)
    failed_by_reason: Dict[str, List[str]] = {}
    for err in stats.errors:
        reason = err["stage"]
        if reason not in failed_by_reason:
            failed_by_reason[reason] = []
        failed_by_reason[reason].append(err["md5"])
    report = {
        "generated_at": datetime.now().isoformat(timespec="seconds"),
        "selection": {
            "requested_md5s": stats.requested_md5s,
            "missing_requested_md5s": stats.missing_requested_md5s,
        },
        "summary": {
            "processed": stats.processed,
            "changed": stats.changed,
            "unchanged": stats.unchanged,
            "downloaded": stats.downloaded,
            "backup_created": stats.backup_created,
            "read_errors": stats.read_errors,
            "download_errors": stats.download_errors,
            "upload_errors": stats.upload_errors,
            "write_errors": stats.write_errors,
            "repair_candidates": len(stats.repair_candidates),
            "validated_repair_candidates": sum(
                1 for candidate in stats.repair_candidates if candidate["valid"]
            ),
            "applied_repairs": len(stats.applied_repairs),
            "skipped_repairs": len(stats.skipped_repairs),
            "repeated_block_docs": len(stats.repeated_blocks),
        },
        "issues": stats.issue_counts,
        "failed": failed_by_reason,
        "issue_docs": stats.issue_docs,
        "repair_candidates": stats.repair_candidates,
        "applied_repairs": stats.applied_repairs,
        "skipped_repairs": stats.skipped_repairs,
        "repeated_summary": _summarize_repeated_blocks(stats.repeated_blocks),
        "repeated_blocks": stats.repeated_blocks,
    }
    with open(path, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)


def _summarize_repeated_blocks(
    repeated_docs: List[Dict[str, Any]],
) -> Dict[str, int]:
    matches = [
        match
        for document in repeated_docs
        for match in document.get("matches", [])
    ]
    return {
        "documents": len(repeated_docs),
        "matches": sum(
            document.get("match_count", len(document.get("matches", [])))
            for document in repeated_docs
        ),
        "detailed_matches": len(matches),
        "documents_with_truncated_details": sum(
            bool(document.get("details_truncated"))
            for document in repeated_docs
        ),
        "detail_limit_per_document": REPEATED_BLOCK_DETAIL_LIMIT,
        "adjacent_matches": sum(
            document.get("match_summary", {}).get(
                "adjacent_matches",
                sum(
                    1
                    for match in document.get("matches", [])
                    if match["adjacent"]
                ),
            )
            for document in repeated_docs
        ),
        "structural_matches": sum(
            document.get("match_summary", {}).get(
                "structural_matches",
                sum(
                    1
                    for match in document.get("matches", [])
                    if match["contains_structural_markers"]
                ),
            )
            for document in repeated_docs
        ),
        "chars_100_199": sum(
            document.get("match_summary", {}).get(
                "chars_100_199",
                sum(
                    1
                    for match in document.get("matches", [])
                    if 100 <= match["block_chars"] < 200
                ),
            )
            for document in repeated_docs
        ),
        "chars_200_499": sum(
            document.get("match_summary", {}).get(
                "chars_200_499",
                sum(
                    1
                    for match in document.get("matches", [])
                    if 200 <= match["block_chars"] < 500
                ),
            )
            for document in repeated_docs
        ),
        "chars_500_plus": sum(
            document.get("match_summary", {}).get(
                "chars_500_plus",
                sum(
                    1
                    for match in document.get("matches", [])
                    if match["block_chars"] >= 500
                ),
            )
            for document in repeated_docs
        ),
    }


def _print_summary(report_path: str, stats: PpsStats) -> None:
    print("Postpostprocess complete")
    print(f"Processed: {stats.processed}")
    print(f"Changed: {stats.changed}")
    print(f"Unchanged: {stats.unchanged}")
    print(f"Downloaded: {stats.downloaded}")
    print(f"Backups created: {stats.backup_created}")
    print(f"Read errors: {stats.read_errors}")
    print(f"Download errors: {stats.download_errors}")
    print(f"Upload errors: {stats.upload_errors}")
    print(f"Write errors: {stats.write_errors}")
    print(f"Repair candidates: {len(stats.repair_candidates)}")
    print(f"Applied repairs: {len(stats.applied_repairs)}")
    print(f"Repeated-block docs: {len(stats.repeated_blocks)}")
    print(f"Report saved to {report_path}")
