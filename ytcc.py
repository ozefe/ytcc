"""Parallel YOK NTC downloader + ytcc-pipeline processor.

Reads a contiguous range of YOK NTC ``display_no`` identifiers, downloads each
thesis's metadata + PDF via ``yoktez``, streams the PDF through one of N remote
``ytcc-pipeline`` endpoints, and persists the resulting ``document.json`` plus
image-crop locations in a single DuckDB file. Image crops land on disk under
``data/images/{display_no}/`` and PDFs under ``data/pdfs/``.

The two stages are overlapped: downloads run on a ThreadPoolExecutor and feed a
bounded queue; one dedicated worker per pipeline endpoint drains the queue so a
PDF starts processing the instant it lands on disk. State is checkpointed per
event so the script is fully resumable on the same range.
"""

import argparse
import hashlib
import io
import json
import logging
import queue
import random
import sys
import tarfile
import threading
import time
import weakref
from collections.abc import Iterable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

import duckdb
import httpx
from yoktez import (
    AssetStatus,
    Client,
    ParseError,
    Thesis,
    ThesisAssets,
    ThesisLanguage,
    ThesisMetadata,
    ThesisType,
)


# Paths & constants ────────────────────────────────────────────────────────────

ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
PDF_DIR = DATA_DIR / "pdfs"
IMG_DIR = DATA_DIR / "images"
DB_PATH = DATA_DIR / "theses.duckdb"

PIPELINE_TIMEOUT = httpx.Timeout(connect=30.0, read=600.0, write=120.0, pool=30.0)
PIPELINE_MAX_ATTEMPTS = 3

DEFAULT_DOWNLOAD_WORKERS = 8
DEFAULT_LANGUAGE = "tr"

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS theses (
    display_no            INTEGER PRIMARY KEY,
    registration_no       VARCHAR,
    thesis_no             VARCHAR,
    title                 VARCHAR,
    title_translated      VARCHAR,
    author                VARCHAR,
    year                  INTEGER,
    degree_type           VARCHAR,
    language              VARCHAR,
    subject_raw           VARCHAR,
    affiliation_raw       VARCHAR,
    supervisor            VARCHAR,
    affiliation_json      JSON,
    keywords_json         JSON,
    abstract_tr           VARCHAR,
    abstract_other        VARCHAR,
    references_json       JSON,
    asset_status          VARCHAR,
    asset_info            VARCHAR,
    restricted_until      DATE,
    skip_reason           VARCHAR,
    pdf_path              VARCHAR,
    pdf_sha256            VARCHAR,
    pdf_bytes             BIGINT,
    pipeline_status       VARCHAR,
    pipeline_endpoint     VARCHAR,
    pipeline_language     VARCHAR,
    pipeline_seconds      DOUBLE,
    n_pages               INTEGER,
    n_blocks              INTEGER,
    n_images              INTEGER,
    document_json         JSON,
    error_message         VARCHAR,
    created_at            TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at            TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS idx_pipeline_status ON theses(pipeline_status);
CREATE INDEX IF NOT EXISTS idx_asset_status   ON theses(asset_status);
"""

MIGRATION_SQL = """
ALTER TABLE theses ADD COLUMN IF NOT EXISTS skip_reason VARCHAR;
UPDATE theses
   SET skip_reason='LANGUAGE_FILTER', asset_status=NULL
 WHERE asset_status='SKIPPED_LANGUAGE';
"""


# Enums ────────────────────────────────────────────────────────────────────────


class AssetStage(StrEnum):
    """Terminal state of the asset-fetch step for one thesis."""

    AVAILABLE = "AVAILABLE"
    UNDER_EMBARGO = "UNDER_EMBARGO"
    NO_PERMIT = "NO_PERMIT"
    PREPARING = "PREPARING"
    NOT_FOUND = "NOT_FOUND"
    PARSE_ERROR = "PARSE_ERROR"
    FETCH_ERROR = "FETCH_ERROR"


class PipelineStage(StrEnum):
    """Terminal state of the pipeline-process step for one thesis."""

    PENDING_PROCESS = "PENDING_PROCESS"
    DONE = "DONE"
    FAILED = "FAILED"
    SKIPPED = "SKIPPED"


class Action(StrEnum):
    """Decision the resume scan made for one display_no."""

    DOWNLOAD = "DOWNLOAD"
    REPROCESS_ONLY = "REPROCESS_ONLY"
    SKIP = "SKIP"


_ASSET_STATUS_TO_STAGE: dict[AssetStatus, AssetStage] = {
    AssetStatus.AVAILABLE: AssetStage.AVAILABLE,
    AssetStatus.UNDER_EMBARGO: AssetStage.UNDER_EMBARGO,
    AssetStatus.NO_PERMIT: AssetStage.NO_PERMIT,
    AssetStatus.PREPARING: AssetStage.PREPARING,
}

_LANGUAGE_TO_ISO: dict[ThesisLanguage, str] = {
    ThesisLanguage.TURKISH: "tr",
    ThesisLanguage.ENGLISH: "en",
    ThesisLanguage.ARABIC: "ar",
    ThesisLanguage.GERMAN: "de",
    ThesisLanguage.FRENCH: "fr",
    ThesisLanguage.SPANISH: "es",
    ThesisLanguage.ITALIAN: "it",
    ThesisLanguage.RUSSIAN: "ru",
    ThesisLanguage.POLISH: "pl",
    ThesisLanguage.CHINESE: "zh",
    ThesisLanguage.KURDISH: "ku",
    ThesisLanguage.AZERBAIJANI: "az",
    ThesisLanguage.BULGARIAN: "bg",
    ThesisLanguage.CZECH: "cs",
    ThesisLanguage.ROMANIAN: "ro",
    ThesisLanguage.DUTCH: "nl",
    ThesisLanguage.JAPANESE: "ja",
    ThesisLanguage.PERSIAN: "fa",
    ThesisLanguage.GREEK: "el",
    ThesisLanguage.SLOVENIAN: "sl",
    ThesisLanguage.MACEDONIAN: "mk",
    ThesisLanguage.KYRGYZ: "ky",
    ThesisLanguage.BOSNIAN: "bs",
    ThesisLanguage.KOREAN: "ko",
    ThesisLanguage.ZAZAKI: "zza",
    ThesisLanguage.MALAY: "ms",
    ThesisLanguage.KAZAKH: "kk",
    ThesisLanguage.UKRAINIAN: "uk",
    ThesisLanguage.MONGOLIAN: "mn",
    ThesisLanguage.INDONESIAN: "id",
    ThesisLanguage.UZBEK: "uz",
    ThesisLanguage.HUNGARIAN: "hu",
    ThesisLanguage.SERBIAN: "sr",
    ThesisLanguage.PORTUGUESE: "pt",
    ThesisLanguage.ALBANIAN: "sq",
    ThesisLanguage.LATVIAN: "lv",
    ThesisLanguage.NORWEGIAN: "no",
}


# Dataclasses ──────────────────────────────────────────────────────────────────


@dataclass(frozen=True, slots=True)
class EndpointSpec:
    """A ytcc-pipeline HTTP endpoint, e.g. ``host:port``."""

    host: str

    @property
    def base_url(self) -> str:
        return f"http://{self.host}"


@dataclass(frozen=True, slots=True)
class PdfReady:
    """A PDF on disk awaiting pipeline processing."""

    display_no: int
    pdf_path: Path
    language: str


@dataclass(slots=True)
class WriteRow:
    """A pending DB write. ``kind`` selects the upsert path."""

    kind: str
    display_no: int
    fields: dict[str, Any]


# Logging ──────────────────────────────────────────────────────────────────────

log = logging.getLogger("ytcc")


def setup_logging(*, verbose: bool) -> None:
    logging.basicConfig(
        level=logging.DEBUG if verbose else logging.INFO,
        format="%(asctime)s %(levelname)-5s [%(threadName)s] %(name)s: %(message)s",
    )
    if not verbose:
        for noisy in ("httpx", "httpcore", "yoktez.http"):
            logging.getLogger(noisy).setLevel(logging.WARNING)


# DB helpers ───────────────────────────────────────────────────────────────────


_DOWNLOAD_UPSERT_COLUMNS = (
    "display_no",
    "registration_no",
    "thesis_no",
    "title",
    "title_translated",
    "author",
    "year",
    "degree_type",
    "language",
    "subject_raw",
    "affiliation_raw",
    "supervisor",
    "affiliation_json",
    "keywords_json",
    "abstract_tr",
    "abstract_other",
    "references_json",
    "asset_status",
    "asset_info",
    "restricted_until",
    "skip_reason",
    "pdf_path",
    "pdf_sha256",
    "pdf_bytes",
    "pipeline_status",
    "error_message",
)


def open_db() -> duckdb.DuckDBPyConnection:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(DB_PATH))
    con.execute(SCHEMA_SQL)
    con.execute(MIGRATION_SQL)
    return con


@dataclass(frozen=True, slots=True)
class ExistingRow:
    asset_status: str | None
    pipeline_status: str | None
    language: str | None
    pipeline_language: str | None
    skip_reason: str | None


def read_existing(
    con: duckdb.DuckDBPyConnection, lo: int, hi: int
) -> dict[int, ExistingRow]:
    rows = con.execute(
        "SELECT display_no, asset_status, pipeline_status, language, "
        "pipeline_language, skip_reason "
        "FROM theses WHERE display_no BETWEEN ? AND ?",
        [lo, hi],
    ).fetchall()
    return {
        r[0]: ExistingRow(
            asset_status=r[1],
            pipeline_status=r[2],
            language=r[3],
            pipeline_language=r[4],
            skip_reason=r[5],
        )
        for r in rows
    }


def upsert_download(con: duckdb.DuckDBPyConnection, fields: dict[str, Any]) -> None:
    """Upsert metadata + asset + pdf fields produced by the download stage.

    On conflict, overwrites the columns in ``_DOWNLOAD_UPSERT_COLUMNS`` (fresh
    fetch wins). Leaves pipeline_* columns untouched so a previous successful
    pipeline result survives a metadata-only refresh.
    """
    values = [fields.get(c) for c in _DOWNLOAD_UPSERT_COLUMNS]
    placeholders = ", ".join(["?"] * len(_DOWNLOAD_UPSERT_COLUMNS))
    col_list = ", ".join(_DOWNLOAD_UPSERT_COLUMNS)
    set_clause = ", ".join(
        f"{c} = excluded.{c}" for c in _DOWNLOAD_UPSERT_COLUMNS if c != "display_no"
    )
    con.execute(
        f"INSERT INTO theses ({col_list}) VALUES ({placeholders}) "
        f"ON CONFLICT (display_no) DO UPDATE SET {set_clause}, "
        f"updated_at = now()",
        values,
    )


def update_pipeline(con: duckdb.DuckDBPyConnection, fields: dict[str, Any]) -> None:
    """Update only pipeline_* columns for an existing row."""
    con.execute(
        "UPDATE theses SET "
        "pipeline_status = ?, pipeline_endpoint = ?, pipeline_language = ?, "
        "pipeline_seconds = ?, n_pages = ?, n_blocks = ?, n_images = ?, "
        "document_json = ?, error_message = ?, updated_at = now() "
        "WHERE display_no = ?",
        [
            fields.get("pipeline_status"),
            fields.get("pipeline_endpoint"),
            fields.get("pipeline_language"),
            fields.get("pipeline_seconds"),
            fields.get("n_pages"),
            fields.get("n_blocks"),
            fields.get("n_images"),
            fields.get("document_json"),
            fields.get("error_message"),
            fields["display_no"],
        ],
    )


def summarise(con: duckdb.DuckDBPyConnection, lo: int, hi: int) -> dict[str, int]:
    rows = con.execute(
        "SELECT pipeline_status, count(*) FROM theses "
        "WHERE display_no BETWEEN ? AND ? GROUP BY 1",
        [lo, hi],
    ).fetchall()
    return {(r[0] or "NULL"): int(r[1]) for r in rows}


# yoktez thread-local client ───────────────────────────────────────────────────

_tls = threading.local()


def get_yoktez_client() -> Client:
    client = getattr(_tls, "client", None)
    if client is None:
        client = Client()
        weakref.finalize(client, client.close)
        _tls.client = client
    return client


# Helpers ──────────────────────────────────────────────────────────────────────


def language_iso(thesis_language: ThesisLanguage | None, default: str) -> str:
    """Map yoktez `ThesisLanguage` to an ISO 639-1 code accepted by ytcc-pipeline.

    Falls back to ``default`` for languages the pipeline cannot OCR (Georgian,
    Armenian, Adyghe) or when the thesis language is missing.
    """
    if thesis_language is None:
        return default
    return _LANGUAGE_TO_ISO.get(thesis_language, default)


def hash_file(path: Path, chunk: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while data := fh.read(chunk):
            h.update(data)
    return h.hexdigest()


def affiliation_json(aff: Any) -> str | None:
    if aff is None:
        return None
    return json.dumps(
        {
            "raw": aff.raw,
            "university": aff.university,
            "institute": aff.institute,
            "division": aff.division,
            "section": aff.section,
        },
        ensure_ascii=False,
    )


def keywords_json(kws: Any) -> str | None:
    if kws is None:
        return None
    return json.dumps(
        [{"raw": k.raw, "tr": k.tr, "en": k.en} for k in kws],
        ensure_ascii=False,
    )


def references_json(refs: Any) -> str | None:
    if refs is None:
        return None
    return json.dumps(
        {
            "apa": refs.apa,
            "ieee": refs.ieee,
            "mla": refs.mla,
            "chicago": refs.chicago,
            "harvard": refs.harvard,
        },
        ensure_ascii=False,
    )


def thesis_metadata_fields(
    thesis: Thesis, md: ThesisMetadata | None
) -> dict[str, Any]:
    """Flatten Thesis + ThesisMetadata into a column dict for the upsert."""
    out: dict[str, Any] = {
        "registration_no": thesis.registration_no,
        "thesis_no": thesis.thesis_no,
        "title": thesis.title,
        "title_translated": thesis.title_translated,
        "author": thesis.author,
        "year": thesis.year,
        "degree_type": thesis.degree_type.name
        if isinstance(thesis.degree_type, ThesisType)
        else None,
        "language": _LANGUAGE_TO_ISO.get(thesis.language),
        "subject_raw": thesis.subject_raw,
        "affiliation_raw": thesis.affiliation_raw,
    }
    if md is not None:
        out["supervisor"] = md.supervisor
        out["affiliation_json"] = affiliation_json(md.affiliation)
        out["keywords_json"] = keywords_json(md.keywords)
        out["abstract_tr"] = md.abstract_tr
        out["abstract_other"] = md.abstract_other
        out["references_json"] = references_json(md.references)
    return out


# TAR extraction ───────────────────────────────────────────────────────────────


def _safe_image_name(member_name: str) -> str | None:
    """Return a sanitised filename for ``images/<file>`` members.

    Rejects anything outside the single-level ``images/`` directory: traversal
    (``..``), absolute paths, nested subdirs, hidden names.
    """
    if not member_name.startswith("images/"):
        return None
    parts = Path(member_name).parts
    if len(parts) != 2 or parts[0] != "images":
        return None
    name = parts[1]
    if not name or name.startswith(".") or ".." in name or "/" in name or "\\" in name:
        return None
    return name


_IMG_PATH_PREFIX = str(IMG_DIR.relative_to(ROOT))  # "data/images"


def _rewrite_image_paths(document: dict[str, Any], display_no: int) -> int:
    """Rewrite block ``image_path`` to a path resolvable from the project root.

    Pipeline emits ``images/<filename>`` (relative to the TAR root); we save the
    crop to ``data/images/<display_no>/<filename>`` and store that same path in
    ``document_json`` so consumers can open the image with a single open() call.
    Returns the number of paths rewritten.
    """
    n = 0
    prefix = f"{_IMG_PATH_PREFIX}/{display_no}/"
    for page in document.get("pages") or ():
        for block in page.get("blocks") or ():
            ip = block.get("image_path")
            if isinstance(ip, str) and ip.startswith("images/"):
                block["image_path"] = prefix + ip[len("images/") :]
                n += 1
    return n


def extract_tar(
    tar_bytes: bytes, display_no: int
) -> tuple[dict[str, Any], int]:
    """Unpack the pipeline TAR. Saves crops, returns (document, n_images_saved)."""
    out_dir = IMG_DIR / str(display_no)
    out_dir.mkdir(parents=True, exist_ok=True)
    document: dict[str, Any] | None = None
    n_images = 0
    with tarfile.open(fileobj=io.BytesIO(tar_bytes), mode="r|") as tf:
        for member in tf:
            if not member.isfile():
                continue
            if member.name == "document.json":
                fp = tf.extractfile(member)
                if fp is None:
                    continue
                document = json.loads(fp.read())
                continue
            name = _safe_image_name(member.name)
            if name is None:
                log.warning(
                    "tar member rejected: display_no=%d name=%s",
                    display_no,
                    member.name,
                )
                continue
            fp = tf.extractfile(member)
            if fp is None:
                continue
            (out_dir / name).write_bytes(fp.read())
            n_images += 1
    if document is None:
        msg = f"pipeline tar for {display_no} contained no document.json"
        raise RuntimeError(msg)
    _rewrite_image_paths(document, display_no)
    return document, n_images


# Workers ──────────────────────────────────────────────────────────────────────


def decide_action(
    display_no: int,
    existing: dict[int, ExistingRow],
    *,
    force: bool,
    only_language: str | None,
) -> Action:
    if force:
        return Action.DOWNLOAD
    row = existing.get(display_no)
    if row is None:
        return Action.DOWNLOAD
    if (
        only_language is not None
        and row.language is not None
        and row.language != only_language
    ):
        return Action.SKIP
    if row.pipeline_status == PipelineStage.DONE:
        return Action.SKIP
    if row.skip_reason == "LANGUAGE_FILTER":
        return Action.DOWNLOAD
    if row.pipeline_status == PipelineStage.SKIPPED:
        if row.asset_status == AssetStage.FETCH_ERROR:
            return Action.DOWNLOAD
        return Action.SKIP
    pdf_path = PDF_DIR / f"{display_no}.pdf"
    if pdf_path.exists():
        return Action.REPROCESS_ONLY
    return Action.DOWNLOAD


def download_one(
    display_no: int,
    pdf_queue: "queue.Queue[PdfReady | None]",
    write_queue: "queue.Queue[WriteRow | None]",
    stop_event: threading.Event,
    only_language: str | None,
) -> None:
    """Fetch metadata + assets + PDF for one display_no.

    Emits one WriteRow (download) and, if a PDF lands on disk, one PdfReady.
    Recovers from yoktez parse errors and httpx errors by recording a terminal
    asset stage and continuing.

    When ``only_language`` is set and the thesis's language does not match (or
    is unmapped in ``_LANGUAGE_TO_ISO``), the function records the Thesis card
    columns plus ``asset_status=SKIPPED_LANGUAGE`` and returns without
    fetching metadata, assets, the PDF, or invoking the pipeline.
    """
    if stop_event.is_set():
        return
    client = get_yoktez_client()
    fields: dict[str, Any] = {"display_no": display_no}
    log.info("download start: display_no=%d", display_no)
    try:
        results = client.search.detail(thesis_display_no=display_no)
    except (ParseError, httpx.HTTPError) as exc:
        log.warning("search failed: display_no=%d err=%r", display_no, exc)
        fields.update(
            asset_status=AssetStage.FETCH_ERROR,
            pipeline_status=PipelineStage.SKIPPED,
            error_message=repr(exc),
        )
        write_queue.put(WriteRow("download", display_no, fields))
        return

    if not results.items:
        log.info("not found: display_no=%d", display_no)
        fields.update(
            asset_status=AssetStage.NOT_FOUND,
            pipeline_status=PipelineStage.SKIPPED,
        )
        write_queue.put(WriteRow("download", display_no, fields))
        return

    thesis = results.items[0]

    md: ThesisMetadata | None
    try:
        md = client.metadata.get(thesis)
    except ParseError as exc:
        log.warning("metadata parse error: display_no=%d err=%r", display_no, exc)
        md = None
        fields["error_message"] = f"metadata parse: {exc!r}"
    except (ValueError, httpx.HTTPError) as exc:
        log.warning("metadata fetch failed: display_no=%d err=%r", display_no, exc)
        md = None
        fields["error_message"] = f"metadata fetch: {exc!r}"

    fields.update(thesis_metadata_fields(thesis, md))

    try:
        assets: ThesisAssets = client.assets.get(thesis)
    except ParseError as exc:
        log.warning("assets parse error: display_no=%d err=%r", display_no, exc)
        fields.update(
            asset_status=AssetStage.PARSE_ERROR,
            pipeline_status=PipelineStage.SKIPPED,
            error_message=f"assets parse: {exc!r}",
        )
        write_queue.put(WriteRow("download", display_no, fields))
        return
    except (ValueError, httpx.HTTPError) as exc:
        log.warning("assets fetch failed: display_no=%d err=%r", display_no, exc)
        fields.update(
            asset_status=AssetStage.FETCH_ERROR,
            pipeline_status=PipelineStage.SKIPPED,
            error_message=f"assets fetch: {exc!r}",
        )
        write_queue.put(WriteRow("download", display_no, fields))
        return

    fields["asset_status"] = _ASSET_STATUS_TO_STAGE.get(
        assets.status, AssetStage.NOT_FOUND
    )
    fields["asset_info"] = assets.info_message
    fields["restricted_until"] = assets.restricted_until

    if only_language is not None:
        thesis_iso = _LANGUAGE_TO_ISO.get(thesis.language)
        if thesis_iso != only_language:
            fields["skip_reason"] = "LANGUAGE_FILTER"
            fields["pipeline_status"] = PipelineStage.SKIPPED
            log.info(
                "language skip: display_no=%d language=%s want=%s asset_status=%s",
                display_no,
                thesis_iso,
                only_language,
                fields["asset_status"],
            )
            write_queue.put(WriteRow("download", display_no, fields))
            return

    if assets.status is not AssetStatus.AVAILABLE or assets.pdf_key is None:
        log.info(
            "no PDF: display_no=%d status=%s", display_no, assets.status.name
        )
        fields["pipeline_status"] = PipelineStage.SKIPPED
        write_queue.put(WriteRow("download", display_no, fields))
        return

    pdf_path = PDF_DIR / f"{display_no}.pdf"
    partial = pdf_path.with_suffix(".pdf.partial")
    try:
        partial.parent.mkdir(parents=True, exist_ok=True)
        client.assets.download_pdf(assets.pdf_key, partial)
        partial.replace(pdf_path)
    except httpx.HTTPError as exc:
        partial.unlink(missing_ok=True)
        log.warning("pdf download failed: display_no=%d err=%r", display_no, exc)
        fields.update(
            asset_status=AssetStage.FETCH_ERROR,
            pipeline_status=PipelineStage.SKIPPED,
            error_message=f"pdf download: {exc!r}",
        )
        write_queue.put(WriteRow("download", display_no, fields))
        return

    pdf_bytes = pdf_path.stat().st_size
    fields.update(
        pdf_path=str(pdf_path.relative_to(ROOT)),
        pdf_sha256=hash_file(pdf_path),
        pdf_bytes=pdf_bytes,
        pipeline_status=PipelineStage.PENDING_PROCESS,
    )
    log.info(
        "download done: display_no=%d bytes=%d", display_no, pdf_bytes
    )
    write_queue.put(WriteRow("download", display_no, fields))

    if stop_event.is_set():
        return
    pdf_queue.put(
        PdfReady(
            display_no=display_no,
            pdf_path=pdf_path,
            language=fields.get("language") or DEFAULT_LANGUAGE,
        )
    )


def _post_pipeline(
    http: httpx.Client, endpoint: EndpointSpec, ready: PdfReady
) -> tuple[bytes, float]:
    """POST to /process with retry. Returns (tar_bytes, server_seconds)."""
    last_exc: BaseException | None = None
    for attempt in range(1, PIPELINE_MAX_ATTEMPTS + 1):
        try:
            with ready.pdf_path.open("rb") as fh:
                resp = http.post(
                    f"{endpoint.base_url}/process",
                    files={"pdf": (ready.pdf_path.name, fh, "application/pdf")},
                    data={"language": ready.language},
                )
            if resp.status_code in (400, 415):
                resp.raise_for_status()
            if resp.status_code >= 500:
                raise httpx.HTTPStatusError(
                    f"server {resp.status_code}",
                    request=resp.request,
                    response=resp,
                )
            resp.raise_for_status()
            seconds = float(resp.headers.get("X-Processing-Time", "0") or 0.0)
            return resp.content, seconds
        except httpx.HTTPStatusError as exc:
            status = exc.response.status_code
            if status in (400, 415):
                raise
            last_exc = exc
        except (httpx.TimeoutException, httpx.NetworkError) as exc:
            last_exc = exc
        if attempt < PIPELINE_MAX_ATTEMPTS:
            backoff = 2**attempt + random.random()
            log.warning(
                "pipeline retry %d/%d: display_no=%d endpoint=%s err=%r sleep=%.1fs",
                attempt,
                PIPELINE_MAX_ATTEMPTS,
                ready.display_no,
                endpoint.host,
                last_exc,
                backoff,
            )
            time.sleep(backoff)
    assert last_exc is not None
    raise last_exc


def pipeline_worker(
    endpoint: EndpointSpec,
    pdf_queue: "queue.Queue[PdfReady | None]",
    write_queue: "queue.Queue[WriteRow | None]",
    stop_event: threading.Event,
) -> None:
    log.info("pipeline worker up: endpoint=%s", endpoint.host)
    with httpx.Client(timeout=PIPELINE_TIMEOUT) as http:
        while True:
            ready = pdf_queue.get()
            if ready is None:
                break
            if stop_event.is_set():
                continue
            log.info(
                "pipeline start: display_no=%d endpoint=%s language=%s",
                ready.display_no,
                endpoint.host,
                ready.language,
            )
            t0 = time.perf_counter()
            try:
                tar_bytes, server_s = _post_pipeline(http, endpoint, ready)
                document, n_images = extract_tar(tar_bytes, ready.display_no)
                wall_s = time.perf_counter() - t0
                pages = document.get("pages") or []
                n_blocks = sum(len(p.get("blocks") or []) for p in pages)
                log.info(
                    "pipeline done: display_no=%d endpoint=%s "
                    "wall_s=%.2f server_s=%.2f n_pages=%d n_blocks=%d n_images=%d",
                    ready.display_no,
                    endpoint.host,
                    wall_s,
                    server_s,
                    len(pages),
                    n_blocks,
                    n_images,
                )
                write_queue.put(
                    WriteRow(
                        "pipeline_done",
                        ready.display_no,
                        {
                            "display_no": ready.display_no,
                            "pipeline_status": PipelineStage.DONE,
                            "pipeline_endpoint": endpoint.host,
                            "pipeline_language": ready.language,
                            "pipeline_seconds": server_s or wall_s,
                            "n_pages": len(pages),
                            "n_blocks": n_blocks,
                            "n_images": n_images,
                            "document_json": json.dumps(
                                document, ensure_ascii=False
                            ),
                            "error_message": None,
                        },
                    )
                )
            except Exception as exc:
                log.warning(
                    "pipeline failed: display_no=%d endpoint=%s err=%r",
                    ready.display_no,
                    endpoint.host,
                    exc,
                )
                write_queue.put(
                    WriteRow(
                        "pipeline_done",
                        ready.display_no,
                        {
                            "display_no": ready.display_no,
                            "pipeline_status": PipelineStage.FAILED,
                            "pipeline_endpoint": endpoint.host,
                            "pipeline_language": ready.language,
                            "pipeline_seconds": None,
                            "n_pages": None,
                            "n_blocks": None,
                            "n_images": None,
                            "document_json": None,
                            "error_message": repr(exc),
                        },
                    )
                )
    log.info("pipeline worker down: endpoint=%s", endpoint.host)


def db_writer(
    write_queue: "queue.Queue[WriteRow | None]", con: duckdb.DuckDBPyConnection
) -> None:
    log.info("db writer up")
    while True:
        item = write_queue.get()
        if item is None:
            break
        try:
            if item.kind == "download":
                upsert_download(con, item.fields)
            else:
                update_pipeline(con, item.fields)
        except duckdb.Error as exc:
            log.warning(
                "db write failed: display_no=%d kind=%s err=%r",
                item.display_no,
                item.kind,
                exc,
            )
    log.info("db writer down")


# CLI ──────────────────────────────────────────────────────────────────────────


def _parse_endpoint(raw: str) -> EndpointSpec:
    raw = raw.strip()
    if raw.startswith(("http://", "https://")):
        from urllib.parse import urlparse

        parsed = urlparse(raw)
        if not parsed.netloc:
            msg = f"invalid endpoint {raw!r}"
            raise argparse.ArgumentTypeError(msg)
        return EndpointSpec(host=parsed.netloc)
    if ":" not in raw or " " in raw:
        msg = f"endpoint must be host:port, got {raw!r}"
        raise argparse.ArgumentTypeError(msg)
    return EndpointSpec(host=raw)


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Download a range of YOK NTC theses and process each PDF through "
            "ytcc-pipeline. Persists everything in a DuckDB database."
        ),
    )
    parser.add_argument("start", type=int, help="first display_no (inclusive)")
    parser.add_argument("end", type=int, help="last display_no (inclusive)")
    parser.add_argument(
        "--endpoint",
        type=_parse_endpoint,
        action="append",
        required=True,
        help="ytcc-pipeline endpoint as host:port; repeat for multiple",
    )
    parser.add_argument(
        "--download-workers",
        type=int,
        default=DEFAULT_DOWNLOAD_WORKERS,
        help="yoktez download threads (default: %(default)d)",
    )
    parser.add_argument(
        "--language",
        default=DEFAULT_LANGUAGE,
        help="fallback ISO 639-1 code when thesis language is missing/unmapped",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="re-download and re-process even rows already DONE in DB",
    )
    parser.add_argument(
        "--only-language",
        default=None,
        metavar="ISO",
        help=(
            "ISO 639-1 code; only theses in this language download the PDF and "
            "run through the pipeline. Other-language theses are still recorded "
            "with asset_status=SKIPPED_LANGUAGE."
        ),
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="enable DEBUG logging and unmute httpx/yoktez",
    )
    return parser.parse_args(argv)


def _plan_actions(
    display_nos: Iterable[int],
    existing: dict[int, ExistingRow],
    *,
    force: bool,
    only_language: str | None,
) -> tuple[list[int], list[PdfReady], int]:
    """Classify display_nos into download jobs and ready-to-reprocess PdfReadys."""
    downloads: list[int] = []
    reprocess: list[PdfReady] = []
    skips = 0
    for n in display_nos:
        action = decide_action(
            n, existing, force=force, only_language=only_language
        )
        match action:
            case Action.DOWNLOAD:
                downloads.append(n)
            case Action.REPROCESS_ONLY:
                lang = (
                    existing[n].pipeline_language
                    or existing[n].language
                    or DEFAULT_LANGUAGE
                )
                reprocess.append(
                    PdfReady(
                        display_no=n,
                        pdf_path=PDF_DIR / f"{n}.pdf",
                        language=lang,
                    )
                )
            case Action.SKIP:
                skips += 1
    return downloads, reprocess, skips


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    setup_logging(verbose=args.verbose)

    if args.start > args.end:
        log.error("start (%d) > end (%d)", args.start, args.end)
        return 2
    if args.download_workers < 1:
        log.error("--download-workers must be >= 1")
        return 2

    PDF_DIR.mkdir(parents=True, exist_ok=True)
    IMG_DIR.mkdir(parents=True, exist_ok=True)

    endpoints: list[EndpointSpec] = args.endpoint
    log.info(
        "starting: range=%d..%d endpoints=%s download_workers=%d force=%s only_language=%s",
        args.start,
        args.end,
        ",".join(e.host for e in endpoints),
        args.download_workers,
        args.force,
        args.only_language or "any",
    )

    con = open_db()
    try:
        existing = read_existing(con, args.start, args.end)
        downloads, reprocess, skips = _plan_actions(
            range(args.start, args.end + 1),
            existing,
            force=args.force,
            only_language=args.only_language,
        )
        log.info(
            "plan: total=%d download=%d reprocess=%d skip=%d",
            args.end - args.start + 1,
            len(downloads),
            len(reprocess),
            skips,
        )

        pdf_queue: queue.Queue[PdfReady | None] = queue.Queue(
            maxsize=max(2 * len(endpoints), 2)
        )
        write_queue: queue.Queue[WriteRow | None] = queue.Queue()
        stop_event = threading.Event()

        writer = threading.Thread(
            target=db_writer, args=(write_queue, con), name="writer", daemon=True
        )
        writer.start()

        pipeline_threads: list[threading.Thread] = []
        for i, ep in enumerate(endpoints):
            t = threading.Thread(
                target=pipeline_worker,
                args=(ep, pdf_queue, write_queue, stop_event),
                name=f"pipe-{i}-{ep.host}",
                daemon=True,
            )
            t.start()
            pipeline_threads.append(t)

        for ready in reprocess:
            pdf_queue.put(ready)

        try:
            with ThreadPoolExecutor(
                max_workers=args.download_workers, thread_name_prefix="dl"
            ) as ex:
                futures = [
                    ex.submit(
                        download_one,
                        n,
                        pdf_queue,
                        write_queue,
                        stop_event,
                        args.only_language,
                    )
                    for n in downloads
                ]
                for f in futures:
                    f.result()
        except KeyboardInterrupt:
            log.warning("interrupted; draining pending work")
            stop_event.set()

        for _ in pipeline_threads:
            pdf_queue.put(None)
        for t in pipeline_threads:
            t.join()

        write_queue.put(None)
        writer.join()

        summary = summarise(con, args.start, args.end)
        for status, count in sorted(summary.items()):
            log.info("summary: %s=%d", status, count)
    finally:
        con.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
