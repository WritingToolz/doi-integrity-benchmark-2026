#!/usr/bin/env python3
"""
WritingToolz Live Empirical Benchmark: Academic DOI & Reference Integrity (2026)

Executes 4 reproducible live experiments against public scholarly infrastructure:
  1. CrossRef REST API: Cross-discipline reference DOI coverage across 500 peer-reviewed
     journal articles (100 per discipline across 5 domains, published >= 2020-01-01).
  2. doi.org Handle System API + Local Corpus Regex Audit:
     - Corpus-wide strict syntax validation across all collected cited DOIs.
     - Stratified live Handle resolution audit of 200 unique cited DOIs (40 per discipline).
  3. NCBI PMC ID Converter API + PubMed E-utilities:
     - Identifier mapping gap (CrossRef DOI -> PubMed PMID -> Open-Access PMC PMCID)
       across all 100 sampled Medicine & Clinical Research journal articles.
  4. CrossRef REST API (posted-content):
     - Preprint-to-Version-of-Record (`relation.is-preprint-of`) linking audit across
       100 sampled preprints (2022-01-01 to 2025-12-31).

Outputs:
  - data/doi-integrity-2026-dataset.json
  - data/doi-integrity-2026-summary.csv

Usage:
  python run_doi_integrity_benchmark.py [--out-dir ./data]
"""

from __future__ import annotations

import argparse
import concurrent.futures
import csv
import datetime as dt
import hashlib
import json
import re
import statistics
import sys
import threading
import time
import urllib.parse
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests

USER_AGENT = (
    "WritingToolz-Research-Benchmark/1.0 "
    "(https://writingtoolz.com/research; mailto:contact@writingtoolz.com)"
)
HEADERS = {
    "User-Agent": USER_AGENT,
    "Accept": "application/json",
}

STRICT_DOI_REGEX = re.compile(r"^10\.\d{4,9}/[-._;()/:A-Za-z0-9]+$")
DETERMINISTIC_SEED = "writingtoolz-doi-integrity-2026-v1"

DISCIPLINES: List[Dict[str, str]] = [
    {
        "id": "medicine_clinical",
        "name": "Medicine & Clinical Research",
        "query": "clinical medicine",
    },
    {
        "id": "computer_science_ai",
        "name": "Computer Science & AI",
        "query": "computer science machine learning",
    },
    {
        "id": "engineering",
        "name": "Engineering",
        "query": "mechanical electrical engineering",
    },
    {
        "id": "psychology_behavioral",
        "name": "Psychology & Behavioral Sciences",
        "query": "psychology cognitive behavioral",
    },
    {
        "id": "environmental_life",
        "name": "Environmental & Life Sciences",
        "query": "environmental ecology biology",
    },
]

REPO_ROOT = Path(__file__).resolve().parent
OUT_DIR = REPO_ROOT / "data"
DATASET_JSON_PATH = OUT_DIR / "doi-integrity-2026-dataset.json"
SUMMARY_CSV_PATH = OUT_DIR / "doi-integrity-2026-summary.csv"

_thread_local = threading.local()


def get_session() -> requests.Session:
    """Thread-local HTTP Keep-Alive session with polite headers."""
    sess = getattr(_thread_local, "session", None)
    if sess is None:
        sess = requests.Session()
        sess.headers.update(HEADERS)
        adapter = requests.adapters.HTTPAdapter(pool_connections=16, pool_maxsize=16)
        sess.mount("https://", adapter)
        sess.mount("http://", adapter)
        _thread_local.session = sess
    return sess


def pct(part: int, whole: int, digits: int = 2) -> float:
    if whole <= 0:
        return 0.0
    return round((part / whole) * 100.0, digits)


def http_get_json(
    url: str,
    timeout: Tuple[float, float] = (8.0, 30.0),
    retries: int = 2,
    allow_error_json: bool = False,
) -> Tuple[int, Optional[Dict[str, Any]], Optional[str]]:
    """Polite JSON GET with Keep-Alive, retries, and exponential backoff."""
    sess = get_session()
    last_err: Optional[str] = None
    for attempt in range(retries + 1):
        try:
            resp = sess.get(url, timeout=timeout)
            status = resp.status_code
            if status == 200:
                return status, resp.json(), None
            if allow_error_json:
                try:
                    data = resp.json()
                    if isinstance(data, dict):
                        return status, data, None
                except ValueError:
                    pass
            last_err = f"HTTP {status}: {resp.text[:200]}"
            if status in (429, 500, 502, 503, 504) and attempt < retries:
                retry_after = resp.headers.get("Retry-After")
                wait_s = float(retry_after) if (retry_after and retry_after.isdigit()) else (3.0 * (attempt + 1))
                time.sleep(min(wait_s, 15.0))
                continue
            return status, None, last_err
        except Exception as exc:
            last_err = f"{type(exc).__name__}: {exc}"
            if attempt < retries:
                time.sleep(1.0 * (attempt + 1))
                continue
            return 0, None, last_err
    return 0, None, last_err


def http_post_form_json(
    url: str,
    form_data: Dict[str, str],
    timeout: Tuple[float, float] = (8.0, 25.0),
    retries: int = 2,
) -> Tuple[int, Optional[Dict[str, Any]], Optional[str]]:
    """Polite form-POST JSON request for NCBI E-utilities."""
    sess = get_session()
    last_err: Optional[str] = None
    for attempt in range(retries + 1):
        try:
            resp = sess.post(url, data=form_data, timeout=timeout)
            status = resp.status_code
            if status == 200:
                return status, resp.json(), None
            last_err = f"HTTP {status}: {resp.text[:200]}"
            if status in (429, 500, 502, 503, 504) and attempt < retries:
                retry_after = resp.headers.get("Retry-After")
                wait_s = float(retry_after) if (retry_after and retry_after.isdigit()) else (3.0 * (attempt + 1))
                time.sleep(min(wait_s, 15.0))
                continue
            return status, None, last_err
        except Exception as exc:
            last_err = f"{type(exc).__name__}: {exc}"
            if attempt < retries:
                time.sleep(1.0 * (attempt + 1))
                continue
            return 0, None, last_err
    return 0, None, last_err


def extract_pub_year(item: Dict[str, Any]) -> Optional[int]:
    for key in ("published", "posted", "issued", "created"):
        part = item.get(key)
        if isinstance(part, dict):
            date_parts = part.get("date-parts")
            if isinstance(date_parts, list) and date_parts and isinstance(date_parts[0], list) and date_parts[0]:
                yr = date_parts[0][0]
                if isinstance(yr, int):
                    return yr
    return None


def classify_malformed_doi(raw_doi: str) -> str:
    if raw_doi != raw_doi.strip() or any(ch.isspace() for ch in raw_doi):
        return "contains_whitespace"
    if raw_doi.lower().startswith(("http://", "https://", "doi:")):
        return "contains_url_or_prefix"
    if not raw_doi.startswith("10."):
        return "invalid_prefix_not_10_dot"
    if not re.match(r"^10\.\d{4,9}/", raw_doi):
        return "invalid_registrant_code"
    if any(ord(ch) > 127 for ch in raw_doi):
        return "non_ascii_characters"
    return "disallowed_suffix_characters"


def run_experiment_1() -> Tuple[Dict[str, Any], Dict[str, List[str]], List[str]]:
    """
    Experiment 1: Cross-Discipline Reference DOI Coverage across 500 peer-reviewed journal articles.
    """
    print("\n[Experiment 1] Fetching 500 peer-reviewed journal articles (100 x 5 disciplines) from CrossRef...", flush=True)

    def fetch_discipline(disc: Dict[str, str]) -> Tuple[Dict[str, str], List[Dict[str, Any]], str]:
        params = urllib.parse.urlencode(
            {
                "query": disc["query"],
                "filter": "type:journal-article,has-references:true,from-pub-date:2020-01-01",
                "sample": "100",
                "select": "DOI,title,published,container-title,reference,references-count",
                "mailto": "contact@writingtoolz.com",
            }
        )
        url = f"https://api.crossref.org/works?{params}"
        t0 = time.time()
        status, data, err = http_get_json(url, timeout=(10.0, 60.0), retries=4)
        dt_s = time.time() - t0
        if status != 200 or not data or "message" not in data:
            raise RuntimeError(f"CrossRef Exp1 failed for {disc['name']}: status={status}, err={err}")
        items = data["message"].get("items", [])
        print(f"  - {disc['name']}: {len(items)} articles fetched in {dt_s:.1f}s", flush=True)
        return disc, items, url

    discipline_results: Dict[str, Tuple[Dict[str, str], List[Dict[str, Any]], str]] = {}
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        futs = [pool.submit(fetch_discipline, d) for d in DISCIPLINES]
        for fut in concurrent.futures.as_completed(futs):
            disc, items, url = fut.result()
            discipline_results[disc["id"]] = (disc, items, url)

    per_discipline: List[Dict[str, Any]] = []
    cited_dois_by_discipline: Dict[str, List[str]] = {}
    medicine_article_dois: List[str] = []

    total_articles = 0
    total_articles_with_refs = 0
    total_refs = 0
    total_with_doi = 0
    total_missing_doi = 0
    total_purely_unstructured = 0
    total_asserted_publisher = 0
    total_asserted_crossref = 0
    total_asserted_other = 0
    all_ref_counts: List[int] = []
    pub_year_counter: Counter = Counter()

    for disc in DISCIPLINES:
        _, items, _ = discipline_results[disc["id"]]
        d_articles = len(items)
        d_articles_with_refs = 0
        d_refs = 0
        d_with_doi = 0
        d_missing_doi = 0
        d_purely_unstructured = 0
        d_asserted_publisher = 0
        d_asserted_crossref = 0
        d_asserted_other = 0
        d_ref_counts: List[int] = []
        d_cited_dois: List[str] = []
        d_sample_articles: List[Dict[str, Any]] = []

        for item in items:
            doi = str(item.get("DOI", "")).strip()
            yr = extract_pub_year(item)
            if yr:
                pub_year_counter[yr] += 1
            if disc["id"] == "medicine_clinical" and doi:
                medicine_article_dois.append(doi)

            refs = item.get("reference")
            if not isinstance(refs, list):
                refs = []
            if len(refs) > 0:
                d_articles_with_refs += 1
            d_ref_counts.append(len(refs))

            if len(d_sample_articles) < 3 and doi:
                title_list = item.get("title") or []
                journal_list = item.get("container-title") or []
                d_sample_articles.append(
                    {
                        "doi": doi,
                        "title": title_list[0][:140] if title_list else "",
                        "journal": journal_list[0][:100] if journal_list else "",
                        "year": yr,
                        "reference_count": len(refs),
                    }
                )

            for ref in refs:
                if not isinstance(ref, dict):
                    continue
                d_refs += 1
                raw_ref_doi = ref.get("DOI")
                has_doi = isinstance(raw_ref_doi, str) and bool(raw_ref_doi.strip())
                has_structured_core = any(
                    isinstance(ref.get(k), str) and bool(ref.get(k).strip())
                    for k in ("author", "article-title", "journal-title")
                )
                has_unstructured = isinstance(ref.get("unstructured"), str) and bool(ref.get("unstructured").strip())

                if has_doi:
                    d_with_doi += 1
                    d_cited_dois.append(raw_ref_doi)
                    asserted_by = str(ref.get("doi-asserted-by", "")).strip().lower()
                    if asserted_by == "publisher":
                        d_asserted_publisher += 1
                    elif asserted_by == "crossref":
                        d_asserted_crossref += 1
                    else:
                        d_asserted_other += 1
                else:
                    d_missing_doi += 1
                    if not has_structured_core and has_unstructured:
                        d_purely_unstructured += 1

        cited_dois_by_discipline[disc["id"]] = d_cited_dois
        d_median = statistics.median(d_ref_counts) if d_ref_counts else 0
        d_mean = round(statistics.mean(d_ref_counts), 2) if d_ref_counts else 0.0

        per_discipline.append(
            {
                "id": disc["id"],
                "discipline": disc["name"],
                "query": disc["query"],
                "articles_sampled": d_articles,
                "articles_with_reference_array": d_articles_with_refs,
                "total_references": d_refs,
                "references_with_doi": d_with_doi,
                "references_missing_doi": d_missing_doi,
                "doi_coverage_pct": pct(d_with_doi, d_refs),
                "missing_doi_pct": pct(d_missing_doi, d_refs),
                "purely_unstructured_references": d_purely_unstructured,
                "purely_unstructured_pct": pct(d_purely_unstructured, d_refs),
                "doi_asserted_by_publisher": d_asserted_publisher,
                "doi_asserted_by_publisher_pct_of_dois": pct(d_asserted_publisher, d_with_doi),
                "doi_asserted_by_publisher_pct_of_all_refs": pct(d_asserted_publisher, d_refs),
                "doi_asserted_by_crossref": d_asserted_crossref,
                "doi_asserted_by_crossref_pct_of_dois": pct(d_asserted_crossref, d_with_doi),
                "doi_asserted_by_crossref_pct_of_all_refs": pct(d_asserted_crossref, d_refs),
                "doi_asserted_by_other": d_asserted_other,
                "median_references_per_paper": d_median,
                "mean_references_per_paper": d_mean,
                "sample_articles": d_sample_articles,
            }
        )

        total_articles += d_articles
        total_articles_with_refs += d_articles_with_refs
        total_refs += d_refs
        total_with_doi += d_with_doi
        total_missing_doi += d_missing_doi
        total_purely_unstructured += d_purely_unstructured
        total_asserted_publisher += d_asserted_publisher
        total_asserted_crossref += d_asserted_crossref
        total_asserted_other += d_asserted_other
        all_ref_counts.extend(d_ref_counts)

    exp1 = {
        "name": "Cross-Discipline Reference DOI Coverage",
        "source_api": "CrossRef REST API (/works)",
        "filter": "type:journal-article,has-references:true,from-pub-date:2020-01-01",
        "totals": {
            "articles_sampled": total_articles,
            "articles_with_reference_array": total_articles_with_refs,
            "total_references": total_refs,
            "references_with_doi": total_with_doi,
            "references_missing_doi": total_missing_doi,
            "doi_coverage_pct": pct(total_with_doi, total_refs),
            "missing_doi_pct": pct(total_missing_doi, total_refs),
            "purely_unstructured_references": total_purely_unstructured,
            "purely_unstructured_pct": pct(total_purely_unstructured, total_refs),
            "doi_asserted_by_publisher": total_asserted_publisher,
            "doi_asserted_by_publisher_pct_of_dois": pct(total_asserted_publisher, total_with_doi),
            "doi_asserted_by_publisher_pct_of_all_refs": pct(total_asserted_publisher, total_refs),
            "doi_asserted_by_crossref": total_asserted_crossref,
            "doi_asserted_by_crossref_pct_of_dois": pct(total_asserted_crossref, total_with_doi),
            "doi_asserted_by_crossref_pct_of_all_refs": pct(total_asserted_crossref, total_refs),
            "doi_asserted_by_other": total_asserted_other,
            "median_references_per_paper": statistics.median(all_ref_counts) if all_ref_counts else 0,
            "mean_references_per_paper": round(statistics.mean(all_ref_counts), 2) if all_ref_counts else 0.0,
            "min_references_per_paper": min(all_ref_counts) if all_ref_counts else 0,
            "max_references_per_paper": max(all_ref_counts) if all_ref_counts else 0,
            "publication_year_distribution": dict(sorted(pub_year_counter.items())),
        },
        "definitions": {
            "purely_unstructured": (
                "Reference entry lacking a non-empty DOI AND lacking all three structured core fields "
                "('author', 'article-title', 'journal-title') while containing a non-empty 'unstructured' string."
            )
        },
        "by_discipline": per_discipline,
    }
    return exp1, cited_dois_by_discipline, medicine_article_dois


def run_experiment_2(cited_dois_by_discipline: Dict[str, List[str]]) -> Dict[str, Any]:
    """
    Experiment 2:
      A. Corpus-wide strict regex syntax audit across ALL cited DOI strings in Experiment 1.
      B. Live doi.org Handle API resolution audit on a deterministic stratified sample of
         200 unique cited DOIs (40 per discipline).
    """
    print("\n[Experiment 2] Auditing DOI syntax across entire corpus and resolving 200 stratified DOIs via doi.org Handle API...", flush=True)

    # Part A: Full corpus syntax scan
    all_raw_dois: List[str] = []
    malformed_occurrences = 0
    malformed_reason_counts: Counter = Counter()
    malformed_examples: List[Dict[str, str]] = []
    trailing_period_count = 0
    unique_raw_dois_seen: set = set()
    unique_malformed_dois: set = set()

    for disc in DISCIPLINES:
        for raw_doi in cited_dois_by_discipline.get(disc["id"], []):
            all_raw_dois.append(raw_doi)
            unique_raw_dois_seen.add(raw_doi)
            if raw_doi.strip().endswith("."):
                trailing_period_count += 1
            if not STRICT_DOI_REGEX.match(raw_doi):
                malformed_occurrences += 1
                unique_malformed_dois.add(raw_doi)
                reason = classify_malformed_doi(raw_doi)
                malformed_reason_counts[reason] += 1
                if len(malformed_examples) < 12 and not any(e["doi"] == raw_doi for e in malformed_examples):
                    malformed_examples.append(
                        {"doi": raw_doi, "discipline": disc["name"], "reason": reason}
                    )

    print(
        f"  - Corpus regex scan: {len(all_raw_dois):,} cited DOIs ({len(unique_raw_dois_seen):,} unique), "
        f"{malformed_occurrences:,} malformed ({pct(malformed_occurrences, len(all_raw_dois), 3)}%)",
        flush=True,
    )

    # Part B: Deterministic, prefix-unbiased stratified sample of 40 unique DOIs per discipline (200 total)
    global_selected_lower: set = set()
    stratified_sample: List[Tuple[str, str, str]] = []

    for disc in DISCIPLINES:
        disc_unique_map: Dict[str, str] = {}
        for raw_doi in cited_dois_by_discipline.get(disc["id"], []):
            key = raw_doi.strip().lower()
            if key and key not in disc_unique_map and key not in global_selected_lower:
                disc_unique_map[key] = raw_doi

        ranked = sorted(
            disc_unique_map.items(),
            key=lambda kv: hashlib.sha256(f"{DETERMINISTIC_SEED}:{disc['id']}:{kv[0]}".encode("utf-8")).hexdigest(),
        )
        picked = ranked[:40]
        for key, raw_doi in picked:
            global_selected_lower.add(key)
            stratified_sample.append((disc["id"], disc["name"], raw_doi))

    def resolve_handle(entry: Tuple[str, str, str]) -> Dict[str, Any]:
        disc_id, disc_name, raw_doi = entry
        regex_valid = bool(STRICT_DOI_REGEX.match(raw_doi))
        encoded_doi = urllib.parse.quote(raw_doi.strip(), safe="/")
        url = f"https://doi.org/api/handles/{encoded_doi}"
        t0 = time.time()
        http_status, data, err = http_get_json(url, timeout=(5.0, 10.0), retries=1, allow_error_json=True)
        latency_ms = round((time.time() - t0) * 1000.0, 1)
        resp_code = data.get("responseCode") if isinstance(data, dict) else None
        return {
            "discipline_id": disc_id,
            "discipline": disc_name,
            "doi": raw_doi,
            "regex_valid": regex_valid,
            "http_status": http_status,
            "response_code": resp_code,
            "latency_ms": latency_ms,
            "error": err,
        }

    t_start = time.time()
    handle_results: List[Dict[str, Any]] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as pool:
        futs = [pool.submit(resolve_handle, item) for item in stratified_sample]
        for idx, fut in enumerate(concurrent.futures.as_completed(futs), start=1):
            handle_results.append(fut.result())
            if idx % 50 == 0 or idx == len(stratified_sample):
                print(
                    f"  - Handle API progress: {idx}/{len(stratified_sample)} ({time.time() - t_start:.1f}s)",
                    flush=True,
                )
    elapsed = round(time.time() - t_start, 2)

    resolved_ok = [r for r in handle_results if r["response_code"] == 1]
    not_found_100 = [r for r in handle_results if r["response_code"] == 100]
    other_error = [r for r in handle_results if r["response_code"] not in (1, 100)]
    sample_malformed = [r for r in handle_results if not r["regex_valid"]]
    latencies = [r["latency_ms"] for r in handle_results if r["latency_ms"] is not None]

    by_disc_resolution: List[Dict[str, Any]] = []
    for disc in DISCIPLINES:
        sub = [r for r in handle_results if r["discipline_id"] == disc["id"]]
        ok_n = sum(1 for r in sub if r["response_code"] == 1)
        nf_n = sum(1 for r in sub if r["response_code"] == 100)
        oth_n = sum(1 for r in sub if r["response_code"] not in (1, 100))
        by_disc_resolution.append(
            {
                "discipline": disc["name"],
                "tested": len(sub),
                "resolved_code_1": ok_n,
                "resolved_pct": pct(ok_n, len(sub)),
                "not_found_code_100": nf_n,
                "not_found_pct": pct(nf_n, len(sub)),
                "other_errors": oth_n,
                "other_errors_pct": pct(oth_n, len(sub)),
            }
        )

    return {
        "name": "Live doi.org Handle Resolution & Corpus Syntax Audit",
        "source_api": "doi.org Handle System REST API (/api/handles/{doi})",
        "strict_regex": STRICT_DOI_REGEX.pattern,
        "corpus_syntax_audit": {
            "total_cited_doi_occurrences": len(all_raw_dois),
            "unique_cited_dois": len(unique_raw_dois_seen),
            "valid_syntax_occurrences": len(all_raw_dois) - malformed_occurrences,
            "malformed_syntax_occurrences": malformed_occurrences,
            "malformed_syntax_pct": pct(malformed_occurrences, len(all_raw_dois), digits=3),
            "unique_malformed_dois": len(unique_malformed_dois),
            "unique_malformed_pct": pct(len(unique_malformed_dois), len(unique_raw_dois_seen), digits=3),
            "trailing_period_occurrences": trailing_period_count,
            "trailing_period_pct": pct(trailing_period_count, len(all_raw_dois), digits=3),
            "malformed_reason_breakdown": dict(malformed_reason_counts),
            "malformed_examples": malformed_examples,
        },
        "live_handle_audit": {
            "sample_size": len(handle_results),
            "per_discipline_target": 40,
            "sampling_method": f"Deterministic SHA-256 hash sort (seed='{DETERMINISTIC_SEED}'), 40 unique DOIs per discipline",
            "elapsed_seconds": elapsed,
            "resolved_code_1": len(resolved_ok),
            "resolved_pct": pct(len(resolved_ok), len(handle_results)),
            "not_found_code_100": len(not_found_100),
            "not_found_pct": pct(len(not_found_100), len(handle_results)),
            "other_error_or_timeout": len(other_error),
            "other_error_pct": pct(len(other_error), len(handle_results)),
            "malformed_in_sample": len(sample_malformed),
            "median_latency_ms": round(statistics.median(latencies), 1) if latencies else 0.0,
            "by_discipline": by_disc_resolution,
            "dead_or_unresolvable_examples": [
                {
                    "doi": r["doi"],
                    "discipline": r["discipline"],
                    "response_code": r["response_code"],
                    "http_status": r["http_status"],
                    "regex_valid": r["regex_valid"],
                }
                for r in (not_found_100 + other_error)[:15]
            ],
            "sample_valid_examples": [
                {
                    "doi": r["doi"],
                    "discipline": r["discipline"],
                    "response_code": r["response_code"],
                }
                for r in resolved_ok[:5]
            ],
        },
    }


def run_experiment_3(medicine_dois: List[str]) -> Dict[str, Any]:
    """
    Experiment 3: Biomedical CrossRef <-> PubMed ID (PMID) & Open-Access PMC ID (PMCID) Gap
    for the 100 sampled Medicine & Clinical Research article DOIs.
    """
    print(f"\n[Experiment 3] Mapping {len(medicine_dois)} Medicine & Clinical Research DOIs via NCBI PMC ID Converter & PubMed E-utilities...", flush=True)

    seen_lower: set = set()
    dois: List[str] = []
    for d in medicine_dois:
        dl = d.strip().lower()
        if dl and dl not in seen_lower:
            seen_lower.add(dl)
            dois.append(d.strip())

    # 3A: NCBI PMC ID Converter API (batches of 50)
    idconv_map: Dict[str, Dict[str, Any]] = {}
    for start in range(0, len(dois), 50):
        batch = dois[start : start + 50]
        params = urllib.parse.urlencode(
            {
                "tool": "WritingToolzBenchmark",
                "email": "contact@writingtoolz.com",
                "format": "json",
                "ids": ",".join(batch),
            }
        )
        url = f"https://www.ncbi.nlm.nih.gov/pmc/utils/idconv/v1.0/?{params}"
        status, data, err = http_get_json(url, timeout=(8.0, 25.0), retries=2)
        if status != 200 or not data or "records" not in data:
            raise RuntimeError(f"NCBI PMC ID Converter failed: status={status}, err={err}")
        for rec in data["records"]:
            req_id = str(rec.get("requested-id") or rec.get("doi") or "").strip().lower()
            if req_id:
                idconv_map[req_id] = {
                    "pmcid": str(rec["pmcid"]).strip() if rec.get("pmcid") else None,
                    "pmid": str(rec["pmid"]).strip() if rec.get("pmid") else None,
                    "status": rec.get("status", "ok"),
                }
        time.sleep(0.35)

    # 3B: PubMed E-utilities esearch + esummary (batches of 20 DOIs via form POST)
    pubmed_doi_to_ids: Dict[str, Dict[str, Optional[str]]] = {}
    all_found_pmids: List[str] = []

    for start in range(0, len(dois), 20):
        batch = dois[start : start + 20]
        term = " OR ".join(f'"{d}"[DOI]' for d in batch)
        status, data, err = http_post_form_json(
            "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi",
            {
                "db": "pubmed",
                "retmode": "json",
                "retmax": "100",
                "tool": "WritingToolzBenchmark",
                "email": "contact@writingtoolz.com",
                "term": term,
            },
            timeout=(8.0, 25.0),
            retries=2,
        )
        if status == 200 and data and "esearchresult" in data:
            idlist = data["esearchresult"].get("idlist", [])
            all_found_pmids.extend(str(p) for p in idlist)
        else:
            print(f"  ! PubMed esearch warning (batch {start}): status={status}, err={err}", flush=True)
        time.sleep(0.4)

    unique_pmids = list(dict.fromkeys(all_found_pmids))
    for start in range(0, len(unique_pmids), 100):
        batch_pmids = unique_pmids[start : start + 100]
        status, data, err = http_post_form_json(
            "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi",
            {
                "db": "pubmed",
                "retmode": "json",
                "tool": "WritingToolzBenchmark",
                "email": "contact@writingtoolz.com",
                "id": ",".join(batch_pmids),
            },
            timeout=(8.0, 25.0),
            retries=2,
        )
        if status == 200 and data and "result" in data:
            res = data["result"]
            for pmid in batch_pmids:
                doc = res.get(pmid)
                if not isinstance(doc, dict):
                    continue
                articleids = doc.get("articleids", [])
                doc_doi: Optional[str] = None
                doc_pmc: Optional[str] = None
                for aid in articleids:
                    if not isinstance(aid, dict):
                        continue
                    idtype = str(aid.get("idtype", "")).lower()
                    val = str(aid.get("value", "")).strip()
                    if idtype == "doi" and val:
                        doc_doi = val.lower()
                    elif idtype == "pmc" and val:
                        doc_pmc = val
                if doc_doi:
                    pubmed_doi_to_ids[doc_doi] = {"pmid": pmid, "pmcid": doc_pmc}
        time.sleep(0.4)

    with_pmid = 0
    with_pmcid = 0
    with_both = 0
    pmid_only_no_pmcid = 0
    pmcid_only_no_pmid = 0
    unmapped_both = 0
    idconv_only_pmid_count = 0
    idconv_only_pmcid_count = 0

    mapped_examples: List[Dict[str, Any]] = []
    pmid_only_examples: List[Dict[str, Any]] = []
    unmapped_examples: List[str] = []

    for d in dois:
        dl = d.lower()
        ic = idconv_map.get(dl, {})
        pm = pubmed_doi_to_ids.get(dl, {})

        if ic.get("pmid"):
            idconv_only_pmid_count += 1
        if ic.get("pmcid"):
            idconv_only_pmcid_count += 1

        final_pmid = pm.get("pmid") or ic.get("pmid")
        final_pmcid = ic.get("pmcid") or pm.get("pmcid")

        if final_pmid:
            with_pmid += 1
        if final_pmcid:
            with_pmcid += 1

        if final_pmid and final_pmcid:
            with_both += 1
            if len(mapped_examples) < 5:
                mapped_examples.append({"doi": d, "pmid": final_pmid, "pmcid": final_pmcid})
        elif final_pmid and not final_pmcid:
            pmid_only_no_pmcid += 1
            if len(pmid_only_examples) < 5:
                pmid_only_examples.append({"doi": d, "pmid": final_pmid, "pmcid": None})
        elif final_pmcid and not final_pmid:
            pmcid_only_no_pmid += 1
        else:
            unmapped_both += 1
            if len(unmapped_examples) < 5:
                unmapped_examples.append(d)

    total = len(dois)
    print(
        f"  - Total={total} | PMID={with_pmid} ({pct(with_pmid, total)}%) | "
        f"PMCID={with_pmcid} ({pct(with_pmcid, total)}%) | "
        f"PMID-only={pmid_only_no_pmcid} | Unindexed={unmapped_both}",
        flush=True,
    )

    return {
        "name": "Biomedical CrossRef DOI to PubMed (PMID) & PMC (PMCID) Identifier Gap",
        "source_apis": [
            "NCBI PMC ID Converter API (idconv/v1.0 -> pmc.ncbi.nlm.nih.gov/tools/idconv/api/v1/articles/)",
            "NCBI PubMed E-utilities (esearch.fcgi + esummary.fcgi)",
        ],
        "sample_size": total,
        "mapped_to_pmid": with_pmid,
        "mapped_to_pmid_pct": pct(with_pmid, total),
        "mapped_to_pmcid": with_pmcid,
        "mapped_to_pmcid_pct": pct(with_pmcid, total),
        "mapped_to_both_pmid_and_pmcid": with_both,
        "mapped_to_both_pct": pct(with_both, total),
        "pmid_only_no_pmcid": pmid_only_no_pmcid,
        "pmid_only_no_pmcid_pct": pct(pmid_only_no_pmcid, total),
        "pmcid_only_no_pmid": pmcid_only_no_pmid,
        "unmapped_no_pmid_no_pmcid": unmapped_both,
        "unmapped_pct": pct(unmapped_both, total),
        "pmc_idconv_api_only_pmid": idconv_only_pmid_count,
        "pmc_idconv_api_only_pmid_pct": pct(idconv_only_pmid_count, total),
        "pmc_idconv_api_only_pmcid": idconv_only_pmcid_count,
        "pmc_idconv_api_only_pmcid_pct": pct(idconv_only_pmcid_count, total),
        "examples_both_mapped": mapped_examples,
        "examples_pmid_only": pmid_only_examples,
        "examples_unmapped": unmapped_examples,
    }


def run_experiment_4() -> Dict[str, Any]:
    """
    Experiment 4: Preprint-to-Published Version-of-Record (`relation.is-preprint-of`) Linking
    across 100 real CrossRef posted-content records (2022-01-01 to 2025-12-31).
    """
    print("\n[Experiment 4] Auditing 100 CrossRef preprints (posted-content, 2022-2025) for Version-of-Record links...", flush=True)
    params = urllib.parse.urlencode(
        {
            "filter": "type:posted-content,from-pub-date:2022-01-01,until-pub-date:2025-12-31",
            "sample": "100",
            "mailto": "contact@writingtoolz.com",
        }
    )
    url = f"https://api.crossref.org/works?{params}"
    t0 = time.time()
    status, data, err = http_get_json(url, timeout=(10.0, 60.0), retries=4)
    dt_s = round(time.time() - t0, 1)
    if status != 200 or not data or "message" not in data:
        raise RuntimeError(f"CrossRef Exp4 failed: status={status}, err={err}")

    items = data["message"].get("items", [])
    print(f"  - Fetched {len(items)} posted-content records in {dt_s}s", flush=True)

    linked_vor = 0
    unlinked = 0
    other_relation_only = 0
    subtype_counter: Counter = Counter()
    server_stats: Dict[str, Dict[str, int]] = {}
    year_stats: Dict[int, Dict[str, int]] = {}
    linked_examples: List[Dict[str, Any]] = []
    unlinked_examples: List[Dict[str, Any]] = []

    for item in items:
        doi = str(item.get("DOI", "")).strip()
        subtype = str(item.get("subtype") or "unspecified").strip().lower()
        subtype_counter[subtype] += 1

        server = None
        inst = item.get("institution")
        if isinstance(inst, list) and inst and isinstance(inst[0], dict) and inst[0].get("name"):
            server = str(inst[0]["name"]).strip()
        if not server and item.get("group-title"):
            server = str(item["group-title"]).strip()
        if not server and item.get("publisher"):
            server = str(item["publisher"]).strip()
        server = server or "Unknown Repository"

        yr = extract_pub_year(item)

        relation = item.get("relation")
        is_preprint_of = []
        other_rels: List[str] = []
        if isinstance(relation, dict):
            raw_ipo = relation.get("is-preprint-of")
            if isinstance(raw_ipo, list) and len(raw_ipo) > 0:
                is_preprint_of = raw_ipo
            other_rels = [k for k, v in relation.items() if k != "is-preprint-of" and v]

        has_vor_link = len(is_preprint_of) > 0
        if has_vor_link:
            linked_vor += 1
            if len(linked_examples) < 6:
                vor_id = is_preprint_of[0].get("id") if isinstance(is_preprint_of[0], dict) else None
                title_list = item.get("title") or []
                linked_examples.append(
                    {
                        "preprint_doi": doi,
                        "vor_doi": vor_id,
                        "server": server,
                        "year": yr,
                        "title": title_list[0][:120] if title_list else "",
                    }
                )
        else:
            unlinked += 1
            if other_rels:
                other_relation_only += 1
            if len(unlinked_examples) < 5:
                title_list = item.get("title") or []
                unlinked_examples.append(
                    {
                        "preprint_doi": doi,
                        "server": server,
                        "year": yr,
                        "title": title_list[0][:120] if title_list else "",
                    }
                )

        s_entry = server_stats.setdefault(server, {"total": 0, "linked": 0})
        s_entry["total"] += 1
        if has_vor_link:
            s_entry["linked"] += 1

        if yr is not None:
            y_entry = year_stats.setdefault(yr, {"total": 0, "linked": 0})
            y_entry["total"] += 1
            if has_vor_link:
                y_entry["linked"] += 1

    total = len(items)
    top_servers = [
        {
            "server": srv,
            "total": st["total"],
            "linked_vor": st["linked"],
            "linked_pct": pct(st["linked"], st["total"]),
        }
        for srv, st in sorted(server_stats.items(), key=lambda kv: (-kv[1]["total"], kv[0]))[:10]
    ]
    by_year = [
        {
            "year": yr,
            "total": st["total"],
            "linked_vor": st["linked"],
            "linked_pct": pct(st["linked"], st["total"]),
        }
        for yr, st in sorted(year_stats.items())
    ]

    print(
        f"  - Total={total} | Linked to VoR (is-preprint-of)={linked_vor} ({pct(linked_vor, total)}%) | "
        f"Unlinked={unlinked} ({pct(unlinked, total)}%)",
        flush=True,
    )

    return {
        "name": "Preprint-to-Published Version-of-Record (is-preprint-of) Linking",
        "source_api": "CrossRef REST API (/works)",
        "filter": "type:posted-content,from-pub-date:2022-01-01,until-pub-date:2025-12-31",
        "sample_size": total,
        "linked_to_vor": linked_vor,
        "linked_to_vor_pct": pct(linked_vor, total),
        "unlinked_preprints": unlinked,
        "unlinked_preprints_pct": pct(unlinked, total),
        "unlinked_with_other_relations": other_relation_only,
        "subtype_distribution": dict(subtype_counter),
        "by_year": by_year,
        "top_repositories": top_servers,
        "linked_examples": linked_examples,
        "unlinked_examples": unlinked_examples,
    }


def write_outputs(dataset: Dict[str, Any]) -> None:
    OUT_DIR.mkdir(parents=True, exist_ok=True)

    with DATASET_JSON_PATH.open("w", encoding="utf-8", newline="\n") as fh:
        json.dump(dataset, fh, indent=2, ensure_ascii=False)

    exp1 = dataset["experiments"]["experiment_1_cross_discipline_coverage"]
    exp2 = dataset["experiments"]["experiment_2_handle_resolution_and_syntax"]
    exp3 = dataset["experiments"]["experiment_3_biomedical_pmid_pmcid_gap"]
    exp4 = dataset["experiments"]["experiment_4_preprint_vor_linking"]

    with SUMMARY_CSV_PATH.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.writer(fh)
        writer.writerow(
            [
                "section",
                "metric_or_discipline",
                "sample_n",
                "total_references",
                "count_primary",
                "pct_primary",
                "count_secondary",
                "pct_secondary",
                "median_value",
                "notes",
            ]
        )

        for row in exp1["by_discipline"]:
            writer.writerow(
                [
                    "experiment_1_discipline",
                    row["discipline"],
                    row["articles_sampled"],
                    row["total_references"],
                    row["references_with_doi"],
                    f"{row['doi_coverage_pct']:.2f}%",
                    row["purely_unstructured_references"],
                    f"{row['purely_unstructured_pct']:.2f}%",
                    row["median_references_per_paper"],
                    f"missing_doi={row['references_missing_doi']} ({row['missing_doi_pct']:.2f}%); publisher_asserted={row['doi_asserted_by_publisher_pct_of_dois']:.2f}%; crossref_asserted={row['doi_asserted_by_crossref_pct_of_dois']:.2f}%",
                ]
            )

        t1 = exp1["totals"]
        writer.writerow(
            [
                "experiment_1_total",
                "All 5 Disciplines Combined",
                t1["articles_sampled"],
                t1["total_references"],
                t1["references_with_doi"],
                f"{t1['doi_coverage_pct']:.2f}%",
                t1["purely_unstructured_references"],
                f"{t1['purely_unstructured_pct']:.2f}%",
                t1["median_references_per_paper"],
                f"missing_doi={t1['references_missing_doi']} ({t1['missing_doi_pct']:.2f}%); publisher_asserted={t1['doi_asserted_by_publisher_pct_of_dois']:.2f}%; crossref_asserted={t1['doi_asserted_by_crossref_pct_of_dois']:.2f}%",
            ]
        )

        cs = exp2["corpus_syntax_audit"]
        lh = exp2["live_handle_audit"]
        writer.writerow(
            [
                "experiment_2_syntax",
                "Corpus-Wide Strict DOI Regex Audit",
                cs["total_cited_doi_occurrences"],
                cs["total_cited_doi_occurrences"],
                cs["valid_syntax_occurrences"],
                f"{100.0 - cs['malformed_syntax_pct']:.3f}%",
                cs["malformed_syntax_occurrences"],
                f"{cs['malformed_syntax_pct']:.3f}%",
                "",
                f"unique_dois={cs['unique_cited_dois']}; unique_malformed={cs['unique_malformed_dois']}; trailing_period={cs['trailing_period_occurrences']}",
            ]
        )
        writer.writerow(
            [
                "experiment_2_handle",
                "Stratified Live doi.org Handle Resolution",
                lh["sample_size"],
                lh["sample_size"],
                lh["resolved_code_1"],
                f"{lh['resolved_pct']:.2f}%",
                lh["not_found_code_100"],
                f"{lh['not_found_pct']:.2f}%",
                f"{lh['median_latency_ms']}ms",
                f"other_errors={lh['other_error_or_timeout']} ({lh['other_error_pct']:.2f}%)",
            ]
        )

        writer.writerow(
            [
                "experiment_3_ncbi",
                "Biomedical CrossRef DOI -> PMID & PMCID Mapping",
                exp3["sample_size"],
                exp3["sample_size"],
                exp3["mapped_to_pmid"],
                f"{exp3['mapped_to_pmid_pct']:.2f}%",
                exp3["mapped_to_pmcid"],
                f"{exp3['mapped_to_pmcid_pct']:.2f}%",
                "",
                f"pmid_only={exp3['pmid_only_no_pmcid']} ({exp3['pmid_only_no_pmcid_pct']:.2f}%); unmapped={exp3['unmapped_no_pmid_no_pmcid']} ({exp3['unmapped_pct']:.2f}%); pmc_idconv_pmid={exp3['pmc_idconv_api_only_pmid']}",
            ]
        )

        writer.writerow(
            [
                "experiment_4_preprints",
                "Preprint -> Version of Record (is-preprint-of)",
                exp4["sample_size"],
                exp4["sample_size"],
                exp4["linked_to_vor"],
                f"{exp4['linked_to_vor_pct']:.2f}%",
                exp4["unlinked_preprints"],
                f"{exp4['unlinked_preprints_pct']:.2f}%",
                "",
                f"unlinked_with_other_relations={exp4['unlinked_with_other_relations']}",
            ]
        )


def print_summary_table(dataset: Dict[str, Any]) -> None:
    exp1 = dataset["experiments"]["experiment_1_cross_discipline_coverage"]
    exp2 = dataset["experiments"]["experiment_2_handle_resolution_and_syntax"]
    exp3 = dataset["experiments"]["experiment_3_biomedical_pmid_pmcid_gap"]
    exp4 = dataset["experiments"]["experiment_4_preprint_vor_linking"]

    print("\n" + "=" * 96)
    print("WRITINGTOOLZ 2026 EMPIRICAL DOI & REFERENCE INTEGRITY BENCHMARK — LIVE RESULTS")
    print("=" * 96)
    print(f"Collected UTC : {dataset['metadata']['collected_at_utc']}")
    print(f"Benchmark Date: {dataset['metadata']['benchmark_date']}")
    print(f"Total Runtime : {dataset['metadata']['runtime_seconds']}s")

    print("\n[1] CROSS-DISCIPLINE REFERENCE DOI COVERAGE (N = 500 PAPERS)")
    print(f"{'Discipline':<34} {'Papers':>6} {'Refs':>8} {'DOI Cov':>9} {'No DOI':>9} {'Unstruct':>9} {'Med':>5}")
    print("-" * 96)
    for row in exp1["by_discipline"]:
        print(
            f"{row['discipline']:<34} {row['articles_sampled']:>6} {row['total_references']:>8,} "
            f"{row['doi_coverage_pct']:>8.2f}% {row['missing_doi_pct']:>8.2f}% "
            f"{row['purely_unstructured_pct']:>8.2f}% {row['median_references_per_paper']:>5.1f}"
        )
    t = exp1["totals"]
    print("-" * 96)
    print(
        f"{'ALL 5 DISCIPLINES':<34} {t['articles_sampled']:>6} {t['total_references']:>8,} "
        f"{t['doi_coverage_pct']:>8.2f}% {t['missing_doi_pct']:>8.2f}% "
        f"{t['purely_unstructured_pct']:>8.2f}% {t['median_references_per_paper']:>5.1f}"
    )
    print(
        f"DOI Assertion Split (of {t['references_with_doi']:,} DOIs): "
        f"publisher={t['doi_asserted_by_publisher']:,} ({t['doi_asserted_by_publisher_pct_of_dois']:.2f}%), "
        f"crossref={t['doi_asserted_by_crossref']:,} ({t['doi_asserted_by_crossref_pct_of_dois']:.2f}%), "
        f"other={t['doi_asserted_by_other']:,}"
    )

    cs = exp2["corpus_syntax_audit"]
    lh = exp2["live_handle_audit"]
    print("\n[2] CORPUS SYNTAX & LIVE doi.org HANDLE RESOLUTION")
    print(
        f"Corpus Regex Audit ({cs['total_cited_doi_occurrences']:,} cited DOIs / {cs['unique_cited_dois']:,} unique): "
        f"malformed={cs['malformed_syntax_occurrences']:,} ({cs['malformed_syntax_pct']:.3f}%), "
        f"trailing_period={cs['trailing_period_occurrences']:,} ({cs['trailing_period_pct']:.3f}%)"
    )
    print(
        f"Live Handle Resolution (n={lh['sample_size']} stratified): "
        f"code 1 (valid)={lh['resolved_code_1']} ({lh['resolved_pct']:.2f}%), "
        f"code 100 (not found)={lh['not_found_code_100']} ({lh['not_found_pct']:.2f}%), "
        f"other={lh['other_error_or_timeout']} ({lh['other_error_pct']:.2f}%), "
        f"median_latency={lh['median_latency_ms']}ms"
    )

    print("\n[3] BIOMEDICAL CROSSREF -> PUBMED (PMID) & PMC (PMCID) GAP")
    print(
        f"Medicine DOIs (n={exp3['sample_size']}): "
        f"PMID={exp3['mapped_to_pmid']} ({exp3['mapped_to_pmid_pct']:.2f}%), "
        f"PMCID={exp3['mapped_to_pmcid']} ({exp3['mapped_to_pmcid_pct']:.2f}%), "
        f"PMID-only={exp3['pmid_only_no_pmcid']} ({exp3['pmid_only_no_pmcid_pct']:.2f}%), "
        f"Unmapped={exp3['unmapped_no_pmid_no_pmcid']} ({exp3['unmapped_pct']:.2f}%)"
    )
    print(
        f"  (PMC ID Converter alone resolved {exp3['pmc_idconv_api_only_pmid']} PMIDs / "
        f"{exp3['pmc_idconv_api_only_pmcid']} PMCIDs)"
    )

    print("\n[4] PREPRINT -> VERSION-OF-RECORD (is-preprint-of) LINKING")
    print(
        f"CrossRef posted-content 2022-2025 (n={exp4['sample_size']}): "
        f"linked VoR={exp4['linked_to_vor']} ({exp4['linked_to_vor_pct']:.2f}%), "
        f"unlinked={exp4['unlinked_preprints']} ({exp4['unlinked_preprints_pct']:.2f}%)"
    )
    print("=" * 96)
    print(f"Saved JSON: {DATASET_JSON_PATH} ({DATASET_JSON_PATH.stat().st_size:,} bytes)")
    print(f"Saved CSV : {SUMMARY_CSV_PATH} ({SUMMARY_CSV_PATH.stat().st_size:,} bytes)")


def main() -> int:
    global OUT_DIR, DATASET_JSON_PATH, SUMMARY_CSV_PATH
    parser = argparse.ArgumentParser(
        description="Run the 2026 WritingToolz DOI & Reference Integrity Benchmark"
    )
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=OUT_DIR,
        help="Directory for JSON/CSV benchmark outputs (default: ./data)",
    )
    cli_args = parser.parse_args()
    OUT_DIR = cli_args.out_dir.resolve()
    DATASET_JSON_PATH = OUT_DIR / "doi-integrity-2026-dataset.json"
    SUMMARY_CSV_PATH = OUT_DIR / "doi-integrity-2026-summary.csv"
    t0 = time.time()
    exp1, cited_dois_by_discipline, medicine_article_dois = run_experiment_1()
    exp2 = run_experiment_2(cited_dois_by_discipline)
    exp3 = run_experiment_3(medicine_article_dois)
    exp4 = run_experiment_4()
    total_runtime = round(time.time() - t0, 2)

    now_utc = dt.datetime.now(dt.timezone.utc)
    dataset: Dict[str, Any] = {
        "schema_version": "1.0.0",
        "study_slug": "academic-doi-reference-integrity-2026",
        "metadata": {
            "title": "Academic DOI & Reference Integrity Benchmark (2026)",
            "organization": "WritingToolz Limited",
            "benchmark_date": "2026-12-29",
            "collected_at_utc": now_utc.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "runtime_seconds": total_runtime,
            "script": "run_doi_integrity_benchmark.py",
            "user_agent": USER_AGENT,
            "apis_queried": [
                "https://api.crossref.org/works",
                "https://doi.org/api/handles/{doi}",
                "https://www.ncbi.nlm.nih.gov/pmc/utils/idconv/v1.0/",
                "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi",
                "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esummary.fcgi",
            ],
        },
        "experiments": {
            "experiment_1_cross_discipline_coverage": exp1,
            "experiment_2_handle_resolution_and_syntax": exp2,
            "experiment_3_biomedical_pmid_pmcid_gap": exp3,
            "experiment_4_preprint_vor_linking": exp4,
        },
    }

    write_outputs(dataset)
    print_summary_table(dataset)
    return 0


if __name__ == "__main__":
    sys.exit(main())
