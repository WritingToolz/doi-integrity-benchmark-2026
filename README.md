# 2026 DOI & Reference Integrity Benchmark

[![DOI](https://zenodo.org/badge/DOI/10.5281/zenodo.25814184.svg)](https://doi.org/10.5281/zenodo.25814184) [![License: MIT](https://img.shields.io/badge/Code-MIT-blue.svg)](LICENSE) [![Data: CC BY 4.0](https://img.shields.io/badge/Data-CC%20BY%204.0-lightgrey.svg)](https://creativecommons.org/licenses/by/4.0/)

Reproducible Python benchmark and open dataset auditing **500 peer-reviewed journal articles (20,839 references across five disciplines)**, **200 stratified live `doi.org` handles**, **100 clinical PubMed/PMC identifier mappings**, and **100 CrossRef preprints** against public scholarly registries.

- **Archival DOI (Zenodo / CERN):** [10.5281/zenodo.25814184](https://doi.org/10.5281/zenodo.25814184) ([Zenodo record](https://zenodo.org/records/25814184))
- **Full Interactive Study & Analysis:** [WritingToolz Research & Data — 2026 DOI & Reference Integrity Study](https://writingtoolz.com/research/academic-doi-reference-integrity-2026)
- **Live Browser DOI Checker:** [WritingToolz DOI Verifier](https://writingtoolz.com/citations/doi-verifier)
- **In-Text & Bibliography Audit:** [WritingToolz Citation Verifier](https://writingtoolz.com/citations/citation-verifier)
- **Bulk PMID / PMCID Lookup:** [WritingToolz Identifier Converter](https://writingtoolz.com/identifier-converter)
- **Publisher:** WritingToolz Limited (`RC 9939243`) · [writingtoolz.com](https://writingtoolz.com)

---

## Headline Findings (Audited December 29, 2026)

| Experiment | Sample | Key Result |
| --- | --- | --- |
| **1. Cross-Discipline Reference DOI Coverage** | `500` journal articles (`20,839` references across 5 fields, published `≥ 2020`) | **`81.53%`** carried a DOI (`16,990 / 20,839`); **`18.47%`** lacked one (`5.99%` purely unstructured text). Coverage ranged from **`90.23%`** in Environmental & Life Sciences down to **`72.40%`** in Computer Science & AI. |
| **2. Corpus Syntax & Live `doi.org` Handle Resolution** | `16,990` cited DOI occurrences (`15,913` unique) + `200` stratified live lookups | **`4.45%`** (`756` occurrences / `734` unique DOIs) failed strict ASCII syntax — **`81.35%`** (`615`) caused by an invisible Unicode typographic hyphen (`U+2010`) masquerading as an ASCII dash (`U+002D`). **`99.50%`** (`199 / 200`) resolved live (`code 1`); **`0.50%`** (`1 / 200`) returned Handle Not Found (`code 100`) despite valid syntax. |
| **3. Biomedical CrossRef → PubMed & PMC Gap** | `100` clinical medicine DOIs | **`82.0%`** mapped to a PubMed PMID, **`85.0%`** mapped to an open-access PMC PMCID, **`4.0%`** had a PMID only, and **`11.0%`** had neither. |
| **4. Preprint → Published Journal Linking** | `100` CrossRef `posted-content` preprints (`2022–2025`) | Only **`14.0%`** (`14 / 100`) declared an explicit `is-preprint-of` metadata link to a published Version of Record (`86.0%` unlinked). |

![DOI Coverage by Discipline](figures/fig1-doi-coverage-by-discipline.svg)

![DOI Syntax Failures and Live Handle Resolution](figures/fig2-doi-syntax-and-handles.svg)

---

## Repository Contents

| Path | Description | License |
| --- | --- | --- |
| [`run_doi_integrity_benchmark.py`](run_doi_integrity_benchmark.py) | Standalone Python 3.11+ script querying CrossRef REST API, `doi.org` Handle API, NCBI PMC ID Converter, and PubMed E-utilities | MIT |
| [`data/doi-integrity-2026-dataset.json`](data/doi-integrity-2026-dataset.json) | Full structured benchmark snapshot (per-discipline counts, syntax failure breakdown, handle latencies, biomedical ID mappings, preprint linkage) | CC BY 4.0 |
| [`data/doi-integrity-2026-summary.csv`](data/doi-integrity-2026-summary.csv) | Flat summary table ready for R, Python, or Excel analysis | CC BY 4.0 |
| [`figures/`](figures/) | 5 publication-ready SVG charts generated verbatim from the open dataset | CC BY 4.0 |
| [`CITATION.cff`](CITATION.cff) | Machine-readable citation metadata (GitHub & Zenodo compatible) | CC0 / MIT |

---

## Reproducing the Benchmark

```bash
python3 -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Writes fresh JSON and CSV outputs into ./data/ (or pass --out-dir ./my_run)
python run_doi_integrity_benchmark.py
```

*Note: All upstream APIs queried (`api.crossref.org`, `doi.org/api/handles`, `ncbi.nlm.nih.gov/pmc/utils/idconv`, `eutils.ncbi.nlm.nih.gov`) are public and require no API keys. Because live scholarly registries update continuously, newly reproduced runs may show small natural drift compared to the December 29, 2026 snapshot in `data/`.*

---

## How to Cite

### APA 7th
> WritingToolz Limited. (2026). *DOI & Reference Integrity Benchmark (2026): Live Audit of 20,839 References Across Five Disciplines* (Version 1.0.0) [Data set]. Zenodo / WritingToolz Research. https://doi.org/10.5281/zenodo.25814184

### BibTeX
```bibtex
@dataset{writingtoolz2026doi,
  author      = {{WritingToolz Limited}},
  title       = {DOI \& Reference Integrity Benchmark (2026): Live Audit of 20,839 References Across Five Disciplines},
  publisher   = {Zenodo / WritingToolz Research},
  version     = {1.0.0},
  year        = {2026},
  month       = dec,
  doi         = {10.5281/zenodo.25814184},
  url         = {https://writingtoolz.com/research/academic-doi-reference-integrity-2026}
}
```

---

## License

- **Code (`run_doi_integrity_benchmark.py`):** [MIT License](LICENSE)
- **Dataset & Figures (`data/`, `figures/`):** [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/) — free to share, analyze, and adapt with attribution to WritingToolz Research (`https://writingtoolz.com/research/academic-doi-reference-integrity-2026`).
