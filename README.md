# AI Personalized Review Scheduler — Research Workspace

**Project:** A Forgetting-Aware Review Ranking System for Personalized Learning
**Stage:** Literature review → research-question formulation (pre-RQ)

A unified system combining *forgetting-aware knowledge tracing* with a
personalized review **ranking** mechanism — going beyond fixed-interval
scheduling (SM-2, FSRS) toward dynamic, context-aware review prioritization.

## Folder structure

```
ScheduleLearn/
├── research_papers.csv      Master paper index: Title, Year, Venue, Topic Group (109 papers)
├── scripts/
│   ├── download_papers.py   Resolves each paper to an OA PDF and downloads it (resumable)
│   └── requirements.txt
├── papers/                  Downloaded PDFs, filed under papers/<Topic Group>/   (git-ignored)
├── logs/
│   └── download_log.csv     Download state — one row per paper (status/source/url/file)
├── notes/                   Per-paper reading notes  (copy TEMPLATE.md)
└── synthesis/               Analysis built from the papers
    ├── literature_map.md
    ├── gap_analysis.md
    └── research_questions.md
```

## Topic groups (16)

`01 Surveys & Overview` · `02 Deep KT` · `03 Bayesian KT` ·
`04 Attention & Memory KT` · `05 Forgetting-Aware KT` ·
`06 IRT & Cognitive Diagnosis` · `07 GNN-based KT` · `08 Spaced Repetition` ·
`09 Memory Models (SM-2 FSRS)` · `10 Exercise & Review Recommendation` ·
`11 Adaptive Path & RL` · `12 JITAI & Notification` · `13 XAI for Education` ·
`14 Learning Analytics` · `15 Contrastive & LLM KT` · `16 Personalized Learning`

## Downloading the papers

```bash
pip install -r scripts/requirements.txt

python scripts/download_papers.py --limit 5      # test on first 5 pending
python scripts/download_papers.py                # download everything pending
python scripts/download_papers.py --retry errors # re-attempt failed / paywalled
```

The script resolves each paper (no DOI/URL in the CSV) via **OpenAlex → arXiv →
Semantic Scholar → Unpaywall**, downloads the open-access PDF when one exists,
and records the outcome in `logs/download_log.csv`. It is **resumable**:
re-running skips papers already `downloaded`. Paywalled papers with no OA copy
are logged as `no_oa_pdf` with their DOI / landing page for manual retrieval.

Note: many ACM / IEEE / Springer / Elsevier papers are genuinely paywalled and
will stay `no_oa_pdf` — that is expected, not a failure. Realistically ~half the
list is open-access-retrievable; grab the rest manually via the logged DOI.

**Log status values:** `downloaded` · `no_oa_pdf` (paywalled, see DOI/landing)
· `not_found` (no metadata match) · `error`.
