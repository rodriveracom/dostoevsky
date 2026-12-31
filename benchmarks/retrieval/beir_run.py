#!/usr/bin/env python3
"""Ranking accuracy of dostoevsky-mem and SQLite FTS5 (with and without porter stemming), all BM25, on a BEIR corpus's test queries. No timing.

Usage: beir_run.py --corpus fiqa|scifact --zip CORPUS.zip --bin dostoevsky --work EMPTY_DIR

The zip is refused unless it is the pinned one: the file of that name under
https://public.ukp.informatik.tu-darmstadt.de/thakur/BEIR/datasets/ as downloaded on 2026-12-30.
FTS5 and dostoevsky-mem tokenize differently (see fts5_run.py), so a
difference in the figures is a difference of the whole retrieval as shipped, not of BM25. As trec_eval does, scoring
orders each query's documents by score, ties by document id descending, and ignores the run file's rank column.
Standard library only."""
import argparse
import hashlib
import json
import math
import random
import subprocess
import sys
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
PINS = {"fiqa": "32c7df99ed21252fdfb2cf3f5673502a8d245ee0c44c4a133570d92ce2b3ad02",
        "scifact": "536e14446a0ba56ed1398ab1055f39fe852686ecad24a6306c80c490fa8e0165"}
ROUNDS, SEED = 10_000, 20261230  # the randomization test
MAX_BYTES = 1_000_000  # the memory store's file limit


def prepare(zip_path, corpus_name, work):
    """docs/ID.txt, the put-many manifest, queries.tsv of the judged test queries, and the judgements."""
    with zipfile.ZipFile(zip_path) as z:
        qrels = {}
        for line in z.read(f"{corpus_name}/qrels/test.tsv").decode().splitlines()[1:]:
            qid, docid, score = line.split("\t")
            qrels.setdefault(qid, {})[docid] = int(score)
        (work / "docs").mkdir()
        cut = empty = 0
        with z.open(f"{corpus_name}/corpus.jsonl") as corpus, open(work / "manifest.tsv", "w") as manifest:
            for line in corpus:
                d = json.loads(line)
                docid = d["_id"]
                if not docid.isalnum():
                    raise SystemExit(f"bad document id {docid!r}")
                data = " ".join(filter(None, (d.get("title"), d.get("text")))).encode()
                if len(data) > MAX_BYTES:
                    data, cut = data[:MAX_BYTES].decode("utf-8", "ignore").encode(), cut + 1
                if not data:
                    data, empty = b" ", empty + 1
                with open(work / "docs" / f"{docid}.txt", "xb") as f:
                    f.write(data)
                sha = hashlib.sha256(data).hexdigest()
                manifest.write(f"bcp/docs/{docid}/r1/{sha}\t{sha}\t{work}/docs/{docid}.txt\t1\tdocs/{docid}.txt\n")
        with z.open(f"{corpus_name}/queries.jsonl") as queries, open(work / "queries.tsv", "w") as out:
            for line in queries:
                q = json.loads(line)
                if q["_id"] in qrels:
                    out.write(f"{q['_id']}\t{' '.join(q['text'].split())}\n")
    return qrels, {"truncated": cut, "empty": empty}


def read_run(path):
    """{qid: [docid, ...]} in trec_eval's order: by score, then by document id, both descending."""
    rows = {}
    for line in Path(path).read_text().splitlines():
        qid, _, docid, _, score, _ = line.split()
        rows.setdefault(qid, []).append((float(score), docid))
    return {qid: [d for _, d in sorted(r, reverse=True)] for qid, r in rows.items()}


def per_query(run, qrels):
    """{metric: [value for each judged query]}; one with no results counts as zero. nDCG as trec_eval's ndcg_cut."""
    values = {"ndcg_cut_10": [], "recall_100": []}
    for qid, judged in qrels.items():
        got = run.get(qid, [])
        dcg = sum(judged.get(d, 0) / math.log2(i + 2) for i, d in enumerate(got[:10]))
        ideal = sum(rel / math.log2(i + 2) for i, rel in enumerate(sorted(judged.values(), reverse=True)[:10]))
        relevant = {d for d, rel in judged.items() if rel > 0}
        values["ndcg_cut_10"].append(dcg / ideal if ideal else 0.0)
        values["recall_100"].append(len(relevant & set(got[:100])) / len(relevant) if relevant else 0.0)
    return values


def score(run, qrels):
    """Means over every judged query."""
    return {metric: round(sum(v) / len(v), 4) for metric, v in per_query(run, qrels).items()}


def randomization_p(a, b, rounds=ROUNDS, seed=SEED):
    """Two-sided paired randomization test of the mean difference: under the null hypothesis each query's two values
    are exchangeable. Not corrected for the number of comparisons."""
    diffs = [x - y for x, y in zip(a, b, strict=True)]
    observed = abs(sum(diffs))
    rng = random.Random(seed)
    extreme = sum(abs(sum(d if rng.random() < 0.5 else -d for d in diffs)) >= observed - 1e-12 for _ in range(rounds))
    return round((extreme + 1) / (rounds + 1), 4)


def bootstrap_interval(a, b, rounds=ROUNDS, seed=SEED):
    """Percentile bootstrap 95% interval of the mean difference, resampling queries."""
    diffs = [x - y for x, y in zip(a, b, strict=True)]
    rng = random.Random(seed)
    means = sorted(sum(rng.choices(diffs, k=len(diffs))) / len(diffs) for _ in range(rounds))
    return [round(means[int(rounds * 0.025)], 4), round(means[int(rounds * 0.975) - 1], 4)]


def compare(runs, qrels):
    """dostoevsky-mem against each other system, query by query: mean difference (mem minus other) and p value."""
    values = {name: per_query(run, qrels) for name, run in runs.items()}
    out = {}
    for other in values:
        if other != "mem":
            out[other] = {m: {"difference": round(sum(values["mem"][m]) / len(qrels) - sum(values[other][m]) / len(qrels), 4),
                              "p": randomization_p(values["mem"][m], values[other][m]),
                              "interval_95": bootstrap_interval(values["mem"][m], values[other][m])} for m in values["mem"]}
    return out


def main():
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--corpus", required=True, choices=sorted(PINS))
    p.add_argument("--zip", required=True, type=Path)
    p.add_argument("--bin", required=True, type=Path)
    p.add_argument("--work", required=True, type=Path)
    a = p.parse_args()
    got = hashlib.sha256(a.zip.read_bytes()).hexdigest()
    if got != PINS[a.corpus]:
        raise SystemExit(f"{a.zip}: sha256 is {got}, not the pinned {PINS[a.corpus]}")
    work = a.work.resolve()
    work.mkdir(parents=True, exist_ok=True)
    if any(work.iterdir()):
        raise SystemExit(f"{work} is not empty")
    qrels, documents = prepare(a.zip, a.corpus, work)
    binary, store = str(a.bin.resolve()), str(work / "store")

    def sh(*args):
        subprocess.run(args, check=True, stdout=sys.stderr)

    sh(binary, "mem", "put-many", "--manifest", str(work / "manifest.tsv"), "--store", store)
    sh(binary, "mem", "reindex", "--store", store)
    queries = str(work / "queries.tsv")
    sh(sys.executable, str(HERE / "make_run.py"), "--bin", binary, "--store", store, "--queries", queries,
       "--out", str(work / "mem.trec"), "--limit", "100")
    sh(sys.executable, str(HERE / "fts5_run.py"), "--docs", str(work / "docs"), "--queries", queries,
       "--out", str(work / "fts5.trec"), "--db", str(work / "fts5.db"), "--limit", "100")
    # FTS5 with its stemmer too: dostoevsky-mem folds suffixes, so the unstemmed run alone would handicap FTS5.
    sh(sys.executable, str(HERE / "fts5_run.py"), "--docs", str(work / "docs"), "--queries", queries, "--tokenizer",
       "porter unicode61", "--out", str(work / "fts5-porter.trec"), "--db", str(work / "fts5-porter.db"), "--limit", "100")
    runs = {name: read_run(work / f"{name}.trec") for name in ("mem", "fts5", "fts5-porter")}
    result = {"corpus": f"BEIR {a.corpus}", "zip_sha256": got, "queries": len(qrels), **documents,
              "binary_sha256": hashlib.sha256(a.bin.read_bytes()).hexdigest(), "publishable": False,
              "systems": {name: score(run, qrels) for name, run in runs.items()},
              "mem_minus_other": compare(runs, qrels)}
    (work / "result.json").write_text(json.dumps(result, indent=1) + "\n")
    print(json.dumps(result))


if __name__ == "__main__":
    main()
