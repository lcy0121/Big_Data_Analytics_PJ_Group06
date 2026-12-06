"""Run-level structured and paired Isolation Forest experiments."""

import math

import numpy as np
from sklearn.ensemble import IsolationForest

from .cohort import ASOF, COMPONENTS, SPLITS, utc

STRUCTURED = (*COMPONENTS, *ASOF)
SEED = 42
TREES = 128
MAX_SAMPLES = 256


def fingerprint_contract(groups):
    if not isinstance(groups, dict) or not groups:
        raise ValueError("P06 feature_groups must map signal groups to nonempty column lists")
    flat = []
    for group, names in sorted(groups.items()):
        if not group or not isinstance(names, list) or not names:
            raise ValueError(f"Empty P06 feature group {group!r}")
        if any(not isinstance(n, str) or not n.startswith("fp_") or not n.isidentifier() or
               n.endswith("__missing") for n in names):
            raise ValueError("Use fp_ signal columns; identifiers and metadata are excluded")
        flat.extend(names)
    if len(set(flat)) != len(flat):
        raise ValueError("A fingerprint column appears more than once")
    return flat


def attach_fingerprints(candidates, rows, groups, archive_index):
    """Join parsed run aggregates, preserving unparsed, zero-line and zero-hit states."""
    signals = fingerprint_contract(groups)
    mapped = {}
    for raw in rows:
        rid = raw["run_id"]
        if rid in mapped or rid not in archive_index:
            raise ValueError("Duplicate or unknown run in the P06 export")
        repo, archives = archive_index[rid]
        parsed, eligible = raw["parsed_attempts"], raw["eligible_lines"]
        if (repo != raw["repo_id"] or raw["archive_count"] != archives or
                type(parsed) is not int or not 0 <= parsed <= archives or
                type(eligible) is not int or eligible < 0 or (parsed == 0 and eligible != 0)):
            raise ValueError(f"Invalid P06 aggregate for run {rid}")
        if eligible:
            for name in signals:
                val = raw[name]
                if type(val) not in (int, float) or not math.isfinite(val) or val < 0:
                    raise ValueError(f"Invalid {name} for parsed run {rid}")
            if raw["available_at_utc"] is None:
                raise ValueError(f"Missing source observation time for run {rid}")
        elif any(raw[name] is not None for name in signals):
            raise ValueError("Unusable or unparsed signal rates must be null")
        mapped[rid] = raw
    for row in candidates:
        raw = mapped.get(row["run_id"])
        if raw is None:
            reason = "p06_missing_run"
        elif raw["parsed_attempts"] == 0:
            reason = "p06_unparsed"
        elif not raw["eligible_lines"]:
            reason = "p06_no_eligible_lines"
        elif utc(raw["available_at_utc"]) < row["created_at_utc"]:
            raise ValueError(f"P06 observation predates run {row['run_id']}")
        elif not row["score_at_utc"] or utc(raw["available_at_utc"]) > row["score_at_utc"]:
            reason = "p06_not_yet_visible"
        else:
            reason = None
        row.update(p06_exclusion=reason,
                   parsed_attempts=raw["parsed_attempts"] if raw else None,
                   eligible_lines=raw["eligible_lines"] if raw else None,
                   fingerprint_available_at_utc=utc(raw["available_at_utc"]) if raw else None)
        row.update({n: raw[n] if reason is None else None for n in signals})


def training_design(rows, features, training):
    """Choose columns from the training window only; prefer earlier (structured) columns."""
    columns, signatures, labels = [], [], []
    receipt = {"features": [], "missing_indicators": [], "dropped_all_missing": [],
               "dropped_constant": [], "dropped_constant_indicators": [],
               "dropped_affine_duplicate": {}, "training_medians": {}}

    def add(name, column, indicator=False):
        fit = column[training]
        low, high = float(np.min(fit)), float(np.max(fit))
        if low == high:
            receipt["dropped_constant_indicators" if indicator else "dropped_constant"].append(name)
            return
        # Affine copies (including reversed binary encodings) carry no independent training signal.
        signature = (fit - low) / (high - low)
        for label, previous in zip(labels, signatures):
            if (np.allclose(signature, previous, atol=1e-12, rtol=0) or
                    np.allclose(signature, 1.0 - previous, atol=1e-12, rtol=0)):
                receipt["dropped_affine_duplicate"][name] = label
                return
        columns.append(column)
        labels.append(name)
        signatures.append(signature)
        if indicator:
            receipt["missing_indicators"].append(name.removesuffix("__missing"))
        else:
            receipt["features"].append(name)

    for name in features:
        column = np.asarray([row.get(name) for row in rows], dtype=float)
        if np.isinf(column).any():
            raise ValueError(f"Infinite feature: {name}")
        missing = np.isnan(column)
        if missing[training].all():
            receipt["dropped_all_missing"].append(name)
            receipt["dropped_constant_indicators"].append(name + "__missing")
            continue
        median = float(np.median(column[training & ~missing]))
        receipt["training_medians"][name] = median
        add(name, np.where(missing, median, column))
        # A constant observed value can still have an informative observed/missing pattern.
        add(name + "__missing", missing.astype(float), indicator=True)
    receipt["design_columns"] = labels
    return columns, receipt


def fit_scores(rows, features, seed, fitted):
    training = np.asarray([row["split"] == "train" for row in rows])
    columns, receipt = training_design(rows, features, training)
    labels = tuple(receipt["design_columns"])
    ntrain = int(training.sum())
    receipt.update(training_rows=ntrain, max_samples=min(MAX_SAMPLES, ntrain) if columns else 0,
                   fit_status="isolation_forest" if columns else "no_varying_training_features")
    if labels in fitted:
        scores, ranks = fitted[labels]
        return scores, ranks, receipt
    if columns:
        design = np.column_stack(columns)
        forest = IsolationForest(n_estimators=TREES, max_samples=receipt["max_samples"],
                                 contamination="auto", random_state=seed, n_jobs=1)
        forest.fit(design[training])
        scores = -forest.score_samples(design)
    else:
        # An inseparable cohort gets equal neutral scores, including future-only variation.
        scores = np.full(len(rows), 0.5)
    ranks = {}
    for split in SPLITS:
        indices = [i for i, row in enumerate(rows) if row["split"] == split]
        for rank, i in enumerate(sorted(indices, key=lambda i: (-scores[i], rows[i]["run_id"])), 1):
            ranks[i] = rank
    fitted[labels] = scores, ranks
    return scores, ranks, receipt


def rank_candidates(candidates, groups=None):
    groups = groups or {}
    rows = sorted((r for r in candidates if r["exclusion"] is None), key=lambda r: r["run_id"])
    counts = {s: sum(r["split"] == s for r in rows) for s in SPLITS}
    if counts["train"] < 2 or not counts["validation"] or not counts["evaluation"]:
        raise ValueError(f"Insufficient chronological coverage: {counts}")
    fitted = {}  # Same cohort and seed throughout this comparison and its ablations.
    values, ranks, config = fit_scores(rows, STRUCTURED, SEED, fitted)
    result = [
        {**{key: row[key] for key in ("run_id", "repo_id", "workflow_path", "score_at_utc", "split")},
         "structured_score": float(values[i]), "structured_rank": ranks[i], "joint_score": None, "joint_rank": None}
        for i, row in enumerate(rows)]
    models = {"structured": config}
    ablations = []
    if groups:
        signals = fingerprint_contract(groups)
        values, ranks, models["joint"] = fit_scores(rows, (*STRUCTURED, *signals), SEED, fitted)
        models["joint"]["added_columns"] = [name for name in models["joint"]["design_columns"]
                                            if name not in config["design_columns"]]
        for i, row in enumerate(result):
            row.update(joint_score=float(values[i]), joint_rank=ranks[i])
        for group, removed in sorted(groups.items()):
            retained = [n for n in signals if n not in removed]
            values, ranks, _ = fit_scores(rows, (*STRUCTURED, *retained), SEED, fitted)
            for i, row in enumerate(result):
                if row["split"] == "evaluation":
                    ablations.append({k: row[k] for k in ("run_id", "repo_id", "split")} |
                                     {"feature_group": group, "ablated_score": float(values[i]), "ablated_rank": ranks[i]})
    return result, ablations, models, counts
