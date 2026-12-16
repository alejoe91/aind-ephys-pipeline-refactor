#!/usr/bin/env python
# curation step of the AIND ephys pipeline
# MIT License, Copyright (c) 2023 Allen Institute for Neural Dynamics (see LICENSE at the repository root)
# Inputs are passed as arguments (staged by Nextflow in the task directory); outputs are written there.
import exit_codes
import argparse
import warnings

warnings.filterwarnings("ignore")

# GENERAL IMPORTS
import sys
import json
import shutil
from pathlib import Path
import time
import logging
from copy import deepcopy
from datetime import datetime, timedelta

import numpy as np
import pandas as pd

# SPIKEINTERFACE
import spikeinterface as si
from spikeinterface.core.core_tools import check_json
import spikeinterface.curation as scur
from spikeinterface.curation.curation_model import Curation

# Silence HF warnings
from huggingface_hub.utils import logging as hf_logging
hf_logging.set_verbosity_error()
for _name in ("httpx", "httpx2"):
    logging.getLogger(_name).setLevel(logging.WARNING)

# AIND
from aind_data_schema.core.processing import DataProcess, ProcessStage
from aind_data_schema.components.identifiers import Code
from aind_data_schema_models.process_names import ProcessName


DEFAULT_CURATION_DICT = {
    "format_version": "2",
    "label_definitions": {
        "quality": {
            "label_options": ["good", "MUA", "noise"],
            "exclusive": True,
        },
    },
    "manual_labels": [],
    "removed": [],
    "merges": [],
    "splits": [],
}
MAX_MISSING_BOMBCELL_METRICS = 2


def value(text):
    """A parameter value as given on the command line: null, true/false, a number, or text."""
    if text == "null":
        return None
    if text in ("true", "false"):
        return text == "true"
    for number in (int, float):
        try:
            return number(text)
        except ValueError:
            pass
    return text


def listval(values):
    """A list parameter; None when the list was given as null."""
    return None if values == [None] else values


cli = argparse.ArgumentParser(description="curation step of the AIND ephys pipeline", allow_abbrev=False)
cli.add_argument("--postprocessed", dest="postprocessed", nargs="+", required=True)
# step parameters: one flag per value (defaults in nextflow.config)
cli.add_argument("--qc_thresholds.rp_contamination.less", type=value, required=True)
cli.add_argument("--qc_thresholds.presence_ratio.greater", type=value, required=True)
cli.add_argument("--qc_thresholds.amplitude_cutoff.less", type=value, required=True)
cli.add_argument("--unitrefine.noise_neural_classifier", type=value, required=True)
cli.add_argument("--unitrefine.sua_mua_classifier", type=value, required=True)
cli.add_argument("--noise_strategy", type=value, required=True)
cli.add_argument("--slay.template_similarity.templates_diff", type=value, required=True)
cli.add_argument("--slay.slay.slay_threshold", type=value, required=True)
cli.add_argument("--global_job_kwargs.chunk_duration", type=value, required=True)
cli.add_argument("--global_job_kwargs.progress_bar", type=value, required=True)
cli.add_argument("--global_job_kwargs.mp_context", type=value, required=True)
cli.add_argument("--n-jobs", dest="n_jobs", type=int, required=True)   # the task's CPUs (Nextflow task.cpus)
cli.add_argument("--pipeline-url", dest="pipeline_url", required=True)   # recorded as the code URL in the processing metadata
cli.add_argument("--pipeline-version", dest="pipeline_version", required=True)   # recorded as the code version
cli_args = cli.parse_args()

# Nextflow stages every input into the task directory; outputs are written there too
data_folder = Path(".")
results_folder = Path(".")


def create_mock_results(recording_name, include_qc=True, include_classifier=True):
    """Creates mock curation results.

    Parameters
    ----------
    recording_name : str
        The name of the recording for which to create mock results.
        This is used to name the output files.
    """
    if include_qc:
        mock_qc = np.array([], dtype=bool)
        np.save(results_folder / f"qc_{recording_name}.npy", mock_qc)
    if include_classifier:
        mock_df = pd.DataFrame()
        mock_df.to_csv(results_folder / f"unit_classifier_{recording_name}.csv")


def check_unitrefine_metrics(noise_neural_classifier, sua_mua_classifier, metrics):
    """Check if the required metrics for the given classifiers are present in the metrics dataframe.

    Parameters
    ----------
    noise_neural_classifier : str
        The name of the noise neural classifier.
    sua_mua_classifier : str
        The name of the SUA/MUA classifier.
    metrics : pd.DataFrame
        The dataframe containing the quality metrics.

    Returns
    -------
    bool
        True if all required metrics are present, False otherwise.
    """
    required_metrics_noise_neural = scur.get_required_metrics_from_model(repo_id=noise_neural_classifier, trust_model=True)
    if sua_mua_classifier is not None:
        required_metrics_sua_mua = scur.get_required_metrics_from_model(repo_id=sua_mua_classifier, trust_model=True)
    else:
        required_metrics_sua_mua = []
    required_metrics = list(set(required_metrics_noise_neural + required_metrics_sua_mua))
   
    all_available = all([col in metrics.columns for col in required_metrics])
    missing_metrics = [r for r in required_metrics if r not in list(metrics.columns)]
    return all_available, missing_metrics


def check_bombcell_params(bombcell_params, metrics):
    """Check if the bombcell parameters are valid and if the required metrics are present in the metrics dataframe.

    Parameters
    ----------
    bombcell_params : dict
        The parameters for the bombcell labeling.
    metrics : pd.DataFrame
        The dataframe containing the quality metrics.

    Returns
    -------
    bool
        True if the bombcell parameters are valid and all required metrics are present, False otherwise.
    """
    if bombcell_params is None:
        return False

    required_metrics_bombcell = []
    for category, metric_dict in bombcell_params.items():
        for metric_name in metric_dict:
            required_metrics_bombcell.append(metric_name)

    all_available = all([col in metrics.columns for col in required_metrics_bombcell])
    missing_metrics = [r for r in required_metrics_bombcell if r not in list(metrics.columns)]

    return all_available, missing_metrics


def write_unit_property(analyzer, key, values):
    """Writes a unit label column into the analyzer (zarr) at its location, replacing any previous one.

    Re-running curation overwrites the labels on purpose: the analyzer always holds the labels of the last run.
    """
    if analyzer.is_read_only():
        raise PermissionError(f"The analyzer at {analyzer.folder} is read-only: cannot write the unit labels")
    properties = analyzer._get_zarr_root(mode="r+")["sorting"]["properties"]
    if key in properties:
        # assigning in place into an existing array would truncate longer strings to its dtype (e.g. <U3)
        del properties[key]
    # save=True writes the array and re-consolidates the zarr metadata
    analyzer.set_sorting_property(key, values, save=True)


def run() -> None:
    """Entrypoint for the curation step."""
    ####### CURATION ########
    curation_notes = ""
    t_curation_start_all = time.perf_counter()

    args = vars(cli_args)
    global_job_kwargs = {
        "chunk_duration": args["global_job_kwargs.chunk_duration"],
        "progress_bar": args["global_job_kwargs.progress_bar"],
        "mp_context": args["global_job_kwargs.mp_context"],
    }
    curation_params = {
        "job_kwargs": {},
        "qc_thresholds": {
            "rp_contamination": {
                "less": args["qc_thresholds.rp_contamination.less"],
            },
            "presence_ratio": {
                "greater": args["qc_thresholds.presence_ratio.greater"],
            },
            "amplitude_cutoff": {
                "less": args["qc_thresholds.amplitude_cutoff.less"],
            },
        },
        "unitrefine": {
            "noise_neural_classifier": args["unitrefine.noise_neural_classifier"],
            "sua_mua_classifier": args["unitrefine.sua_mua_classifier"],
        },
        # Bombcell thresholds: a fixed set of criteria (bombcell_label_units uses exactly the ones given)
        "bombcell": {
            "noise": {
                "num_positive_peaks": {
                    "greater": None,
                    "less": 2,
                },
                "num_negative_peaks": {
                    "greater": None,
                    "less": 1,
                },
                "peak_to_trough_duration": {
                    "greater": 0.0001,
                    "less": 0.00115,
                },
                "waveform_baseline_flatness": {
                    "greater": None,
                    "less": 0.5,
                },
                "peak_after_to_trough_ratio": {
                    "greater": None,
                    "less": 0.8,
                },
                "exp_decay": {
                    "greater": 0.01,
                    "less": 0.1,
                },
            },
            "mua": {
                "amplitude_median": {
                    "greater": 30,
                    "less": None,
                    "abs": True,
                },
                "snr": {
                    "greater": 5,
                    "less": None,
                },
                "amplitude_cutoff": {
                    "greater": None,
                    "less": 0.2,
                },
                "num_spikes": {
                    "greater": 300,
                    "less": None,
                },
                "rp_contamination": {
                    "greater": None,
                    "less": 0.1,
                },
                "presence_ratio": {
                    "greater": 0.7,
                    "less": None,
                },
                "drift_ptp": {
                    "greater": None,
                    "less": 100,
                },
            },
            "non-somatic": {
                "peak_before_to_trough_ratio": {
                    "greater": None,
                    "less": 3,
                },
                "peak_before_width": {
                    "greater": 0.00015,
                    "less": None,
                },
                "trough_width": {
                    "greater": 0.0002,
                    "less": None,
                },
                "peak_before_to_peak_after_ratio": {
                    "greater": None,
                    "less": 3,
                },
                "main_peak_to_trough_ratio": {
                    "greater": None,
                    "less": 0.8,
                },
            },
        },
        "noise_strategy": args["noise_strategy"],
        "slay": {
            "template_similarity": {
                "templates_diff": args["slay.template_similarity.templates_diff"],
            },
            "slay": {
                "slay_threshold": args["slay.slay.slay_threshold"],
            },
        },
    }

    N_JOBS = str(curation_params.get("n_jobs", "-1"))
    N_JOBS = int(N_JOBS) if not N_JOBS.startswith("0.") else float(N_JOBS)

    # parallel jobs: the task's CPUs
    N_JOBS = cli_args.n_jobs

    data_process_prefix = "data_process_curation"

    job_kwargs = {**global_job_kwargs, **curation_params.pop("job_kwargs", {})}
    job_kwargs["n_jobs"] = N_JOBS
    si.set_global_job_kwargs(**job_kwargs)

    # setup logging before any other logging call
    logging.basicConfig(level="INFO", stream=sys.stdout, format="%(message)s")

    logging.info("Begin processing...", extra={"event_type": "stage_start"})

    logging.info(f"Running curation with the following parameters:")

    # the analyzers are read in place from their location (S3 URI or path; not staged into the task)
    postprocessed_folders = [
        p.rstrip("/") for p in cli_args.postprocessed if p.rstrip("/").rsplit("/", 1)[-1].startswith("postprocessed_")
    ]
    for postprocessed_folder in postprocessed_folders:
        datetime_start_curation = datetime.now()
        t_curation_start = time.perf_counter()
        recording_name = ("_").join(postprocessed_folder.rsplit("/", 1)[-1].split("_")[1:])
        if recording_name.endswith(".zarr"):
            recording_name = recording_name[:recording_name.find(".zarr")]
        curation_output_process_json = results_folder / f"{data_process_prefix}_{recording_name}.json"

        # opened writable: the unit labels are written into it (credentials for S3, never the anonymous fallback)
        backend_options = {"storage_options": {"anon": False}} if "://" in postprocessed_folder else None
        try:
            # only the extensions curation reads are loaded (below), never waveforms / principal_components
            analyzer = exit_codes.retry_transient(
                si.load, postprocessed_folder, load_extensions=False, backend_options=backend_options
            )
            logging.info(f"Curating recording: {recording_name}")
        except Exception as e:
            exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
            logging.info(f"Spike sorting failed on {recording_name}. Skipping curation")
            create_mock_results(recording_name)
            continue

        n_units = int(len(analyzer.unit_ids))

        # Load what curation needs before anything else: the metrics for the labels, and random_spikes / templates /
        # template_similarity for SLAy. select_units() below copies only the extensions loaded so far; a missing
        # `templates` makes SLAy recompute it from the recording (read from S3 on 1 CPU: hours per probe)
        for extension_name in ("random_spikes", "templates", "template_similarity"):
            exit_codes.retry_transient(analyzer.get_extension, extension_name, what=f"loading {extension_name}")

        # UnitRefine (noise/mua/sua)
        n_units = len(analyzer.unit_ids)
        qm_ext = exit_codes.retry_transient(analyzer.get_extension, "quality_metrics", what="loading quality_metrics")
        tm_ext = exit_codes.retry_transient(analyzer.get_extension, "template_metrics", what="loading template_metrics")

        curation_outputs = {"total_units": n_units}
        curation_params["recording_name"] = recording_name

        if qm_ext is None:
            logging.info(f"No quality metrics found for {recording_name}. Skipping curation")
            create_mock_results(recording_name)
            continue

        n_units = int(len(analyzer.unit_ids))

        # Default QC
        logging.info("\nDEFAULT QC\n")
        qc_thresholds = curation_params["qc_thresholds"]
        logging.info(f"Curation thresholds: {qc_thresholds}")
        curation_notes += f"Curation thresholds: {qc_thresholds}\n"

        metrics = analyzer.get_metrics_extension_data()

        all_labels = []
        if not all([col in metrics.columns for col in qc_thresholds.keys()]):
            logging.info(
                f"Not all QC columns are present in the quality metrics for {recording_name}. Skipping QC labeling"
            )
            curation_notes += (
                f"Not all QC columns are present in the quality metrics for {recording_name}. Skipping QC labeling\n"
            )
            default_qc_labels = None
        else:
            default_qc_labels = scur.threshold_metrics_label_units(
                metrics,
                thresholds=qc_thresholds,
                pass_label=True,
                fail_label=False,
                column_name="default_qc"
            )
            n_passing_qc = int(np.sum(default_qc_labels["default_qc"]))
            logging.info(f"\tPassing default QC: {n_passing_qc} / {n_units}")
            curation_notes += f"Passing default QC: {n_passing_qc}/{n_units}"
            all_labels.append(default_qc_labels)

        if tm_ext is None:
            create_mock_results(recording_name, include_qc=False, include_classifier=True)
            logging.info(f"No template metrics found for {recording_name}. Skipping unit classification")
            continue

        # Unitrefine
        logging.info("\nUNITREFINE\n")
        unitrefine_params = curation_params["unitrefine"]
        noise_neural_classifier = unitrefine_params.get(
            "noise_neural_classifier",
            "SpikeInterface/UnitRefine_noise_neural_classifier"
        )
        sua_mua_classifier = unitrefine_params.get(
            "sua_mua_classifier",
            "SpikeInterface/UnitRefine_sua_mua_classifier"
        )

        # Check requirements for UnitRefine
        if noise_neural_classifier is None and sua_mua_classifier is None:
            logging.info("No UnitRefine classifiers provided. Skipping UnitRefine labeling")
            curation_notes += "No UnitRefine classifiers provided. Skipping UnitRefine labeling\n"
            apply_unitrefine = False
        else:
            # Check required metrics
            apply_unitrefine = True
            metrics = analyzer.get_metrics_extension_data()

            unitrefine_classifiers = [(noise_neural_classifier, sua_mua_classifier)]
            unitrefine_classifiers.append(
                ("SpikeInterface/UnitRefine_noise_neural_classifier_lightweight", "SpikeInterface/UnitRefine_sua_mua_classifier_lightweight")
            )
            apply_unitrefine = False
            for models in unitrefine_classifiers:
                noise_neural_candidate, sua_mua_candidate = models
                ur_requirements_ok, ur_missing_metrics = check_unitrefine_metrics(
                    noise_neural_candidate, sua_mua_candidate, metrics
                )
                if ur_requirements_ok:
                    apply_unitrefine = True
                    noise_neural_classifier = noise_neural_candidate
                    sua_mua_classifier = sua_mua_candidate
                    break
                else:
                    logging.info(
                        f"Not all required metrics are present for {noise_neural_classifier}/{sua_mua_classifier}."
                    )
                    curation_notes += (
                        f"Not all required metrics are present for {noise_neural_classifier}/{sua_mua_classifier}.\n"
                    )

        if apply_unitrefine:
            logging.info(f"Applying UnitRefine with: {noise_neural_classifier} -- {sua_mua_classifier}")
            curation_params["unitrefine"]["noise_neural_classifier"] = noise_neural_classifier
            curation_params["unitrefine"]["sua_mua_classifier"] = sua_mua_classifier

            unitrefine_labels = scur.unitrefine_label_units(
                sorting_analyzer=analyzer,
                noise_neural_classifier=noise_neural_classifier,
                sua_mua_classifier=sua_mua_classifier
            )

            n_unitrefine_sua = int(np.sum(unitrefine_labels["unitrefine_label"] == "sua"))
            n_unitrefine_mua = int(np.sum(unitrefine_labels["unitrefine_label"] == "mua"))
            n_unitrefine_noise = int(np.sum(unitrefine_labels["unitrefine_label"] == "noise"))

            logging.info(f"\tUnitRefine Noise: {n_unitrefine_noise} / {n_units}")
            logging.info(f"\tUnitRefine SUA: {n_unitrefine_sua} / {n_units}")
            logging.info(f"\tUnitRefine MUA: {n_unitrefine_mua} / {n_units}")

            curation_notes += f"UnitRefine Noise: {n_unitrefine_noise} / {n_units}\n"
            curation_notes += f"UnitRefine SUA: {n_unitrefine_sua} / {n_units}\n"
            curation_notes += f"UnitRefine MUA: {n_unitrefine_mua} / {n_units}\n"
            all_labels.append(unitrefine_labels)
        else:
            unitrefine_labels = None

        # Bombcell
        logging.info("\nBOMBCELL\n")
        bombcell_params = curation_params.get("bombcell")
        bc_requirements_ok, bc_missing_metrics = check_bombcell_params(bombcell_params, metrics)

        if not bc_requirements_ok and len(bc_missing_metrics) < MAX_MISSING_BOMBCELL_METRICS:
            # In this case we drop the missing metrics
            logging.info(f"Dropping {bc_missing_metrics} from Bombcell params")
            for category, metric_dict in deepcopy(bombcell_params).items():
                for metric_name in bc_missing_metrics:
                    if metric_name in metric_dict:
                        bombcell_params[category].pop(metric_name)
            bc_requirements_ok = True
            curation_params["bombcell"] = bombcell_params

        if bc_requirements_ok:
            bombcell_labels = scur.bombcell_label_units(analyzer, thresholds=bombcell_params)

            n_bombcell_sua = int(np.sum(bombcell_labels["bombcell_label"] == "good"))
            n_bombcell_mua = int(np.sum(bombcell_labels["bombcell_label"] == "mua"))
            n_bombcell_noise = int(np.sum(bombcell_labels["bombcell_label"] == "noise"))
            n_bombcell_non_somatic = int(np.sum(bombcell_labels["bombcell_label"] == "non_soma"))

            logging.info(f"\tBombcell Noise: {n_bombcell_noise} / {n_units}")
            logging.info(f"\tBombcell SUA: {n_bombcell_sua} / {n_units}")
            logging.info(f"\tBombcell MUA: {n_bombcell_mua} / {n_units}")
            logging.info(f"\tBombcell NON-SOMA: {n_bombcell_non_somatic} / {n_units}")

            curation_notes += f"Bombcell Noise: {n_bombcell_noise} / {n_units}\n"
            curation_notes += f"Bombcell SUA: {n_bombcell_sua} / {n_units}\n"
            curation_notes += f"Bombcell MUA: {n_bombcell_mua} / {n_units}\n"
            curation_notes += f"Bombcell NON-SOMA: {n_bombcell_non_somatic} / {n_units}\n"
            all_labels.append(bombcell_labels)
        else:
            logging.info(
                f"Skipping Bombcell due to missing metrics: {bc_missing_metrics}"
            )
            bombcell_labels = None

        all_labels_df = pd.concat(all_labels, axis=1)
        all_labels_df.to_csv(results_folder / f"unit_labels_{recording_name}.csv", index=False)

        # Apply noise labels
        noise_strategy = curation_params.get("noise_strategy", "unitrefine")
        if noise_strategy is not None:
            assert noise_strategy in ["bombcell", "unitrefine", "bombcell+unitrefine"], (
                "Noise strategy can be: 'bombcell' / 'unitrefine' / 'bombcell+unitrefine'"
            )
            if "bombcell" in noise_strategy and bombcell_labels is None:
                warnings.warn(
                    "Bombcell labels are not available. Noise strategy 'bombcell' will be ignored."
                )
                noise_strategy = noise_strategy.replace("bombcell", "").replace("+", "")
            if "unitrefine" in noise_strategy and unitrefine_labels is None:
                warnings.warn(
                    "UnitRefine labels are not available. Noise strategy 'unitrefine' will be ignored."
                )
                noise_strategy = noise_strategy.replace("unitrefine", "").replace("+", "")

            if noise_strategy == "":
                logging.info("No noise strategy available. Skipping noise labeling")
                noise_units = []
            else:
                logging.info(f"Labeling noise units with '{noise_strategy}' strategy")
                noise_mask = None
                if noise_strategy == "bombcell":
                    noise_units = analyzer.unit_ids[all_labels_df["bombcell_label"] == "noise"]
                elif noise_strategy == "unitrefine":
                    noise_units = analyzer.unit_ids[all_labels_df["unitrefine_label"] == "noise"]
                elif noise_strategy == "bombcell+unitrefine":
                    noise_units = analyzer.unit_ids[
                        (all_labels_df["unitrefine_label"] == "noise") & 
                        (all_labels_df["bombcell_label"] == "noise")
                    ]
        else:
            noise_units = []

        if len(noise_units) > 0:
            neural_units = [u for u in analyzer.unit_ids if u not in noise_units]
            analyzer_neural = analyzer.select_units(unit_ids=neural_units)
        else:
            analyzer_neural = analyzer
            neural_units = analyzer.unit_ids

        # Apply auto-merging
        logging.info("\nSLAY\n")
        slay_params = curation_params.get("slay")
        try:
            logging.info(f"Applying SLAy on neural units ({len(neural_units)}/{n_units})")

            potential_merges = scur.compute_merge_unit_groups(
                analyzer_neural,
                preset="slay",
                steps_params=slay_params
            )
            n_slay_merges = len(potential_merges)
            logging.info(f"\tSLAy found {len(potential_merges)} potential merges")
            curation_notes += f"SLAy found {len(potential_merges)} potential merges\n"
        except Exception as e:
            exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
            logging.info(f"Error computing SLAy potential merges: {e}")
            potential_merges = []
            n_slay_merges = None

        with open(results_folder / f"unit_merges_{recording_name}.json", mode="w") as f:
            json.dump(check_json(potential_merges), f)

        # Create pre-curation.json
        curation_dict = deepcopy(DEFAULT_CURATION_DICT)
        curation_dict["unit_ids"] = analyzer.unit_ids
        # Remove noise units
        curation_dict["removed"] = list(noise_units)
        for unit_id in noise_units:
            curation_dict["manual_labels"].append({"unit_id": unit_id, "quality": ["noise"]})
        # Add SLAy merges
        curation_dict["merges"] = [{"unit_ids": list(merge)} for merge in potential_merges]
        curation_model = Curation(**curation_dict)
        with open(results_folder / f"curation_{recording_name}.json", "w") as f:
            f.write(curation_model.model_dump_json(indent=4))

        # The unit labels (and the decoder_label / decoder_probability aliases) are written into the analyzer at its
        # location, and are unit properties of the curated sorting (published as curated/<recording>, with the
        # curation JSON). Skipped jobs (placeholder analyzer, no metrics) never get here.
        curated_sorting = analyzer.sorting
        for label in all_labels_df.columns:
            # fixed-width unicode / numeric arrays: SpikeInterface does not save object arrays to zarr (only a warning)
            if "_label" in label:
                values = np.asarray(all_labels_df[label].values, dtype="U")
            else:
                values = np.asarray(all_labels_df[label].tolist())
            write_unit_property(analyzer, label, values)
            # backward-compatibility
            if label == "unitrefine_label":
                write_unit_property(analyzer, "decoder_label", values)
            if label == "unitrefine_probability":
                write_unit_property(analyzer, "decoder_probability", values)
        curated_folder = results_folder / f"curated_{recording_name}"
        logging.info(f"\tSaving curated sorting to {curated_folder}")
        curated_sorting.save(folder=curated_folder)
        shutil.copyfile(results_folder / f"curation_{recording_name}.json", curated_folder / "curation.json")

        t_curation_end = time.perf_counter()
        elapsed_time_curation = np.round(t_curation_end - t_curation_start, 2)

        # save params in output
        curation_params["recording_name"] = recording_name

        curation_outputs = dict(
            total_units=n_units
        )
        if default_qc_labels is not None:
            curation_outputs.update(
                dict(
                    passing_qc=n_passing_qc,
                    failing_qc=n_units - n_passing_qc,
                )
            )
        if unitrefine_labels is not None:
            curation_outputs.update(
                dict(
                    unitrefine_noise=n_unitrefine_noise,
                    unitrefine_sua=n_unitrefine_sua,
                    unitrefine_mua=n_unitrefine_mua,
                )
            )

        if bombcell_labels is not None:
            curation_outputs.update(
                dict(
                    bombcell_noise=n_bombcell_noise,
                    bombcell_sua=n_bombcell_sua,
                    bombcell_mua=n_bombcell_mua,
                    bombcell_non_somatic=n_bombcell_non_somatic,
                )
            )

        if n_slay_merges is not None:
            curation_outputs.update(
                dict(
                    slay_merges=n_slay_merges,
                )
            )

        curation_process = DataProcess(
            process_type=ProcessName.EPHYS_CURATION,
            stage=ProcessStage.PROCESSING,
            name="Ephys curation",
            experimenters=["AIND Pipeline"],
            code=Code(
                url=cli_args.pipeline_url,
                version=cli_args.pipeline_version,
                parameters=curation_params
            ),
            start_date_time=datetime_start_curation,
            end_date_time=datetime_start_curation + timedelta(seconds=np.floor(elapsed_time_curation)),
            output_path=str(results_folder),
            output_parameters=curation_outputs,
            notes=curation_notes,
        )
        with open(curation_output_process_json, "w") as f:
            f.write(curation_process.model_dump_json(indent=3))

    t_curation_end_all = time.perf_counter()
    elapsed_time_curation_all = np.round(t_curation_end_all - t_curation_start_all, 2)
    logging.info(f"CURATION time: {elapsed_time_curation_all}s")
    logging.info("Pipeline stage completed", extra={"event_type": "stage_complete"})


if __name__ == "__main__":
    # the failure becomes the exit code that tells Nextflow whether to retry (bin/exit_codes.py, conf/base.config)
    exit_codes.run(run)
