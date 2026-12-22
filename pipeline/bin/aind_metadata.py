#!/usr/bin/env python
# AIND metadata step of the AIND ephys pipeline (from aind-ephys-results-collector)
# MIT License, Copyright (c) 2023 Allen Institute for Neural Dynamics (see LICENSE at the repository root)
# The session-level AIND metadata of the results: processing.json (every step's data process, merged with the
# session's), data_description.json (the derived asset), visualization_output.json and the session's other metadata
# JSON files. It reads only small JSON files; every other result is published by the workflow as each job finishes.
import exit_codes
import argparse
import warnings

warnings.filterwarnings("ignore")

import sys
import re
from pathlib import Path
import shutil
import json
import time
from datetime import datetime, UTC
from packaging.version import parse
import numpy as np
import logging

# AIND
from aind_data_schema import __version__ as ADS_VERSION
from aind_data_schema_models.modalities import Modality
from aind_data_schema_models.organizations import Organization
from aind_data_schema_models.data_name_patterns import DataLevel, build_data_name

from aind_data_schema.components.identifiers import Person
from aind_data_schema.components.identifiers import Code
from aind_data_schema.core.data_description import Funding, DataDescription
from aind_data_schema.core.processing import (
    DataProcess,
    Processing,
)
from aind_data_schema import __version__ as ADS_VERSION

from aind_metadata_upgrader.data_description.v1v2 import DataDescriptionV1V2
from aind_metadata_upgrader.processing.v1v2 import ProcessingV1V2

PIPELINE_NAME = "AIND Ephys Pipeline"


cli = argparse.ArgumentParser(description="AIND metadata step of the AIND ephys pipeline", allow_abbrev=False)
cli.add_argument("--params", dest="params", required=True)                          # this step's parameters (params.json written by the module)
cli.add_argument("--session", dest="session", required=True)                        # the staged session metadata
cli.add_argument("--job", dest="job", nargs="*", default=[])                         # job JSONs (session name)
cli.add_argument("--data-process", dest="data_process", nargs="*", default=[])       # every step's data_process_*.json
cli.add_argument("--visualization", dest="visualization", nargs="*", default=[])     # visualization_<recording>.json
cli.add_argument("--pipeline-url", dest="pipeline_url", required=True)
cli.add_argument("--pipeline-version", dest="pipeline_version", required=True)
cli_args = cli.parse_args()
PIPELINE_URL = cli_args.pipeline_url
PIPELINE_VERSION = cli_args.pipeline_version

# outputs are written to the task directory
results_folder = Path(".")


def fix_process_names(process_dicts: list):
    """
    This function ensures that process names are unique.
    """
    process_names = [d["name"] for d in process_dicts]

    if len(process_names) != len(set(process_names)):
        logging.info(f"Non-unique process names!")
        unique_names, counts = np.unique(process_names, return_counts=True)
        duplicated_names = list(unique_names[np.nonzero(counts > 1)])
        logging.info(f"\tDuplicated names: {duplicated_names}")
        offset = 1
        new_process_dicts = []
        for process in process_dicts:
            if process["name"] in duplicated_names:
                existing_name = process["name"]
                new_name = f"{existing_name}_{offset}"
                process["name"] = new_name
                logging.info(f"\tUpdated {existing_name} to {new_name}")
                offset += 1
            new_process_dicts.append(process)
        return new_process_dicts
    else:
        return process_dicts


def run() -> None:
    """Entrypoint for the AIND metadata step."""
    t_collection_start = time.perf_counter()
    with open(cli_args.params, "r") as f:
        full_params = json.load(f)
    collector_params = full_params.get("results_collector", {})
    process_name = collector_params.get("process_name", "sorted")

    acquisition_name = None
    data_description_json = list(Path(cli_args.session).glob("**/data_description.json"))
    if len(data_description_json) > 0:
        data_description_json = data_description_json[0]
        with open(data_description_json, "r") as f:
            data_description = json.load(f)
        acquisition_name = data_description["name"]
    logging.basicConfig(level="INFO", stream=sys.stdout, format="%(message)s")

    logging.info("Begin processing...", extra={"event_type": "stage_start"})

    # sanitize process_name
    _bad_chars_pattern = re.compile(r'[<>:;"/|? \\_]')
    if _bad_chars_pattern.search(process_name):
        sanitized_process_name = _bad_chars_pattern.sub("-", process_name)
        logging.warning(
            f"process_name '{process_name}' contains characters not allowed by the pattern "
            f"'^[^<>:;\"/|? \\\\_]+$'. Replacing with dashes: '{sanitized_process_name}'"
        )
        process_name = sanitized_process_name

    data_process_files = [
        p for p in map(Path, cli_args.data_process) if "data_process" in p.name and p.name.endswith(".json")
    ]

    # the staged session metadata folder (empty or absent for SpikeGLX, Open Ephys and NWB input without metadata)
    ecephys_session_folder = Path(cli_args.session)

    json_files = [p for p in map(Path, cli_args.job) if "job" in p.name and p.suffix == ".json"]
    # load session_name from any JSON file
    if len(json_files) > 0:
        with open(json_files[0], "r") as f:
            job_dict = json.load(f)
        session_name = job_dict["session_name"]
        logging.info(f"Loaded session name from JSON files: {session_name}")
    else:
        session_name = ecephys_session_folder.name
    # without a data_description.json (SpikeGLX, Open Ephys, NWB input), the derived asset is named after the session
    if acquisition_name is None:
        acquisition_name = session_name

    # VISUALIZATION
    logging.info("Merging visualization outputs:")
    visualization_output = {}
    visualization_json_files = [
        p
        for p in map(Path, cli_args.visualization)
        if "visualization_" in p.name and p.name.endswith(".json") and "data_process" not in p.name
    ]
    for visualization_json_file in visualization_json_files:
        recording_name = visualization_json_file.name[len("visualization_") : len(visualization_json_file.name) - 5]
        logging.info(f"\t{recording_name}")
        with open(visualization_json_file, "r") as f:
            visualization_dict = json.load(f)
        visualization_output[recording_name] = visualization_dict
    if len(visualization_output) > 0:
        with open(results_folder / "visualization_output.json", "w") as f:
            json.dump(visualization_output, f, indent=4)
    else:
        logging.info("\tNo visualization links found. Skipping visualization_output.json")

    # PROCESSING
    logging.info("Generating processing metadata")
    processing_upgrader = ProcessingV1V2()
    ephys_data_processes = []
    for json_file in data_process_files:
        stream_name = "_".join(json_file.stem.split("_")[3:])
        with open(json_file, "r") as data_process_file:
            data_process_data = json.load(data_process_file)

            if "code" not in data_process_data:
                # The 'code' field was added in 2.0. This is mainly used for testing with previously generated 1.0 data processes
                data_process_data = processing_upgrader._convert_v1_process_to_v2(data_process_data, stage="Processing")

            # Append stream name to make data processes unique
            data_process_name = data_process_data["name"]
            data_process_data["name"] = f"{data_process_name} - {stream_name}"
            data_process_data["pipeline_name"] = PIPELINE_NAME
            ephys_data_processes.append(data_process_data)

    existing_data_processes = []
    existing_pipelines = []
    if (ecephys_session_folder / "processing.json").is_file():
        with open(ecephys_session_folder / "processing.json", "r") as processing_file:
            processing_data = json.load(processing_file)
        if parse(processing_data["schema_version"]) < parse("2.0.0"):
            logging.warning(
                "DEPRECATION: processing.json is aind-data-schema 1.0 and will stop being supported in April 2026. "
                "Please upgrade to aind-data-schema v2.0."
            )
            try:
                upgraded_processing_data = processing_upgrader.upgrade(processing_data, schema_version=ADS_VERSION)
                existing_data_processes = upgraded_processing_data.get("data_processes", [])
                logging.info(f"Upgraded data processes to {ADS_VERSION}.")
            except Exception as e:
                exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
                logging.info(f"Failed upgrading processing for error: {e}\nCreating from scratch.")
        else:
            # validate existing data_processes
            failed_data_processes = []
            for data_process in processing_data["data_processes"]:
                try:
                    DataProcess.model_validate(data_process)
                    existing_data_processes.append(data_process)
                except Exception as e:
                    exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
                    failed_data_processes.append(data_process)
            if len(failed_data_processes) > 0:
                failed_process_names = [d["name"] for d  in failed_data_processes]
                logging.info(f"Failed to validate existing data processes: {failed_process_names}")
            existing_pipelines = processing_data["pipelines"]


    all_data_process_dicts = existing_data_processes + ephys_data_processes
    # Ensure process names are unique
    all_data_process_dicts = fix_process_names(all_data_process_dicts)
    all_data_processes = [DataProcess(**d) for d in all_data_process_dicts]

    ephys_pipeline = Code(
        name=PIPELINE_NAME,
        url=PIPELINE_URL,
        version=PIPELINE_VERSION,
    )
    pipelines = existing_pipelines + [ephys_pipeline]
    processing = Processing.create_with_sequential_process_graph(
        pipelines=pipelines,
        data_processes=all_data_processes
    )
    processing.write_standard_file(output_directory=results_folder)

    # DATA_DESCRIPTION
    logging.info("Generating data_description metadata")
    data_description_data = None
    if (ecephys_session_folder / "data_description.json").is_file():
        with open(ecephys_session_folder / "data_description.json", "r") as data_description_file:
            data_description_data = json.load(data_description_file)

    if (ecephys_session_folder / "subject.json").is_file():
        with open(ecephys_session_folder / "subject.json", "r") as subject_file:
            subject_info = json.load(subject_file)
        subject_id = subject_info["subject_id"]
    else:
        subject_id = "000000"  # unknown

    data_description = None
    if data_description_data is not None:
        if parse(data_description_data["schema_version"]) < parse("2.0.0"):
            logging.warning(
                "DEPRECATION: data_description.json is aind-data-schema 1.0 and will stop being supported in April 2026. "
                "Please upgrade to aind-data-schema v2.0."
            )
            try:
                upgrader = DataDescriptionV1V2()
                # at least one investigator is required
                if len(data_description_data.get("investigators", [])) == 0:
                    data_description_data.update(dict(investigators=[dict(name="unkwnown")]))
                if len(data_description_data.get("funding_source", [])) == 0:
                    data_description_data.update(
                        dict(funding_source=[dict(funder="AIND")])
                    )
                upgraded_data_description_data = upgrader.upgrade(data_description_data, schema_version=ADS_VERSION)
                DataDescription.model_validate(upgraded_data_description_data)
                logging.info(f"Upgraded data processes to {ADS_VERSION}.")
                data_description = DataDescription(**upgraded_data_description_data)
                derived_data_description = DataDescription.from_raw(
                    data_description, process_name=process_name
                )
            except Exception as e:
                exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
                logging.info(f"Failed upgrading data description for error: {e}\nCreating from scratch.")
        else:
            try:
                DataDescription.model_validate(data_description_data)
                data_description = DataDescription(**data_description_data)
                derived_data_description = DataDescription.from_raw(
                    data_description, process_name=process_name
                )
            except Exception as e:
                exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
                logging.info(f"Failed to instantiate data description: {e}\nCreating from scratch.")

    if data_description is None:
        # make from scratch:
        now = datetime.now(UTC)
        derived_data_description = DataDescription(
            name=build_data_name(f"{acquisition_name}_{process_name}", creation_datetime=now),
            modalities=[Modality.ECEPHYS],
            subject_id=subject_id,
            creation_time=now,
            institution=Organization.AIND,
            investigators=[Person(name="unkwnown")],
            funding_source=[Funding(funder=Organization.AI)],
            project_name="unknown",
            data_level=DataLevel.DERIVED,
        )

    # Force derived data description modalities to be ECEPHYS only
    derived_data_description.modalities = [Modality.ECEPHYS]

    # save processing files to output
    derived_data_description.write_standard_file(output_directory=results_folder)

    # OTHER METADATA FILES
    logging.info("Propagating other metadata files")
    metadata_json_files = [
        p
        for p in (ecephys_session_folder.iterdir() if ecephys_session_folder.is_dir() else [])
        if p.suffix == ".json" and "processing" not in p.name 
        and "data_description" not in p.name 
        and "job" not in p.name
        and "metadata.nd" not in p.name
    ]
    for json_file in metadata_json_files:
        shutil.copy(json_file, results_folder)

    t_collection_end = time.perf_counter()
    elapsed_time_collection = np.round(t_collection_end - t_collection_start, 2)
    logging.info(f"METADATA time: {elapsed_time_collection}s")
    logging.info("Pipeline stage completed", extra={"event_type": "stage_complete"})


if __name__ == "__main__":
    # the failure becomes the exit code that tells Nextflow whether to retry (bin/exit_codes.py, conf/base.config)
    exit_codes.run(run)
