#!/usr/bin/env python
# nwb_units step of the AIND ephys pipeline
# MIT License, Copyright (c) 2023 Allen Institute for Neural Dynamics (see LICENSE at the repository root)
# Inputs are passed as arguments (staged by Nextflow in the task directory); outputs are written there.
import exit_codes
import argparse
""" Writes Units to an NWB file """
import sys
import shutil
import json
from pathlib import Path
import numpy as np
import pandas as pd
import logging

from uuid import uuid4
import time

import probeinterface as pi
import spikeinterface as si

import h5py
import zarr
from pynwb import NWBHDF5IO
from pynwb.file import Device
from hdmf_zarr import NWBZarrIO

from aind_nwb_utils.utils import get_ephys_devices_from_metadata

from nwb_units_utils import add_waveforms_with_uneven_channels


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


cli = argparse.ArgumentParser(description="nwb_units step of the AIND ephys pipeline", allow_abbrev=False)
cli.add_argument("--session", dest="session", required=True)
cli.add_argument("--job", dest="job", nargs="+", required=True)
cli.add_argument("--postprocessed", dest="postprocessed", nargs="*", default=[])   # the analyzers' locations (read in place)
cli.add_argument("--unit-labels", dest="unit_labels", nargs="*", default=[])       # unit_labels_<recording>.csv (curation)
cli.add_argument("--sorter", dest="sorter", required=True)                         # the spike sorter of the run
cli.add_argument("--nwb", dest="nwb", nargs="+", required=True)
# step parameters: one flag per value (defaults in nextflow.config)
cli.add_argument("--stub", type=value, required=True)
cli.add_argument("--stub_units", type=value, required=True)
cli_args = cli.parse_args()

# Nextflow stages every input into the task directory; outputs are written there too
data_folder = Path(".")
results_folder = Path(".")


def remove_units_table(nwb_path: Path) -> None:
    """Deletes the units table of an NWB file (zarr or HDF5) in place, if there is one."""
    if nwb_path.is_dir():
        if not (nwb_path / "units").is_dir():
            return
        shutil.rmtree(nwb_path / "units")
        # .zmetadata would otherwise still list the deleted group
        zarr.consolidate_metadata(str(nwb_path))
        io_class = NWBZarrIO
    else:
        with h5py.File(nwb_path, "a") as f:
            if "units" not in f:
                return
            # shortcut: HDF5 does not reclaim the space, run h5repack if file size matters
            del f["units"]
        io_class = NWBHDF5IO
    with io_class(str(nwb_path), "r") as io:
        assert io.read().units is None, f"Units table still present in {nwb_path.name}"
    logging.info(f"\tRemoved existing units table from {nwb_path.name}")

# unit properties to skip
skip_unit_properties = [
    "KSLabel",
    "KSLabel_repeat",
    "ContamPct",
    "Amplitude",
    # kept upstream only for backward compatibility: use unitrefine_label/unitrefine_probability
    "decoder_label",
    "decoder_probability",
]

INTER_SAMPLE_SHIFT_DESCRIPTION = (
    "Sampling time offset of the channel within a sample period (ADC multiplexing), as a fraction of a sample."
)

UNIT_PROPERTY_DESCRIPTIONS = {
    "original_unit_id": "Unit ID in the spike sorting output (after curation).",
    "device_name": "Name of the probe device the unit was recorded from.",
    "shank": "Shank (channel group) the unit was recorded from. Empty for single-shank probes.",
    "amplitude": "Peak-to-peak amplitude of the unit template on its main channel, in microvolts.",
    "depth": "Estimated depth of the unit along the probe axis (same as estimated_y), in micrometers.",
    "estimated_x": "Estimated x position of the unit on the probe (SpikeInterface unit_locations), in micrometers.",
    "estimated_y": "Estimated y position of the unit on the probe (SpikeInterface unit_locations), in micrometers.",
    "estimated_z": "Estimated z position of the unit (SpikeInterface unit_locations), in micrometers.",
    "extremum_channel_index": "Index of the channel with the largest template amplitude (extremum channel).",
    "main_channel_id": "ID of the main channel for for each unit.",
    "default_qc": "Whether the unit passes the default quality-control metric thresholds.",
    "bombcell_label": "Unit label from Bombcell curation (e.g. good, mua, noise, non_soma).",
    "unitrefine_label": "Unit label from the UnitRefine classifiers (e.g. noise, sua, mua).",
    "unitrefine_probability": "Probability associated with the UnitRefine label.",
}


def run():
    t_export_start = time.perf_counter()

    args = vars(cli_args)
    units_params = {
        "stub": args["stub"],
        "stub_units": args["stub_units"],
    }

    STUB_TEST = units_params.get("stub", False)
    STUB_UNITS = int(units_params.get("stub_units", 10))

    # the staged session metadata; absent for SpikeGLX, Open Ephys and NWB input without metadata files
    ecephys_session_folder = Path(cli_args.session) if Path(cli_args.session).is_dir() else None

    logging.basicConfig(level="INFO", stream=sys.stdout, format="%(message)s")

    logging.info("Begin processing...", extra={"event_type": "stage_start"})

    logging.info("\n\nNWB EXPORT UNITS")
    logging.info(f"Running NWB conversion with the following parameters:")
    logging.info(f"Stub test: {STUB_TEST}")
    logging.info(f"Stub units: {STUB_UNITS}")

    # find base NWB file
    nwb_files = [
        p
        for p in map(Path, cli_args.nwb)
        if p.name.endswith(".nwb") or p.name.endswith(".nwb.zarr")
    ]
    assert len(nwb_files) > 0, "Attach at least one base NWB file"
    nwb_file0 = nwb_files[0]

    if nwb_file0.is_dir():
        assert (nwb_file0 / ".zattrs").is_file(), f"{nwb_file0.name} is not a valid Zarr folder"
        NWB_BACKEND = "zarr"
        io_class = NWBZarrIO
    else:
        NWB_BACKEND = "hdf5"
        io_class = NWBHDF5IO
    logging.info(f"NWB backend: {NWB_BACKEND}")

    # start by copying NWB files to results folder, since we will write in append mode
    # and we want to avoid modifying input files in place
    for nwb_file_path in nwb_files:
        if NWB_BACKEND == "zarr":
            shutil.copytree(nwb_file_path, results_folder / nwb_file_path.name)
        else:  # HDF5
            shutil.copyfile(nwb_file_path, results_folder / nwb_file_path.name)

    # find raw data
    job_json_files = [p for p in map(Path, cli_args.job) if "job" in p.name]
    job_dicts = []
    recording_names_in_json = []
    for job_json_file in job_json_files:
        with open(job_json_file) as f:
            job_dict = json.load(f)
            recording_names_in_json.append(job_dict["recording_name"])
        job_dicts.append(job_dict)
    logging.info(f"Found {len(job_dicts)} JSON job files")

    # the jobs' analyzers (postprocessed_<recording>.zarr, read in place) and curation unit labels
    analyzers = {}
    for analyzer_uri in cli_args.postprocessed:
        analyzer_name = analyzer_uri.rstrip("/").rsplit("/", 1)[-1]
        if analyzer_name.startswith("postprocessed_") and analyzer_name.endswith(".zarr"):
            analyzers[analyzer_name[len("postprocessed_"):-len(".zarr")]] = analyzer_uri.rstrip("/")
    unit_labels_files = {
        p.name[len("unit_labels_"):-len(".csv")]: p for p in map(Path, cli_args.unit_labels) if p.name.startswith("unit_labels_")
    }
    if len(analyzers) == 0:
        logging.info("No analyzers found. Skipping NWB export")
        # create dummy nwb folder to avoid pipeline failure
        error_txt = results_folder / "error.txt"
        error_txt.write_text("No postprocessed analyzers found. No NWB files were created.")
    else:
        # we create a result NWB file for each experiment/recording
        recording_names = sorted(analyzers)
        logging.info(f"Found {len(recording_names)} processed recordings")

        # find blocks and recordings
        block_ids = []
        recording_ids = []
        group_ids = []
        stream_names = []

        # these dictionaries are used to check if recordings from the same block, but from different streams
        # or groups have the same sampling frequency and to find the number of sparse channels per unit:
        # waveform_means and standard_deviations require the same shape across all units
        recording_sampling_frequencies = {}
        # (block, recording) -> list of (max sparse channels per unit, num analyzer channels), one per stream/group
        analyzer_num_channels = {}
        write_waveforms = {}
        # (block, recording) pairs that actually exist: not all streams/recordings are present in every block
        existing_block_recordings = set()
        for recording_name in recording_names:
            if "group" in recording_name:
                block_str = recording_name.split("_")[0]
                recording_str = recording_name.split("_")[-2]
                group_str = recording_name.split("_")[-1]
                stream_name = "_".join(recording_name.split("_")[1:-2])
            else:
                block_str = recording_name.split("_")[0]
                recording_str = recording_name.split("_")[-1]
                stream_name = "_".join(recording_name.split("_")[1:-1])
                group_str = ""

            existing_block_recordings.add((block_str, recording_str))
            if block_str not in block_ids:
                block_ids.append(block_str)
            if recording_str not in recording_ids:
                recording_ids.append(recording_str)
            if stream_name not in stream_names:
                stream_names.append(stream_name)
            if group_str not in group_ids:
                group_ids.append(group_str)

            # load the recording and check sampling rate and number of sparse channels
            recording_job_dict = None
            for job_dict in job_dicts:
                if recording_name == job_dict["recording_name"]:
                    recording_job_dict = job_dict
                    break
            if recording_job_dict is None:
                logging.info(f"Couldn't find job dict for {recording_name}")
                continue
            key = (block_str, recording_str)
            recording = exit_codes.retry_transient(si.load, recording_job_dict["recording_dict"], base_folder=data_folder)
            recording_sampling_frequencies.setdefault(key, {})[stream_name] = recording.sampling_frequency
            analyzer_lazy = exit_codes.retry_transient(si.load, analyzers[recording_name], lazy=True)
            num_analyzer_channels = analyzer_lazy.get_num_channels()
            if analyzer_lazy.sparsity is None:
                num_sparse_channels = num_analyzer_channels
            else:
                num_sparse_channels = int(analyzer_lazy.sparsity.mask.sum(axis=1).max())
            analyzer_num_channels.setdefault(key, {})[recording_name] = (num_sparse_channels, num_analyzer_channels)

        # We first check the sampling frequencies across streams.
        # If sampling frequencies for different streams, do not write waveforms for the block/recording, because they
        # have a different number of samples
        for key, sampling_frequencies in recording_sampling_frequencies.items():
            if len(np.unique(list(sampling_frequencies.values()))) > 1:
                logging.info(
                    f"Recordings from different blocks/groups have different sampling frequencies: {recording_sampling_frequencies}"
                )
                write_waveforms[key] = False
            else:
                write_waveforms[key] = True

        # Templates are written sparse: every unit gets the same number of channels, i.e. the maximum
        # number of sparse channels across streams/groups of the block/recording.
        # If a stream/group has fewer channels than that (e.g., a 32-channel probe next to a 384-channel probe),
        # we cannot write waveforms.
        num_channels_max = {}
        for key, num_channels in analyzer_num_channels.items():
            num_channels_max[key] = max(n_sparse for n_sparse, _ in num_channels.values())
            logging.info(f"Sparse templates for {key}: writing {num_channels_max[key]} channels per unit")
            for name, (n_sparse, n_total) in num_channels.items():
                logging.info(f"\t{name}: max sparse channels {n_sparse}, total channels {n_total}")
            if num_channels_max[key] > min(n_total for _, n_total in num_channels.values()):
                logging.info(
                    f"Max number of sparse channels ({num_channels_max[key]}) exceeds the number of channels of "
                    f"some streams/groups for {key}: {num_channels}. Skipping waveforms."
                )
                write_waveforms[key] = False

        block_ids = sorted(block_ids)
        recording_ids = sorted(recording_ids)
        streams_to_process = sorted(stream_names)

        logging.info(f"Number of NWB files to write: {len(existing_block_recordings)}")
        logging.info(f"Number of streams to write for each file: {len(streams_to_process)}")

        nwb_output_files = []
        multi_input_files = False
        if len(nwb_files) > 1:
            assert len(nwb_files) >= len(existing_block_recordings), (
                "Inconsistent number of input NWB files with number of blocks and recordings: "
                f"Num NWB files: {len(nwb_files)} - Num files to write: {len(existing_block_recordings)}"
            )
            multi_input_files = True

        for block_index, block_str in enumerate(block_ids):
            for segment_index, recording_str in enumerate(recording_ids):
                if (block_str, recording_str) not in existing_block_recordings:
                    logging.info(f"No recordings found for {block_str} - {recording_str}. Skipping")
                    continue
                # add recording/experiment id if needed
                if multi_input_files:
                    nwb_input_path_for_current = [
                        p for p in nwb_files if f"{block_str}_" in p.stem and
                        (p.stem.endswith(recording_str) or p.stem.endswith(f"{recording_str}_stub"))
                    ]
                    assert len(nwb_input_path_for_current) == 1, (
                        f"Could not find input NWB file for {block_str}-{recording_str}. Available NWB files are: {nwb_files}"
                    )
                    nwbfile_input_path = nwb_input_path_for_current[0]
                    logging.info(f"Found input NWB file for {block_str}-{recording_str}: {nwbfile_input_path.name}")
                    nwbfile_output_path = results_folder / f"{nwbfile_input_path.stem}.nwb"
                    # in this case the nwb files have been already copied to the results folder
                else:
                    nwbfile_input_path = nwb_files[0]
                    nwb_original_file_name = nwbfile_input_path.stem
                    if block_str in nwb_original_file_name and recording_str in nwb_original_file_name:
                        nwb_file_name = f"{nwb_original_file_name}.nwb"
                    else:
                        nwb_file_name = f"{nwb_original_file_name}_{block_str}_{recording_str}.nwb"
                    nwbfile_output_path = results_folder / nwb_file_name

                    # copy nwb input file to results to read in append mode
                    if NWB_BACKEND == "zarr":
                        if not nwbfile_output_path.is_dir():
                            shutil.copytree(nwbfile_input_path, nwbfile_output_path)
                    else:  # HDF5
                        if not nwbfile_output_path.is_file():
                            shutil.copyfile(nwbfile_input_path, nwbfile_output_path)

                # Find probe devices (this will only work for AIND)
                devices_from_metadata, target_locations = None, None
                if ecephys_session_folder is not None:
                    devices_from_metadata, target_locations = get_ephys_devices_from_metadata(
                        ecephys_session_folder
                    )

                # an input NWB from a previous run (e.g. curation pipeline) has a units table to replace
                remove_units_table(nwbfile_output_path)

                with io_class(str(nwbfile_output_path), "a") as append_io:
                    nwbfile = append_io.read()

                    added_stream_names = []
                    for stream_name in streams_to_process:
                        stream_str = str(stream_name)
                        for group_str in group_ids:
                            recording_name = f"{block_str}_{stream_name}_{recording_str}"
                            if group_str != "":
                                recording_name += f"_{group_str}"
                                stream_str += f"_{group_str}"
                            if recording_name not in analyzers:
                                logging.info(f"Postprocessed analyzer not found for {recording_name}")
                                continue

                            # load JSON and recordings
                            recording_job_dict = None
                            for job_dict in job_dicts:
                                if job_dict["recording_name"] == recording_name:
                                    recording_job_dict = job_dict
                                    break
                            if recording_job_dict is None:
                                logging.info(f"Could not find JSON file associated to {recording_name}")
                                continue

                            added_stream_names.append(stream_str)

                            # load associated recordings
                            recording = exit_codes.retry_transient(si.load, recording_job_dict["recording_dict"], base_folder=data_folder)
                            skip_times = recording_job_dict.get("skip_times", False)
                            if skip_times:
                                recording.reset_times()
                            # a zarr-backed time vector stays lazy, and neuroconv indexes it once per unit,
                            # decoding the whole vector each time; a full-range get_times caches it in memory
                            for segment_index in range(recording.get_num_segments()):
                                if recording.has_time_vector(segment_index):
                                    recording.get_times(segment_index)

                            # Add device and electrode group
                            probegroup = recording.get_probegroup()
                            assert len(probegroup.probes) == 1, (
                                "Grouping failed for this session. Each stream should be associated with a single probe!"
                            )
                            probe = probegroup.probes[0]
                            electrode_group_location = "unknown"

                            # 1. Look for AIND devices in metadata and use them if they match the stream name
                            probe_device_name = None
                            if devices_from_metadata:
                                for device_name, device in devices_from_metadata.items():
                                    # add the device, since it could be a laser
                                    if device_name not in nwbfile.devices:
                                        nwbfile.add_device(device)
                                    # find probe device name
                                    probe_no_spaces = device_name.replace(" ", "")
                                    if probe_no_spaces in stream_name:
                                        probe_device_name = device_name
                                        electrode_group_location = target_locations.get(device_name, "unknown")
                                        logging.info(
                                            f"\tFound device from metadata: {probe_device_name} at location {electrode_group_location}"
                                        )
                                        # 1a. Apply fix for Quad Base probes to get probe device name from probe metadata instead of rig.json,
                                        # since rig.json has the same name for all shanks but we need to differentiate them
                                        model_name = probe.model_name
                                        model_description = probe.description
                                        if (model_name is not None and "Quad Base" in model_name) or \
                                            (model_description is not None and "Quad Base" in model_description):
                                            logging.info(f"Detected Quad Base: changing name from {probe_device_name} to {probe.name}")
                                            probe_device_name = probe.name
                                        break

                            # 2. If no metadata devices, use probeinterface probes info from recording annotations
                            if probe_device_name is None:
                                probe_device_name = probe.name or probe.model_name or "Probe"
                                logging.info(f"\tAdding probe information from recording metadata")

                            # 3. Add probe to NWB
                            probe_device_manufacturer = probe.manufacturer
                            probe_model_name = probe.model_name
                            probe_serial_number = probe.serial_number
                            probe_description = probe.description
                            probe_device_description = ""

                            if probe_model_name is not None:
                                probe_device_description += f"Model: {probe_model_name}"
                            if probe_serial_number is not None:
                                if len(probe_device_description) > 0:
                                    probe_device_description += " - "
                                probe_device_description += f"Serial number: {probe_serial_number}"
                            if probe_description is not None:
                                if len(probe_device_description) > 0:
                                    probe_device_description += " - "
                                probe_device_description += f"Description: {probe_description}"
                            probe_device = Device(
                                name=probe_device_name,
                                description=probe_device_description,
                                manufacturer=probe_device_manufacturer,
                            )
                            if probe_device_name not in nwbfile.devices:
                                nwbfile.add_device(probe_device)
                                logging.info(f"\tAdded probe device: {probe_device.name} - {probe_device.description}")

                            # Add electrode metadats
                            electrode_metadata = dict(
                                Ecephys=dict(
                                    Device=[dict(name=probe_device_name)],
                                    Electrodes=[dict(name="inter_sample_shift", description=INTER_SAMPLE_SHIFT_DESCRIPTION)],
                                )
                            )

                            analyzer = exit_codes.retry_transient(si.load, analyzers[recording_name], load_extensions=False)
                            sorting_curated = analyzer.sorting
                            # the curation labels as unit properties (in memory: the analyzer is an input)
                            unit_labels_file = unit_labels_files.get(recording_name)
                            if unit_labels_file is not None:
                                unit_labels_df = pd.read_csv(unit_labels_file, index_col=False)
                                if len(unit_labels_df) == sorting_curated.get_num_units():
                                    for label in unit_labels_df.columns:
                                        label_values = unit_labels_df[label].values
                                        if "_label" in label:
                                            label_values = np.array(label_values).astype("str")
                                        sorting_curated.set_property(label, label_values)
                                        # backward-compatibility
                                        if label == "unitrefine_label":
                                            sorting_curated.set_property("decoder_label", label_values)
                                        if label == "unitrefine_probability":
                                            sorting_curated.set_property("decoder_probability", label_values)

                            if len(analyzer.unit_ids) != len(np.unique(analyzer.unit_ids)):
                                try:
                                    analyzer.sorting = analyzer.sorting.rename_units(sorting_curated.unit_ids)
                                    logging.info(
                                        f"Wrong unit ids for analyzer for {recording_name}. "
                                        "Resetting unit ids with curated sorting"
                                    )
                                except Exception as e:
                                    exit_codes.raise_if_retryable(e)   # out of memory / S3 errors: fail the task so Nextflow retries it
                                    logging.info(
                                        f"Wrong unit ids and resetting units failed. Skipping {recording_name}"
                                    )
                                    continue

                            # Add unit properties (UUID and probe info, original_unit_id)
                            unit_uuids = [str(uuid4()) for u in sorting_curated.unit_ids]
                            sorting_curated.set_property(
                                "device_name", [probe_device_name] * sorting_curated.get_num_units()
                            )
                            sorting_curated.set_property("shank", [group_str] * sorting_curated.get_num_units())
                            sorting_curated.set_property("unit_name", unit_uuids)
                            sorting_curated.set_property("original_unit_id", sorting_curated.unit_ids)

                            # Add 'amplitude' property
                            amplitudes = si.get_template_amplitude_on_main_channel(analyzer, peak_mode="peak_to_peak", with_dict=False)
                            sorting_curated.set_property("amplitude", amplitudes)
                            # Add depth property
                            unit_locations = np.round(analyzer.get_extension("unit_locations").get_data(), 2)
                            sorting_curated.set_property("estimated_x", unit_locations[:, 0])
                            sorting_curated.set_property("estimated_y", unit_locations[:, 1])
                            if unit_locations.shape[1] == 3:
                                sorting_curated.set_property("estimated_z", unit_locations[:, 2])
                            sorting_curated.set_property("depth", unit_locations[:, 1])
                            # add max_channel property
                            extremum_channel_indices = list(si.get_template_extremum_channel(analyzer, outputs="index").values())
                            sorting_curated.set_property("extremum_channel_index", extremum_channel_indices)

                            if STUB_TEST:
                                logging.info(f"\tSelecting {STUB_UNITS} units for testing")
                                stub_unit_ids = sorting_curated.unit_ids[:STUB_UNITS]
                                sorting_curated = sorting_curated.select_units(stub_unit_ids)
                                # select_units() copies only the loaded extensions: load what the units table reads
                                for extension_name in ("templates", "quality_metrics", "template_metrics"):
                                    analyzer.get_extension(extension_name)
                                analyzer = analyzer.select_units(stub_unit_ids)

                            logging.info(f"\tAdding {len(sorting_curated.unit_ids)} units from {recording_name}")

                            # Register recording for precise timestamps
                            sorting_curated.register_recording(recording)
                            analyzer.sorting = sorting_curated

                            # the run's spike sorter
                            units_description = f"Units from {cli_args.sorter.capitalize()}"

                            channel_groups = recording.get_channel_groups()
                            if group_str == "":
                                # single shank probe
                                recording.set_channel_groups([probe_device_name] * recording.get_num_channels())
                                electrode_groups_metadata = [
                                    dict(
                                        name=probe_device_name,
                                        description=f"Recorded electrodes from probe {probe_device_name}",
                                        location=electrode_group_location,
                                        device=probe_device_name,
                                    )
                                ]
                            else:
                                recording.set_channel_groups([f"{probe_device_name}_group{g}" for g in channel_groups])
                                channel_groups_unique = np.unique(recording.get_channel_groups())
                                electrode_groups_metadata = [
                                    dict(
                                        name=group,
                                        description=f"Recorded electrodes from group {group}",
                                        location=electrode_group_location,
                                        device=probe_device_name,
                                    )
                                    for group in channel_groups_unique
                                ]
                            electrode_metadata["Ecephys"]["ElectrodeGroup"] = electrode_groups_metadata

                            add_waveforms_with_uneven_channels(
                                sorting_analyzer=analyzer,
                                recording=recording,
                                nwbfile=nwbfile,
                                metadata=electrode_metadata,
                                skip_properties=skip_unit_properties,
                                property_descriptions=dict(UNIT_PROPERTY_DESCRIPTIONS),
                                units_description=units_description,
                                write_waveforms=write_waveforms[(block_str, recording_str)],
                                num_channels_max=num_channels_max.get((block_str, recording_str)),
                            )
                    logging.info(f"Added {len(added_stream_names)} streams")

                    if NWB_BACKEND == "zarr":
                        write_args = {'link_data': False}
                    else:
                        write_args = {}

                    t_write_start = time.perf_counter()
                    append_io.write(nwbfile)
                    t_write_end = time.perf_counter()
                    elapsed_time_write = np.round(t_write_end - t_write_start, 2)
                    logging.info(f"Writing time: {elapsed_time_write}s")
                    # with io_class(str(nwbfile_output_path), "w") as export_io:
                    #    export_io.export(src_io=read_io, nwbfile=nwbfile, write_args=write_args)
                    logging.info(f"Done writing {nwbfile_output_path}")
                    nwb_output_files.append(nwbfile_output_path)

    t_export_end = time.perf_counter()
    elapsed_time_export = np.round(t_export_end - t_export_start, 2)
    logging.info(f"NWB EXPORT UNITS time: {elapsed_time_export}s")
    logging.info("Pipeline stage completed", extra={"event_type": "stage_complete"})


if __name__ == "__main__":
    # the failure becomes the exit code that tells Nextflow whether to retry (bin/exit_codes.py, conf/base.config)
    exit_codes.run(run)
