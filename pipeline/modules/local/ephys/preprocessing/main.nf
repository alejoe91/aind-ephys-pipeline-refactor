// One job (a recording segment / shank of a sample sheet row, written by EPHYS_JOB_DISPATCH): phase shift, filtering, denoising
// and motion correction (aind-ephys-preprocessing). Every output is named after the job's recording.
process EPHYS_PREPROCESSING {
    tag "${meta.id}"
    label 'process_high'

    input:
    tuple val(meta), path(job)                    // job_<recording>.json
    path session, stageAs: 'ecephys_session/*'   // the session's metadata files (data_description.json, ...)
    path data, stageAs: 'ecephys_data/*'         // the raw session (staged; empty when its streams are read in place by URI)

    output:
    // the job's preprocessed recording, in one item: the recording (folder + description), the binary description,
    // the motion, the visualization data, the data process and the status: 'skipped' when preprocessing skipped the
    // job (too short, too many bad channels; its preprocessed folder then holds only error.txt), otherwise 'ok'
    tuple val(meta), path('preprocessed_*', arity: '1..*'), path('binary_*', arity: '0..*'), path('motion_*', arity: '0..*'),
          path('preprocessedviz_*', arity: '1..*'), path('data_process_preprocessing_*.json', arity: '0..*'),
          eval('if ls preprocessed_*/error.txt > /dev/null 2>&1; then echo skipped; else echo ok; fi'), emit: recording
    tuple val(meta), path('motioncorrected_*', arity: '0..*'), emit: motioncorrected
    tuple val(meta), path('data_process_preprocessing_*.json', arity: '0..*'), emit: data_process, topic: data_process   // gathered by EPHYS_METADATA
    tuple val(meta), path('preprocessing_*', arity: '0..*'), emit: metadata

    script:
    """
    #!/usr/bin/env bash
    set -e

    echo "[${task.tag}] running preprocessing.py..."
    preprocessing.py \\
        --session ecephys_session \\
        --job ${job} \\
        --n-jobs ${task.cpus} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version '${workflow.manifest.version}' \\
        --global_job_kwargs.chunk_duration '${params.global_job_kwargs_chunk_duration}' \\
        --global_job_kwargs.progress_bar '${params.global_job_kwargs_progress_bar}' \\
        --global_job_kwargs.mp_context '${params.global_job_kwargs_mp_context}' \\
        --filter_type '${params.preprocessing_filter_type}' \\
        --remove_out_channels '${params.preprocessing_remove_out_channels}' \\
        --remove_bad_channels '${params.preprocessing_remove_bad_channels}' \\
        --min_preprocessing_duration '${params.preprocessing_min_preprocessing_duration}' \\
        --max_bad_channel_fraction '${params.preprocessing_max_bad_channel_fraction}' \\
        --denoising_strategy '${params.preprocessing_denoising_strategy}' \\
        --default_preprocessing_pipeline.phase_shift.margin_ms '${params.preprocessing_phase_shift_margin_ms}' \\
        --default_preprocessing_pipeline.detect_and_remove_bad_channels.outside_channel_threshold '${params.preprocessing_bad_channels_outside_channel_threshold}' \\
        --default_preprocessing_pipeline.detect_and_remove_bad_channels.channel_filters ${params.preprocessing_bad_channels_channel_filters?.tokenize(', ')?.join(' ') ?: 'null'} \\
        --default_preprocessing_pipeline.detect_and_remove_bad_channels.seed '${params.preprocessing_bad_channels_seed}' \\
        --default_preprocessing_pipeline.highpass_spatial_filter.n_channel_taper '${params.preprocessing_highpass_spatial_filter_n_channel_taper}' \\
        --default_preprocessing_pipeline.highpass_spatial_filter.agc_window_length_s '${params.preprocessing_highpass_spatial_filter_agc_window_length_s}' \\
        --default_preprocessing_pipeline.detect_and_remove_artifacts.recording_to_detect '${params.preprocessing_artifacts_recording_to_detect}' \\
        --default_preprocessing_pipeline.detect_and_remove_artifacts.method '${params.preprocessing_artifacts_method}' \\
        --default_preprocessing_pipeline.detect_and_remove_artifacts.mode '${params.preprocessing_artifacts_mode}' \\
        --motion_correction.compute '${params.preprocessing_motion_compute}' \\
        --motion_correction.apply '${params.preprocessing_motion_apply}' \\
        --motion_correction.preset '${params.preprocessing_motion_preset}'

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "preprocessed_${meta.id}"
    touch "preprocessed_${meta.id}.json" "binary_${meta.id}.json" "preprocessedviz_${meta.id}.json" "data_process_preprocessing_${meta.id}.json"
    """
}
