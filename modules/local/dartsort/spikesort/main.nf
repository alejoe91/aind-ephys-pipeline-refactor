// Spike sorting with DARTsort (aind-ephys-spikesort-dartsort)
process DARTSORT_SPIKESORT {
    tag "${meta.id}"
    label 'process_gpu'

    input:
    tuple val(meta), path(preprocessed), path(binary), path(motion)

    output:
    // the job's sorting, in one item: the sorted folder, the sorter's own motion (if any), the data process and the
    // status: 'skipped' when the job could not be sorted (its sorted folder then holds only error.txt), otherwise 'ok'
    tuple val(meta), path('spikesorted_*', arity: '1'), path('spikesortedmotion_*', arity: '0..*'),
          path('data_process_spikesorting_*.json', arity: '0..*'),
          eval('if ls spikesorted_*/error.txt > /dev/null 2>&1; then echo skipped; else echo ok; fi'), emit: sorted
    tuple val(meta), path('data_process_spikesorting_*.json', arity: '0..*'), emit: data_process, topic: data_process   // gathered by EPHYS_METADATA

    script:
    def binary_arg = binary ? "--binary ${binary}" : ''
    def motion_arg = motion ? "--motion ${motion}" : ''
    """
    #!/usr/bin/env bash
    set -e

    echo "[${task.tag}] running spikesort_dartsort.py..."
    spikesort_dartsort.py \\
        --preprocessed ${preprocessed} \\
        ${binary_arg} \\
        ${motion_arg} \\
        --n-jobs ${task.cpus} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version '${workflow.manifest.version}' \\
        --global_job_kwargs.chunk_duration '${params.global_job_kwargs_chunk_duration}' \\
        --global_job_kwargs.progress_bar '${params.global_job_kwargs_progress_bar}' \\
        --global_job_kwargs.mp_context '${params.global_job_kwargs_mp_context}' \\
        --skip_motion_correction '${params.dartsort_skip_motion_correction}' \\
        --min_drift_channels '${params.dartsort_min_drift_channels}' \\
        --raise_if_fails '${params.dartsort_raise_if_fails}' \\
        --use_preprocessing_motion '${params.dartsort_use_preprocessing_motion}' \\
        --preprocessing.motion_correction.apply '${params.preprocessing_motion_apply}' \\
        --sorter.preprocessing '${params.dartsort_preprocessing}' \\
        --sorter.work_in_tmpdir '${params.dartsort_work_in_tmpdir}' \\
        --sorter.copy_recording_to_tmpdir '${params.dartsort_copy_recording_to_tmpdir}' \\
        --sorter.tmpdir_parent '${params.dartsort_tmpdir_parent}' \\
        --sorter.voltage_threshold '${params.dartsort_voltage_threshold}' \\

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "spikesorted_${meta.id}"
    touch "data_process_spikesorting_${meta.id}.json"
    """
}
