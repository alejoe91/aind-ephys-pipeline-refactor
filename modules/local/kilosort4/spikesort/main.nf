// Spike sorting with Kilosort 4 (aind-ephys-spikesort-kilosort4)
process KILOSORT4_SPIKESORT {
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
    """
    #!/usr/bin/env bash
    set -e

    echo "[${task.tag}] running spikesort_kilosort4.py..."
    spikesort_kilosort4.py \\
        --preprocessed ${preprocessed} \\
        ${binary_arg} \\
        --n-jobs ${task.cpus} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version '${workflow.manifest.version}' \\
        --global_job_kwargs.chunk_duration '${params.global_job_kwargs_chunk_duration}' \\
        --global_job_kwargs.progress_bar '${params.global_job_kwargs_progress_bar}' \\
        --global_job_kwargs.mp_context '${params.global_job_kwargs_mp_context}' \\
        --skip_motion_correction '${params.kilosort4_skip_motion_correction}' \\
        --min_drift_channels '${params.kilosort4_min_drift_channels}' \\
        --raise_if_fails '${params.kilosort4_raise_if_fails}' \\
        --sorter.batch_size '${params.kilosort4_batch_size}' \\
        --sorter.nblocks '${params.kilosort4_nblocks}' \\
        --sorter.Th_universal '${params.kilosort4_Th_universal}' \\
        --sorter.Th_learned '${params.kilosort4_Th_learned}' \\
        --sorter.artifact_threshold '${params.kilosort4_artifact_threshold}' \\
        --sorter.max_channel_distance '${params.kilosort4_max_channel_distance}' \\
        --sorter.clear_cache '${params.kilosort4_clear_cache}' \\
        --sorter.use_binary_file '${params.kilosort4_use_binary_file}' \\

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "spikesorted_${meta.id}"
    touch "data_process_spikesorting_${meta.id}.json"
    """
}
