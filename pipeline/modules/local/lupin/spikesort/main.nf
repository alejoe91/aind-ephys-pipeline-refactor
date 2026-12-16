// Spike sorting with Lupin (aind-ephys-spikesort-lupin)
process LUPIN_SPIKESORT {
    tag "${meta.id}"
    label 'process_high'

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

    echo "[${task.tag}] running spikesort_lupin.py..."
    spikesort_lupin.py \\
        --preprocessed ${preprocessed} \\
        ${binary_arg} \\
        --n-jobs ${task.cpus} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version '${workflow.manifest.version}' \\
        --global_job_kwargs.chunk_duration '${params.global_job_kwargs_chunk_duration}' \\
        --global_job_kwargs.progress_bar '${params.global_job_kwargs_progress_bar}' \\
        --global_job_kwargs.mp_context '${params.global_job_kwargs_mp_context}' \\
        --skip_motion_correction '${params.lupin_skip_motion_correction}' \\
        --min_drift_channels '${params.lupin_min_drift_channels}' \\
        --raise_if_fails '${params.lupin_raise_if_fails}' \\
        --sorter.apply_motion_correction '${params.lupin_apply_motion_correction}' \\
        --sorter.cache_preprocessing_mode '${params.lupin_cache_preprocessing_mode}' \\
        --sorter.detect_threshold '${params.lupin_detect_threshold}' \\
        --sorter.template_sparsify_threshold '${params.lupin_template_sparsify_threshold}' \\
        --sorter.template_matching_engine '${params.lupin_template_matching_engine}' \\

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "spikesorted_${meta.id}"
    touch "data_process_spikesorting_${meta.id}.json"
    """
}
