// Quality control per job (aind-ephys-processing-qc)
process EPHYS_QUALITYCONTROL {
    tag "${meta.id}"
    label 'process_single'

    input:
    // this job's own outputs (one recording), joined by meta
    tuple val(meta), path(job), path(preprocessed), path(motion), val(postprocessed), path(spikesorted_motion),
          path(curation), path(unit_labels), path(visualization), path(data_process)
    path session, stageAs: 'ecephys_session/*'   // the session's metadata files (data_description.json, ...)
    path data, stageAs: 'ecephys_data/*'         // the raw session (staged; empty when its streams are read in place by URI)

    output:
    path 'quality_control_*.json', emit: json
    path 'quality_control_*', type: 'dir', emit: figures

    script:
    def preprocessed_arg = preprocessed ? "--preprocessed ${preprocessed}" : ''
    def motion_arg = motion ? "--motion ${motion}" : ''
    // the analyzer's location (read in place, not staged)
    def postprocessed_arg = postprocessed ? "--postprocessed '${postprocessed}'" : ''
    def spikesorted_motion_arg = spikesorted_motion ? "--spikesorted-motion ${spikesorted_motion}" : ''
    def curation_arg = curation ? "--curation ${curation}" : ''
    def unit_labels_arg = unit_labels ? "--unit-labels ${unit_labels}" : ''
    def visualization_arg = visualization ? "--visualization ${visualization}" : ''
    def data_process_arg = data_process ? "--data-process ${data_process}" : ''
    """
    #!/usr/bin/env bash
    set -e

    echo "[${task.tag}] running quality_control.py..."
    quality_control.py \\
        --session ecephys_session \\
        --data ecephys_data \\
        --job ${job} \\
        ${preprocessed_arg} \\
        ${motion_arg} \\
        ${postprocessed_arg} \\
        ${spikesorted_motion_arg} \\
        ${curation_arg} \\
        ${unit_labels_arg} \\
        ${visualization_arg} \\
        ${data_process_arg} \\
        --n-jobs ${task.cpus} \\
        --global_job_kwargs.chunk_duration '${params.global_job_kwargs_chunk_duration}' \\
        --global_job_kwargs.progress_bar '${params.global_job_kwargs_progress_bar}' \\
        --global_job_kwargs.mp_context '${params.global_job_kwargs_mp_context}' \\
        --quality_control.compute_event_metrics '${params.quality_control_compute_event_metrics}' \\
        --quality_control.min_duration_allow_failed '${params.quality_control_min_duration_allow_failed}'

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "quality_control_${meta.id}"
    touch "quality_control_${meta.id}.json"
    """
}
