// Plots and Figpack visualizations (aind-ephys-visualization)
process EPHYS_VISUALIZATION {
    tag "${meta.id}"
    label 'process_visualize'

    input:
    tuple val(meta), path(job), path(preprocessed), path(viz), path(motion), val(postprocessed), path(unit_labels), path(sorting_data_process)
    path session, stageAs: 'ecephys_session/*'   // the session's metadata files (data_description.json, ...)
    path data, stageAs: 'ecephys_data/*'         // the raw session (staged; empty when its streams are read in place by URI)

    output:
    tuple val(meta), path('visualization_*.json', arity: '0..*'), emit: visualization
    tuple val(meta), path('data_process_visualization_*.json', arity: '0..*'), emit: data_process, topic: data_process   // gathered by EPHYS_METADATA

    script:
    def job_arg = job ? "--job ${job}" : ''
    // none for a job skipped in preprocessing (its preprocessed folder holds only error.txt)
    def preprocessed_arg = preprocessed ? "--preprocessed ${preprocessed}" : ''
    def motion_arg = motion ? "--motion ${motion}" : ''
    // the analyzer's location (read in place, not staged)
    def postprocessed_arg = postprocessed ? "--postprocessed '${postprocessed}'" : ''
    def unit_labels_arg = unit_labels ? "--unit-labels ${unit_labels}" : ''
    def sorting_data_process_arg = sorting_data_process ? "--data-process-spikesorting ${sorting_data_process}" : ''
    """
    #!/usr/bin/env bash
    set -e

    echo "[${task.tag}] running visualization.py..."
    visualization.py \\
        --session ecephys_session \\
        ${job_arg} \\
        ${preprocessed_arg} \\
        --preprocessedviz ${viz} \\
        ${motion_arg} \\
        ${postprocessed_arg} \\
        ${unit_labels_arg} \\
        ${sorting_data_process_arg} \\
        --n-jobs ${task.cpus} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version '${workflow.manifest.version}' \\
        --global_job_kwargs.chunk_duration '${params.global_job_kwargs_chunk_duration}' \\
        --global_job_kwargs.progress_bar '${params.global_job_kwargs_progress_bar}' \\
        --global_job_kwargs.mp_context '${params.global_job_kwargs_mp_context}'

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    touch "visualization_${meta.id}.json" "data_process_visualization_${meta.id}.json"
    """
}
