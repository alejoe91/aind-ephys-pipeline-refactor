// Remove duplicates, compute extensions and quality metrics (aind-ephys-postprocessing)
process EPHYS_POSTPROCESSING {
    tag "${meta.id}"
    label 'process_high'

    input:
    tuple val(meta), path(job), path(preprocessed), path(binary), path(motion), path(spikesorted)
    path session, stageAs: 'ecephys_session/*'   // the session's metadata files (data_description.json, ...)
    path data, stageAs: 'ecephys_data/*'         // the raw session (staged; empty when its streams are read in place by URI)

    output:
    tuple val(meta), path('postprocessed_*', arity: '1'), emit: postprocessed
    tuple val(meta), path('data_process_postprocessing_*.json', arity: '0..*'), emit: data_process, topic: data_process   // gathered by EPHYS_METADATA
    tuple val(meta), path('postprocessing_*', arity: '0..*'), emit: metadata

    script:
    def binary_arg = binary ? "--binary ${binary}" : ''
    def motion_arg = motion ? "--motion ${motion}" : ''
    """
    #!/usr/bin/env bash
    set -e

    echo "[${task.tag}] running postprocessing.py..."
    postprocessing.py \\
        --session ecephys_session \\
        --job ${job} \\
        --preprocessed ${preprocessed} \\
        ${binary_arg} \\
        ${motion_arg} \\
        --spikesorted ${spikesorted} \\
        --n-jobs ${task.cpus} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version '${workflow.manifest.version}' \\
        --global_job_kwargs.chunk_duration '${params.global_job_kwargs_chunk_duration}' \\
        --global_job_kwargs.progress_bar '${params.global_job_kwargs_progress_bar}' \\
        --global_job_kwargs.mp_context '${params.global_job_kwargs_mp_context}' \\
        --use_motion_corrected '${params.postprocessing_use_motion_corrected}' \\
        --preprocessing.motion_correction.apply '${params.preprocessing_motion_apply}' \\
        --sparsity.method '${params.postprocessing_sparsity_method}' \\
        --sparsity.radius_um '${params.postprocessing_sparsity_radius_um}' \\
        --duplicate_threshold '${params.postprocessing_duplicate_threshold}' \\
        --return_in_uV '${params.postprocessing_return_in_uV}' \\
        --extensions ${params.postprocessing_extensions.tokenize(', ').join(' ')} \\
        --extensions.noise_levels.random_slices_kwargs.chunk_size '${params.postprocessing_noise_levels_chunk_size}' \\
        --extensions.waveforms.ms_before '${params.postprocessing_waveforms_ms_before}' \\
        --extensions.waveforms.ms_after '${params.postprocessing_waveforms_ms_after}' \\
        --extensions.template_similarity.method '${params.postprocessing_template_similarity_method}' \\
        --extensions.isi_histograms.window_ms '${params.postprocessing_isi_histograms_window_ms}' \\
        --extensions.isi_histograms.bin_ms '${params.postprocessing_isi_histograms_bin_ms}' \\
        --extensions.spike_locations.method '${params.postprocessing_spike_locations_method}' \\
        --extensions.template_metrics.include_multi_channel_metrics '${params.postprocessing_template_metrics_include_multi_channel_metrics}' \\
        --extensions.quality_metrics.metric_names ${params.postprocessing_qm_metric_names?.tokenize(', ')?.join(' ') ?: 'null'} \\
        --extensions.quality_metrics.metric_params.silhouette.method ${params.postprocessing_qm_silhouette_method?.tokenize(', ')?.join(' ') ?: 'null'}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "postprocessed_${meta.id}.zarr"
    touch "data_process_postprocessing_${meta.id}.json"
    """
}
