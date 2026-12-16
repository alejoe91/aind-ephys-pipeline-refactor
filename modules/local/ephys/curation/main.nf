// QC thresholds and UnitRefine/Bombcell unit classification (aind-ephys-curation)
process EPHYS_CURATION {
    tag "${meta.id}"
    label 'process_single'

    input:
    tuple val(meta), val(postprocessed)   // the analyzer's location (opened in place, not staged; the labels are written into it)

    output:
    // the job's curation, in one item: the unit labels, the curation summary and the curated sorting (+ curation.json)
    tuple val(meta), path('unit_labels_*.csv', arity: '0..*'), path('curation_*.json', arity: '0..*'),
          path('curated_*', type: 'dir', arity: '0..*'), emit: curated
    // the analyzer, with the unit labels written into it (published from here, once its labels are in)
    tuple val(meta), val(postprocessed), emit: analyzer
    tuple val(meta), path('unit_merges_*.json', arity: '0..*'), emit: merges
    tuple val(meta), path('{qc_*.npy,unit_classifier_*.csv}', arity: '0..*'), emit: mock
    tuple val(meta), path('data_process_curation_*.json', arity: '0..*'), emit: data_process, topic: data_process   // gathered by EPHYS_METADATA

    script:
    """
    #!/usr/bin/env bash
    set -e

    echo "[${task.tag}] running curation.py..."
    curation.py \\
        --postprocessed '${postprocessed}' \\
        --n-jobs ${task.cpus} \\
        --pipeline-url ${workflow.manifest.homePage} \\
        --pipeline-version '${workflow.manifest.version}' \\
        --global_job_kwargs.chunk_duration '${params.global_job_kwargs_chunk_duration}' \\
        --global_job_kwargs.progress_bar '${params.global_job_kwargs_progress_bar}' \\
        --global_job_kwargs.mp_context '${params.global_job_kwargs_mp_context}' \\
        --qc_thresholds.rp_contamination.less '${params.curation_qc_thresholds_rp_contamination_less}' \\
        --qc_thresholds.presence_ratio.greater '${params.curation_qc_thresholds_presence_ratio_greater}' \\
        --qc_thresholds.amplitude_cutoff.less '${params.curation_qc_thresholds_amplitude_cutoff_less}' \\
        --unitrefine.noise_neural_classifier '${params.curation_unitrefine_noise_neural_classifier}' \\
        --unitrefine.sua_mua_classifier '${params.curation_unitrefine_sua_mua_classifier}' \\
        --noise_strategy '${params.curation_noise_strategy}' \\
        --slay.template_similarity.templates_diff '${params.curation_slay_template_similarity_templates_diff}' \\
        --slay.slay.slay_threshold '${params.curation_slay_slay_slay_threshold}'

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir "curated_${meta.id}"
    touch "curated_${meta.id}/curation.json" "unit_labels_${meta.id}.csv" "curation_${meta.id}.json" "unit_merges_${meta.id}.json" "data_process_curation_${meta.id}.json"
    """
}
