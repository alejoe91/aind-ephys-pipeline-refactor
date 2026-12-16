// Merge the QC results (aind-ephys-qc-collector)
process EPHYS_QCCOLLECTOR {
    tag 'qc-collector'
    label 'process_single'

    input:
    path qc_json
    path qc_figures

    output:
    path 'quality_control.json', emit: json
    path 'quality_control', type: 'dir', emit: figures

    script:
    """
    #!/usr/bin/env bash
    set -e

    echo "[${task.tag}] running quality_control_collector.py..."
    quality_control_collector.py \\
        --qc-json ${qc_json} \\
        --qc-figures ${qc_figures}

    echo "[${task.tag}] completed!"
    """

    stub:
    """
    mkdir quality_control
    touch quality_control.json
    """
}
