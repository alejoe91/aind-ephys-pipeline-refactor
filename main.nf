#!/usr/bin/env nextflow
/*
 * AIND Ephys Pipeline
 * https://github.com/AllenNeuralDynamics/aind-ephys-pipeline-refactor
 *
 * Usage:
 *   nextflow run main.nf -profile docker --input samplesheet.csv [--sorter kilosort4]
 *   nextflow run main.nf -profile apptainer --input samplesheet.csv
 *
 * Every parameter and its default is in nextflow.config (described in nextflow_schema.json).
 * Results go to outputDir (RESULTS_PATH, or -output-dir <dir>).
 */

include { validateParameters; samplesheetToList } from 'plugin/nf-schema'
include { AIND_EPHYS                            } from './workflows/aind_ephys'

workflow {
    main:
    // every parameter against nextflow_schema.json (types, allowed values, unknown parameters)
    validateParameters()
    // the sample sheet: one row per session, [ meta [id], input, path, skip_streams, start, end ]
    AIND_EPHYS ( samplesheetToList(params.input, "${projectDir}/assets/schema_input.json") )

    publish:
    preprocessed       = AIND_EPHYS.out.preprocessed
    motion             = AIND_EPHYS.out.motion
    spikesorted        = AIND_EPHYS.out.spikesorted
    spikesorted_motion = AIND_EPHYS.out.spikesorted_motion
    postprocessed      = AIND_EPHYS.out.postprocessed
    curated            = AIND_EPHYS.out.curated
    results            = AIND_EPHYS.out.results
    nwb                = AIND_EPHYS.out.nwb
}

// Published outputs, relative to outputDir: each job's files as soon as its task finishes, renamed from the task's file
// names (<prefix><recording>) to the results layout
output {
    preprocessed {          // preprocessed/<recording>.json: the preprocessed recording (lazy, refers to the raw data)
        path { meta, file -> file >> "preprocessed/${meta.id}.${file.extension}" }
    }
    motion {                // preprocessed/motion/<recording>
        path { meta, folder -> folder >> "preprocessed/motion/${meta.id}" }
    }
    spikesorted {           // spikesorted/<recording> (successful sorts)
        path { meta, folder -> folder >> "spikesorted/${meta.id}" }
    }
    spikesorted_motion {    // spikesorted/motion/<recording> (sorters with their own motion correction)
        path { meta, folder -> folder >> "spikesorted/motion/${meta.id}" }
    }
    postprocessed {         // postprocessed/<recording>.zarr: the sorting analyzer, with the unit labels (sorted jobs only)
        path { meta, analyzer -> analyzer >> "postprocessed/${meta.id}.zarr" }
    }
    curated {               // curated/<recording>: the curated sorting (unit labels as properties) and curation.json
        path { meta, folder -> folder >> "curated/${meta.id}" }
    }
    results {               // provenance.json, processing.json, data_description.json, visualization_output.json,
                            // the session metadata files, quality_control.json and quality_control/, at the top level.
                            // Each to its own name, not `path '.'`: a static path is resolved without normalizing, so
                            // on S3 '.' stayed in the keys (results/./provenance.json, shown as a folder named ".")
        path { file -> file >> file.name }
    }
    nwb {                   // NWB files
        path 'nwb'
    }
}
