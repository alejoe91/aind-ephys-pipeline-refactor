//
// AIND ephys pipeline: job dispatch (the session's streams, split per segment and shank) -> per shank, in parallel:
// preprocessing -> spike sorting -> postprocessing -> curation -> visualization -> QC, each job's results published
// as they are ready; per row: the LFP; then the session-level AIND metadata, QC collection, NWB export
//
// Data movement: an AIND session on S3 is read in place by URI (only its metadata files are staged); any other session
// (local AIND, SpikeGLX, Open Ephys, NWB) is staged into the tasks that read raw data, as ecephys_data/<name>.
// Analyzers and LFP Zarrs are read in place by URI; small files (JSON, CSV) are staged; results are published by the
// workflow outputs (main.nf) as each task finishes
//
include { EPHYS_JOB_DISPATCH     } from '../modules/local/ephys/jobdispatch'
include { EPHYS_PREPROCESSING    } from '../modules/local/ephys/preprocessing'
include { EPHYS_POSTPROCESSING   } from '../modules/local/ephys/postprocessing'
include { EPHYS_CURATION         } from '../modules/local/ephys/curation'
include { EPHYS_VISUALIZATION    } from '../modules/local/ephys/visualization'
include { EPHYS_METADATA         } from '../modules/local/ephys/metadata'
include { EPHYS_QUALITYCONTROL   } from '../modules/local/ephys/qualitycontrol'
include { EPHYS_QCCOLLECTOR      } from '../modules/local/ephys/qccollector'
include { EPHYS_PROVENANCE       } from '../modules/local/ephys/provenance'
include { NWB_LFP                } from '../modules/local/nwb/lfp'
include { NWB_ECEPHYS            } from '../modules/local/nwb/ecephys'
include { NWB_UNITS              } from '../modules/local/nwb/units'
include { SPIKESORT              } from '../subworkflows/local/spikesort'

workflow AIND_EPHYS {

    take:
    samplesheet     // list: [ meta [id], input, path, skip_streams, start, end ], one per sample sheet row (session)

    main:
    // results: outputDir (nextflow.config); when nothing sets it, it is a folder named "null"
    if( workflow.outputDir.name == 'null' ) {
        error "No results directory: set RESULTS_PATH or pass -output-dir <dir>"
    }
    // shortcut: one session per run; several rows need the session-level steps grouped per session (Review.md 5.4, P1)
    if( samplesheet.size() != 1 ) {
        error "The sample sheet must have exactly one row (one session per run), found ${samplesheet.size()}"
    }
    def (row, input_type, input_path, skip_streams_field, start_field, end_field) = samplesheet[0]
    def session = input_path.toString().replaceAll('/+$', '')
    // an empty optional field comes as [] (nf-schema)
    def skip_streams = skip_streams_field ?: null
    def start = start_field == [] ? null : start_field
    def end = end_field == [] ? null : end_field
    if( start != null && end != null && start >= end ) {
        error "start must be before end: ${row.id}"
    }
    // an AIND session on S3 is read in place (its streams by s3:// URI); every other session is staged
    def streaming = input_type == 'aind' && session.startsWith('s3://')
    println "SESSION: ${session} (${input_type}${streaming ? ', read in place' : ''})"
    println "OUTPUT DIR: ${workflow.outputDir}"
    println "SORTER: ${params.sorter}"

    // Provenance: pipeline version and commit, command line and the parameters of the run
    def provenance = [
        pipeline_url: workflow.manifest.homePage,
        pipeline_version: workflow.manifest.version,
        pipeline_commit: workflow.commitId,
        pipeline_revision: workflow.revision,
        container_tag: workflow.manifest.version,
        sorter: params.sorter,
        command_line: workflow.commandLine,
        parameters: params
    ]
    EPHYS_PROVENANCE ( groovy.json.JsonOutput.toJson(provenance) )

    // Only the session's metadata files are staged (data_description.json, subject.json, ...): required for AIND,
    // optional (any *.json next to the data) for the other input types
    def metadata_folder = session.endsWith('.nwb') ? session.replaceFirst(~'/[^/]+$', '') : session
    def ch_session = input_type == 'aind'
        ? channel.fromPath("${session}/*.json", checkIfExists: true).collect()
        : ( metadata_folder.startsWith('http') ? channel.value([]) : channel.fromPath("${metadata_folder}/*.json").collect().ifEmpty([]) )
    // the raw session, staged into every task that reads raw data (none when read in place)
    def ch_data = streaming ? channel.value([]) : channel.value( file(session, checkIfExists: true) )

    // Job dispatch (one task per session): its streams, split per recording segment and shank (job_<recording>.json)
    EPHYS_JOB_DISPATCH (
        channel.of( [ row, input_type, streaming ? session : null, skip_streams, start, end ] ),
        ch_data,
        ch_session
    )
    // one item per job, so every following step runs per shank. meta: id (the recording, which names every output),
    // row (the sample sheet row), stream, segment and shank (null when not split), row_jobs and stream_jobs (the row's
    // and the stream's number of jobs)
    def ch_jobs = EPHYS_JOB_DISPATCH.out.jobs.flatMap { meta, jobs ->
        def row_jobs = [jobs].flatten()
        def metas = row_jobs.collect { job -> jobMeta( meta, job, row_jobs.size() ) }
        def stream_jobs = metas.countBy { m -> m.stream }
        [ metas, row_jobs ].transpose().collect { m, job -> [ m + [ stream_jobs: stream_jobs[m.stream] ], job ] }
    }

    // Preprocessing (one task per job): its outputs are the job's own, keyed by the job's meta
    EPHYS_PREPROCESSING ( ch_jobs, ch_session, ch_data )
    // every part's job file, for the steps that run once per session (results collector, NWB)
    def ch_all_jobs = ch_jobs.map { _meta, job -> job }.collect()

    // Each job's lane: one item per job, extended by each step's outputs (one join per step). A step's status
    // ('ok' / 'skipped') goes into meta.status, which the workflow decides by (e.g. what to publish); a skipped job
    // still goes through every step, whose scripts write placeholder outputs for it.
    //   [ meta, job, preprocessed, binary, motion, preprocessedviz, preprocessing data process ]
    def ch_preprocessed = ch_jobs
        .join( EPHYS_PREPROCESSING.out.recording, failOnMismatch: true, failOnDuplicate: true )
        .map { meta, job, preprocessed, binary, motion, viz, pre_dp, status ->
            [ meta + [ status: status ], job, preprocessed, binary, motion, viz, pre_dp ]
        }

    // Spike sorting with the selected sorter (one task per job)
    SPIKESORT (
        params.sorter,
        ch_preprocessed.map { meta, _job, preprocessed, binary, motion, _viz, _pre_dp -> [ meta, preprocessed, binary, motion ] }
    )
    //   ... + [ spikesorted, spikesorted motion, sorting data process ]; meta.status: the sorting's
    def ch_sorted = ch_preprocessed
        .join( SPIKESORT.out.sorted, failOnMismatch: true, failOnDuplicate: true )
        .map { meta, job, preprocessed, binary, motion, viz, pre_dp, spikesorted, sorted_motion, sort_dp, status ->
            [ meta + [ status: status ], job, preprocessed, binary, motion, viz, pre_dp, spikesorted, sorted_motion, sort_dp ]
        }

    // Postprocessing (one task per job)
    EPHYS_POSTPROCESSING (
        ch_sorted.map { meta, job, preprocessed, binary, motion, _viz, _pre_dp, spikesorted, _sorted_motion, _sort_dp ->
            [ meta, job, preprocessed, binary, motion, spikesorted ]
        },
        ch_session,
        ch_data
    )

    // Each job's analyzer, passed on by its location (S3 URI on AWS Batch): the following steps read only the arrays
    // they use instead of staging the whole analyzer
    def ch_analyzer = EPHYS_POSTPROCESSING.out.postprocessed.map { meta, analyzer -> [ meta, analyzer.toUriString() ] }

    // Curation (one task per job): unit labels (written into the analyzer too) and the curated sorting
    EPHYS_CURATION ( ch_analyzer )
    // the analyzers of the sorted jobs, with their unit labels (placeholders of skipped jobs left out)
    def ch_labelled = EPHYS_CURATION.out.analyzer.filter { meta, _analyzer -> meta.status == 'ok' }
    //   ... + [ analyzer location, unit labels, curation, curated sorting ]
    def ch_curated = ch_sorted
        .join( ch_analyzer, failOnMismatch: true, failOnDuplicate: true )
        .join( EPHYS_CURATION.out.curated, failOnMismatch: true, failOnDuplicate: true )

    // Visualization (one task per job). Visualization and QC get only the preprocessed recording's description
    // (lazy, refers to the raw data), not the preprocessed traces folder.
    EPHYS_VISUALIZATION (
        ch_curated.map { meta, job, preprocessed, _binary, motion, viz, _pre_dp, _spikesorted, _sorted_motion, sort_dp, analyzer, unit_labels, _curation, _curated ->
            [ meta, job, descriptionOf( preprocessed ), viz, motion, analyzer, unit_labels, sort_dp ]
        },
        ch_session,
        ch_data
    )

    // Quality control (one task per job): starts as soon as this job's steps are done, from its own outputs
    EPHYS_QUALITYCONTROL (
        ch_curated
            .join( EPHYS_VISUALIZATION.out.visualization, failOnMismatch: true, failOnDuplicate: true )
            .map { meta, job, preprocessed, _binary, motion, _viz, pre_dp, _spikesorted, sorted_motion, _sort_dp, analyzer, unit_labels, curation, _curated, visualization ->
                [ meta, job, descriptionOf( preprocessed ), motion, analyzer, sorted_motion, curation, unit_labels, visualization, pre_dp ]
            },
        ch_session,
        ch_data
    )

    // Session-level AIND metadata, from small JSON files only: every step's data process (the data_process topic),
    // the visualization links, the job files and the session metadata
    EPHYS_METADATA (
        ch_session,
        ch_all_jobs,
        channel.topic('data_process').flatMap { _meta, files -> [files].flatten() }.collect().ifEmpty([]),
        EPHYS_VISUALIZATION.out.visualization.flatMap { _meta, files -> [files].flatten() }.collect().ifEmpty([])
    )

    // Quality control collection: one quality_control.json
    EPHYS_QCCOLLECTOR (
        EPHYS_QUALITYCONTROL.out.json.collect(),
        EPHYS_QUALITYCONTROL.out.figures.collect()
    )

    // NWB: the LFP per stream in parallel (alongside sorting), one NWB file per block/segment, then the units added
    // from each job's analyzer (read in place) and curation labels
    def ch_lfp = channel.value([])
    if( params.nwb_ecephys_write_lfp ) {
        // a stream's jobs (its segments and shanks), gathered as soon as job dispatch has planned them
        NWB_LFP (
            ch_jobs
                .map { meta, job -> [ groupKey( meta.stream, meta.stream_jobs ), job ] }
                .groupTuple()
                .map { stream, jobs -> [ [ id: stream.toString() ], jobs.sort { f -> f.name } ] },
            ch_data
        )
        ch_lfp = NWB_LFP.out.lfp.flatMap { _meta, zarrs -> [zarrs].flatten() }.map { zarr -> zarr.toUriString() }.collect()
    }
    NWB_ECEPHYS ( ch_session, ch_data, ch_all_jobs, ch_lfp )
    NWB_UNITS (
        ch_session,
        ch_data,
        ch_all_jobs,
        // the analyzers of the jobs that were sorted (a skipped job has a placeholder instead), once curation has
        // written their unit labels
        ch_labelled.map { _meta, analyzer -> analyzer }.collect().ifEmpty([]),
        EPHYS_CURATION.out.curated.flatMap { _meta, unit_labels, _curation, _curated -> [unit_labels].flatten() }.collect().ifEmpty([]),
        NWB_ECEPHYS.out.nwb.flatten().collect()
    )

    emit:
    // published by main.nf into outputDir, each job's files as soon as they exist
    preprocessed      = EPHYS_PREPROCESSING.out.recording.flatMap { meta, preprocessed, _binary, _motion, _viz, _pre_dp, _status ->
        descriptionOf( preprocessed ).collect { f -> [ meta, f ] }
    }
    motion            = EPHYS_PREPROCESSING.out.recording.flatMap { meta, _preprocessed, _binary, motion, _viz, _pre_dp, _status ->
        [motion].flatten().collect { f -> [ meta, f ] }
    }
    spikesorted       = SPIKESORT.out.sorted   // successful sorts only
        .filter { _meta, _sorted, _sorted_motion, _sort_dp, status -> status == 'ok' }
        .map { meta, sorted, _sorted_motion, _sort_dp, _status -> [ meta, sorted ] }
    spikesorted_motion = SPIKESORT.out.sorted.flatMap { meta, _sorted, sorted_motion, _sort_dp, _status ->
        [sorted_motion].flatten().collect { f -> [ meta, f ] }
    }
    postprocessed     = ch_labelled.map { meta, analyzer -> [ meta, file(analyzer) ] }   // with the unit labels
    curated           = EPHYS_CURATION.out.curated.flatMap { meta, _unit_labels, _curation, curated ->
        [curated].flatten().collect { f -> [ meta, f ] }
    }
    results           = EPHYS_PROVENANCE.out.provenance
        .mix( EPHYS_METADATA.out.metadata, EPHYS_QCCOLLECTOR.out.json, EPHYS_QCCOLLECTOR.out.figures )
        .flatten()   // one file (or the quality_control folder) per item, each published to its own name
    nwb               = NWB_UNITS.out.nwb.mix( NWB_UNITS.out.error )
}

//
// The preprocessed recording's description only (preprocessed_<recording>.json / .pkl), without its traces folder
//
def descriptionOf(preprocessed) {
    return [preprocessed].flatten().findAll { f -> f.name.endsWith('.json') || f.name.endsWith('.pkl') }
}

//
// A job's meta, from its job_<recording>.json: <recording> is <stream>_recording[<segment>][_group<shank>]
// (bin/job_dispatch.py)
//
def jobMeta(row, job, int row_jobs) {
    def recording = job.name.replaceFirst(~'^job_', '').replaceFirst(~'\\.json$', '')
    def parts = recording.tokenize('_')
    def shank = parts.last().startsWith('group') ? parts.last().substring(5) : null
    def segment = parts.findAll { part -> part.startsWith('recording') }.last().substring(9)
    def stream = recording.replaceFirst(~'_recording\\d*(_group\\d+)?$', '')
    return [ id: recording, row: row.id, stream: stream, segment: segment ?: null, shank: shank, row_jobs: row_jobs ]
}
