# Test sample sheets

Templates for test runs, one per input format. Replace each `<...>` with the dataset's location, and give `start` /
`end` a short interval for a quick run.

| Sample sheet | Dataset |
| --- | --- |
| `openephys.csv` | Code Ocean data asset `ecephys_854280_2026-05-27_11-17-04` (6ac95042-7241-465c-934e-c612fd8b7865). Not compressed: its `ecephys/` folder is the raw Open Ephys output, so `path` is that folder. |
| `nwb.csv` | DANDI 000409 (version 0.260309.1324), `sub-CSHL047/sub-CSHL047_ses-2d5f6d81-38c4-4bdc-ac3c-302ea4d5f46e_desc-raw_ecephys.nwb` (IBL raw ephys, HDF5): `path` is its S3 or HTTPS download location. |
| `spikeglx.csv` | The "Imposed motion" datasets of Steinmetz et al., Science 2021 (3 datasets): `path` is a run folder. |
