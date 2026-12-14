# Changelog

## mlxtrx 0.3.2

- For a grid run that ended without results,
  [`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md)
  (and so
  [`print_report_summary()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/print_report_summary.md))
  adds to `details` the last line of the job’s stderr file
  (`<project file>.e<job_id>`) that is not a warning, e.g.
  `job stderr (run1.mlxtran.e123): FATAL: ... could not open image ...`
  when a node could not start Monolix. The file is read each time, so
  runs recorded before this version show it too while the file is there.

## mlxtrx 0.3.1

- Columns of the data frames mlxtrx returns
  ([`runs_data()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/runs_data.md),
  [`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md),
  the `check_*()` functions,
  [`get_run_files()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/get_run_files.md),
  [`finalize_runs()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/finalize_runs.md),
  [`archive_run()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/archive_run.md),
  [`verify_archive()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/verify_archive.md)
  and
  [`restore_run()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/restore_run.md))
  have a `label` attribute, which RStudio’s
  [`View()`](https://rdrr.io/r/utils/View.html) shows under the column
  name.
- `runs_data(include_summary = TRUE)` gains `condition_number`, the
  ratio of the largest to the smallest eigenvalue of the correlation
  matrix of the estimates, as Monolix reports it in `summary.txt`.
- `eigenvalue_max` is the largest eigenvalue. It was the condition
  number whenever the smallest eigenvalue was below 1, because the three
  numbers on Monolix’s eigenvalue line were read as a list rather than
  by position. Runs recorded before this version keep the values stored
  when they were recorded, and have no `condition_number`.

## mlxtrx 0.3.0

### Tool runs

- Runs started with `mono(tool = )` are judged per model and tool. A
  tool run never hides the model’s estimation run, and an estimation run
  never hides a tool run. A run recorded with a tool Monolix 2024R1
  rejects (such as `"convergenceAssessment"`) counts as an estimation
  run.
- A tool run succeeds when the tool’s results file is written
  (`Assessment/assessment.txt`, `Bootstrap/populationSummary.txt` or
  `ModelBuilding/modelBuilding.txt`), and records only its tool folder.
  [`runs_data()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/runs_data.md)
  gains `n_runs`, the number of runs inside the tool run (assessment
  runs, bootstrap replicates, model-building candidates), and for model
  building `ofv` and `bicc` of the model with the lowest finite BICc
  (`NA` when Monolix writes `nan` for every model).
- [`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md),
  [`check_completion_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/check_completion_status.md),
  [`check_project_file_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/check_project_file_status.md)
  and
  [`archive_run()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/archive_run.md)
  gain a `tool` column (`NA` for an estimation run and for PKanalix and
  Simulx).
- [`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md),
  [`check_completion_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/check_completion_status.md)
  and
  [`check_project_file_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/check_project_file_status.md)
  give one row per model and tool, so a model with tool runs has more
  than one row.
- `runs_data(latest_only = TRUE)` keeps the latest run of each model and
  tool.
- [`mono()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/mono.md)
  rejects a `tool` other than `"assessment"`, `"bootstrap"` and
  `"modelBuilding"` (Monolix 2024R1) before launching anything.
- A relative `output_dir` is resolved against the project file’s folder,
  also on a first run, as Monolix does.
- Directory scans skip the project files of the runs inside a tool run.
- [`archive_run()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/archive_run.md)
  archives a bootstrap’s estimation run with it, and stops, naming the
  model, when that run is not clean.
- [`archive_run()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/archive_run.md)
  skips a model that has no run, with a message naming it, in place of
  an error.
- [`restore_run()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/restore_run.md)
  reports `"already_present"` for a file under `to` that already has the
  archived content and leaves it in place, so a model’s estimation and
  its bootstrap restore into one folder. A file with other content is
  still an error. The run’s `config.ini` copy is restored as
  `config-<run_id>.ini`.
- An estimation run recorded after a tool run of the same model started
  shows as `output_suspect`.

## mlxtrx 0.2.1

### Documentation

- [`mono()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/mono.md)
  documents the `tool` values Monolix 2024R1 accepts: `"assessment"`
  (convergence assessment), `"modelBuilding"` and `"bootstrap"`. It
  rejects `"convergenceAssessment"`, the value in its online
  documentation, and `"monolix"`. `config` documents the blocks a config
  file holds.

### Fixes

- [`mono()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/mono.md)
  passes `config` to Monolix as the absolute path it records. A relative
  path used to reach Monolix as given, and Monolix 2024R1 resolves it
  against its own install folder: it reported that the file does not
  exist, ran nothing and exited with status 0. A config path with spaces
  is quoted.

## mlxtrx 0.2.0

### Archiving key runs

- [`archive_run()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/archive_run.md)
  keeps a complete copy of a clean run: the project file, every input
  (data, model, regressor, dose and Simulx external files, a `config =`
  file), every recorded output and the run’s `config.ini` copy. Files
  are stored once each under their SHA-256, inside the store by default
  or in another folder (`options(mlxtrx.archive = )` or `archive =`).
  The live project folder stays fully usable.
- [`verify_archive()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/verify_archive.md)
  checks every archived copy against its hash.
- [`restore_run()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/restore_run.md)
  rebuilds chosen parts of an archived run in a new folder, never
  overwriting a file. By default it restores the project and its
  outputs; model, data and config files are opt-in, and for each model
  or data file left out it says whether the current file still matches
  the archived copy. Called interactively without choosing parts, it
  shows a menu.
- [`retrieve_file()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/retrieve_file.md)
  fetches one archived file, e.g. the exact data a run used.
- [`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md)
  gains an `archived` column.

### Status and sources

- [`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md)
  reports `untracked_results` for a model whose output folder holds
  results that no recorded run produced, e.g. from the GUI or
  lixoftConnectors.
- [`source_note()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/source_note.md)
  returns a TFL footnote naming the runs behind its source files, and
  warns when a source file changed.
  [`check_output_files()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/check_output_files.md)
  gains `project_path`.

### Reproducibility

- Each run keeps a copy of the tool’s `config.ini` in its folder in the
  store, recorded in `run.json`.
  [`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md)
  does not compare it, so editing preferences doesn’t flag models.

### Fixes

- Project files with upper-case extensions (`.MLXTRAN`, `.PKX`, `.SMLX`)
  are found by
  [`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md)
  and the `check_*()` functions.
- A runner given by name (`cmd = "monolix.sh"`) is located on PATH, so
  its software version and `config.ini` copy are recorded.

## mlxtrx 0.1.0

First release.

### Launching runs

- [`mono()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/mono.md),
  [`pk()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/mono.md)
  and
  [`sim()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/mono.md)
  launch Monolix, PKanalix and Simulx projects, many per call, on the
  grid (`mono24`, `pk24`, `sim24`) or locally (`monolix.sh`,
  `pkanalix.sh`, `simulx.sh`).
- Before launching, the command is checked and
  [`check_config_ini()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/check_config_ini.md)
  checks the charts-data export settings in the tool’s `config.ini`.

### Run store

- Runs are recorded in a store of plain JSON files, one folder per run,
  set with `options(mlxtrx.store = )` or `store =`
  ([`default_store()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/default_store.md)).
  Files are written atomically and never overwritten, so concurrent
  sessions can share a store.
- Each run records the command, settings, software version, user, host,
  submission and completion times, and every input and output file with
  its SHA-256 hash. Inputs are every file the project references, plus a
  config file passed with `config =`.
- The software version comes from the run’s `summary.txt` when Monolix
  or PKanalix reports it, else from the command.
- [`finalize_runs()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/finalize_runs.md)
  records runs whose launching session ended before they finished,
  flagging outputs written well after the rest.

### Results

- Run states: `submit_failed`, `unrecorded`, `completion_crashed`,
  `recorded`, `recorded_late` and `no_results`.
- Statistics: Monolix values from `summary.txt` and observation counts;
  PKanalix tasks, individuals, compartmental analysis criteria and
  bioequivalence ratios; Simulx tasks.
- [`runs_data()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/runs_data.md)
  returns every run as one data frame;
  [`get_run_files()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/get_run_files.md)
  lists a run’s files.

### Status

- [`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md)
  gives one condition per model, file or folder: `never_run`, `failed`,
  `unfinished`, `inputs_changed`, `output_edited`, `output_suspect`,
  `clean_late`, `clean` or `untracked`.
  [`print_report_summary()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/print_report_summary.md)
  prints it as a report.
- [`check_completion_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/check_completion_status.md),
  [`check_project_file_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/check_project_file_status.md),
  [`check_input_file_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/check_input_file_status.md),
  [`check_output_file_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/check_output_file_status.md)
  and
  [`check_output_files()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/check_output_files.md)
  answer narrower questions about project, input and output files.
