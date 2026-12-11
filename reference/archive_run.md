# Archive the latest run of each model and tool

Keeps an exact copy of the latest run of each model and tool (an
estimation, an assessment, a bootstrap or a model-building run) so it
can be checked and brought back later, while the live project folder
stays usable: nothing in it is changed, moved or locked. Archiving a
bootstrap also archives its model's estimation run.

## Usage

``` r
archive_run(
  path,
  store = default_store(),
  archive = getOption("mlxtrx.archive", store)
)
```

## Arguments

- path:

  Character vector. Project files, folders, or recorded input or output
  files, as in
  [`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md).

- store:

  Character scalar. The run store directory (see
  [`default_store()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/default_store.md)).
  Defaults to
  [`default_store()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/default_store.md).

- archive:

  Character scalar. The folder that holds the `objects` folder. Defaults
  to the `mlxtrx.archive` option, or else the store folder itself
  (objects in `<store>/objects`).

## Value

Invisibly, a data frame with one row per archived run and columns
`project_file`, `tool` (`NA` for an estimation run and for PKanalix and
Simulx), `run_id`, `n_files` (files in the manifest), `n_new` (objects
written by this call; files already in the archive are not counted) and
`bytes_new` (their total size in bytes). Each column has a `label`
attribute, shown by RStudio's
[`View()`](https://rdrr.io/r/utils/View.html).

## Details

Which runs: the latest run of each row (model and tool)
[`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md)
returns for `path`. A row without a run (`"never_run"`, e.g. the
estimation row of a model that only ran an assessment) is skipped; a
model with no run at all gets a message naming it. A bootstrap reads its
model's estimation results, so archiving a bootstrap row, also through
one of its output files, archives the model's latest estimation run too;
that run must exist and be `"clean"` or `"clean_late"` (or already
archived), otherwise nothing is written and the error names the model
and the estimation's condition.

What is archived, for each run: the project file, every recorded input
(model, data, other referenced files and the `config` file; Monolix
library models `lib:` are not files and are skipped), every recorded
output (for a Monolix tool run, the files of its tool folder), and the
copy of the tool's `config.ini` kept with the run.

Where: each file is stored once under its SHA-256 as
`<archive>/objects/<first 2 hex>/<remaining 62 hex>`, so a file shared
by several runs (e.g. a data set) is stored only once. Each copy is
checked against the recorded hash before it is put in place, and an
object that already exists is reused, never rewritten. The run's folder
in the store gets a manifest `archive.json` listing each archived file
(its path as recorded, io type, input role, SHA-256 and size), when and
by whom it was archived, and the archive location.

Every other row must be `"clean"` or `"clean_late"` in
[`run_status()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/run_status.md),
so the files on disk are those the run recorded; otherwise nothing is
written and the error lists each model (with its tool in brackets for a
tool row) and its condition. A run already archived gets a message and
nothing is written for it.

## Examples

``` r
if (FALSE) { # \dontrun{
archive_run("base/run3.mlxtran")
run_status("base")$archived
} # }
```
