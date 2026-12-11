# Monolix file handler

Monolix file handler

Monolix file handler

## Super class

[`mlxtrx::FileHandler`](https://nash-delcamp-slp.github.io/mlxtrx/reference/FileHandler.md)
-\> `MonolixHandler`

## Methods

### Public methods

- [`MonolixHandler$result_files()`](#method-MonolixHandler-result_files)

- [`MonolixHandler$parse_results()`](#method-MonolixHandler-parse_results)

- [`MonolixHandler$parse_file()`](#method-MonolixHandler-parse_file)

- [`MonolixHandler$get_input_files()`](#method-MonolixHandler-get_input_files)

- [`MonolixHandler$get_output_dir()`](#method-MonolixHandler-get_output_dir)

- [`MonolixHandler$expects_summary()`](#method-MonolixHandler-expects_summary)

- [`MonolixHandler$parse_summary()`](#method-MonolixHandler-parse_summary)

- [`MonolixHandler$clone()`](#method-MonolixHandler-clone)

Inherited methods

- [`mlxtrx::FileHandler$can_monitor()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/FileHandler.html#method-can_monitor)

------------------------------------------------------------------------

### Method `result_files()`

Result files of a run into `output_dir`: the files this handler parses
into `summary.json`. Without a tool this is `summary.txt` in the output
directory; with a tool it is the tool's results file (see
`monolix_tools()`).

#### Usage

    MonolixHandler$result_files(output_dir, files = NULL, tool = NULL)

#### Arguments

- `output_dir`:

  Output directory of the run

- `files`:

  Character vector of candidate file paths, such as the recorded outputs
  of a run. `NULL` (default) looks in `output_dir`.

- `tool`:

  Monolix tool the run launched, or `NULL` or `NA` for an estimation run

#### Returns

The result files among `files`, or those that exist in `output_dir` when
`files` is `NULL`

------------------------------------------------------------------------

### Method `parse_results()`

Parse result files into the content of `summary.json`

#### Usage

    MonolixHandler$parse_results(files, tool = NULL)

#### Arguments

- `files`:

  Result files to parse, as returned by `result_files()`

- `tool`:

  Monolix tool the run launched, or `NULL` or `NA` for an estimation run

#### Returns

A list, or `NULL` when nothing could be parsed

------------------------------------------------------------------------

### Method `parse_file()`

Parse project file and extract metadata

#### Usage

    MonolixHandler$parse_file(path)

#### Arguments

- `path`:

  Path to project file

------------------------------------------------------------------------

### Method `get_input_files()`

Input files of a project: every file the project references (see
[`project_file_references()`](https://nash-delcamp-slp.github.io/mlxtrx/reference/project_file_references.md))

#### Usage

    MonolixHandler$get_input_files(path)

#### Arguments

- `path`:

  Path to project file

#### Returns

A list of `list(role, path)`

------------------------------------------------------------------------

### Method `get_output_dir()`

Get expected output directory

#### Usage

    MonolixHandler$get_output_dir(path, output_dir = NULL)

#### Arguments

- `path`:

  Path to project file

- `output_dir`:

  User-specified output directory (may be NULL)

------------------------------------------------------------------------

### Method `expects_summary()`

Monolix runs produce a summary

#### Usage

    MonolixHandler$expects_summary()

------------------------------------------------------------------------

### Method `parse_summary()`

Parse Monolix summary file

#### Usage

    MonolixHandler$parse_summary(summary_file_path)

#### Arguments

- `summary_file_path`:

  Path to summary.txt file

------------------------------------------------------------------------

### Method `clone()`

The objects of this class are cloneable with this method.

#### Usage

    MonolixHandler$clone(deep = FALSE)

#### Arguments

- `deep`:

  Whether to make a deep clone.
