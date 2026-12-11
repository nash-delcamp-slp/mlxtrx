# Resolve the output directory given for a run of a project file

A relative `output_dir` is under the project's folder, whether or not it
exists yet, as Monolix 2024R1 resolves `--output-dir`; an absolute one
is used as it is.

## Usage

``` r
resolve_output_dir(path, output_dir)
```

## Arguments

- path:

  Character scalar. Path to project file.

- output_dir:

  Character scalar. Output directory given for the run.

## Value

Character scalar. Resolved output directory path.
