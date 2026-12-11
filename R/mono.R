#' Submit Monolix, PKanalix and Simulx jobs to grid and record runs in the run store
#'
#' `mono()` is the Monolix entry point: it submits Monolix projects
#' (`.mlxtran`) and records each run in the run store. `pk()` and `sim()` run
#' PKanalix (`.pkx`) and Simulx (`.smlx`) projects the same way. They call
#' `mono()` with the PKanalix or Simulx command and pass it only `path`,
#' `thread`, `mode`, `cmd`, `store` and `require_charts_data`.
#'
#' @param path Character vector. Paths to existing project files: Monolix
#'   (`.mlxtran`) for `mono()`, PKanalix (`.pkx`) for `pk()` and Simulx
#'   (`.smlx`) for `sim()`.
#' @param output_dir Character vector or `NULL`. Monolix option: directory for
#'   output files, passed as the `--output-dir` argument to the Monolix
#'   command. A relative directory is resolved against the folder of the
#'   project file. If `NULL` (default), Monolix uses the export path from the
#'   project file. PKanalix and Simulx 2024R1 reject `--output-dir`, so
#'   `pk()` and `sim()` have no such argument.
#'   Should be same length as `path`, length 1, or `NULL`.
#' @param thread Integer vector or `NULL`. Number of threads.
#'   Passed as `--thread` argument to the command.
#'   Should be same length as `path`, length 1, or `NULL`.
#' @param tool Character vector or `NULL`. Monolix option: the tool to launch,
#'   passed as the `--tool` argument to the Monolix command (Monolix 2024R1
#'   only). PKanalix and Simulx 2024R1 reject `--tool`, so `pk()` and `sim()`
#'   have no such argument. The values are:
#'   * `"assessment"`: convergence assessment.
#'   * `"bootstrap"`: bootstrap. It needs the project's estimation results;
#'     without them Monolix exits with status 0 and writes no bootstrap
#'     results.
#'   * `"modelBuilding"`: model building.
#'
#'   If `NULL` (default), Monolix runs the tasks saved in the project.
#'   Monolix 2024R1 stops with "not a valid monolix perspective" (exit
#'   status 134) for `"convergenceAssessment"`, the value listed in its
#'   [command-line documentation](https://monolixsuite.slp-software.com/monolix/2024R1/running-through-command-line),
#'   and for `"monolix"`; `mono()` rejects both before launching anything.
#'   Should be same length as `path`, length 1, or `NULL`.
#' @param mode Character vector or `NULL`. Console mode
#'   (`"none"`, `"basic"`, or `"complete"`).
#'   Passed as `--mode` argument to the command.
#'   If `NULL` (default), the command uses `"basic"`.
#'   Should be same length as `path`, length 1, or `NULL`.
#' @param config Character vector or `NULL`. Monolix option: path to a config
#'   file with settings for `tool`, in a `[modelBuilding]`, `[assessment]` or
#'   `[bootstrap]` block. Settings the file leaves out keep the values saved
#'   in the project, or the Monolix defaults. A relative path is read from
#'   the working directory, or next to the project file when it is not
#'   found there.
#'   Passed as an absolute path in the `--config` argument to the Monolix
#'   command, and recorded as an input of the run (role `"config"`) so a later
#'   edit shows as a changed input. PKanalix and Simulx 2024R1 reject
#'   `--config`, so `pk()` and `sim()` have no such argument.
#'   Should be same length as `path`, length 1, or `NULL`.
#' @param cmd Character vector. The command to execute. Must be
#'   identifiable by `Sys.which()` and contain "mono", "pk" or "sim" in the
#'   name: a grid command such as `mono24`, `pk24` or `sim24`, or a local
#'   runner `monolix.sh`, `pkanalix.sh` or `simulx.sh`. Defaults to the
#'   `mlxtrx.monolix_cmd` option or "mono24" for `mono()`, the
#'   `mlxtrx.pkanalix_cmd` option or "pk24" for `pk()` and the
#'   `mlxtrx.simulx_cmd` option or "sim24" for `sim()`. Should be same length
#'   as `path` or length 1.
#' @param store Character scalar. The run store directory (see
#'   [default_store()]). Defaults to `default_store()`. Created when the first
#'   run is recorded.
#' @param require_charts_data A logical indicating whether charts data must
#'   be exported. This requires the relevant config.ini file includes options
#'   `exportChartsData=true`, `export-charts-datasets=true`, and, except for
#'   PKanalix, `exportVPCSimulations=true` (see [check_config_ini()]).
#'
#' @return Character vector. The run IDs of all jobs, in the order of `path`.
#'
#' @details
#' Jobs are submitted one at a time. For each job, this function:
#' \enumerate{
#'   \item Records the project and input files (path, SHA-256, size,
#'     modification time) and the settings passed to the command, and creates
#'     a run folder `<store>/runs/<run_id>/`
#'   \item Submits the job using `system2()` and extracts the job ID from the
#'     submission output
#'   \item Writes `run.json` straight away: the records above, the command,
#'     job ID, software version, submission time and output, user and host
#' }
#'
#' A Monolix run with `tool` records only its tool folder (`Assessment/`,
#' `Bootstrap/` or `ModelBuilding/` under the output directory) as its
#' outputs. It succeeds when the tool's results file is written
#' (`Assessment/assessment.txt`, `Bootstrap/populationSummary.txt` or
#' `ModelBuilding/modelBuilding.txt`). The estimation runs inside a tool
#' run (a bootstrap's replicates, a model-building candidate) stay files of
#' that one run and are not runs of their own. [run_status()] and
#' [runs_data()] judge each model and tool by its own latest run, so a tool
#' run never hides the model's estimation run.
#'
#' Each run also keeps a copy of the tool's user preferences file
#' (`config.ini`) as `<run folder>/config.ini`, taken just before the job is
#' submitted, and `run.json` records the file (path, SHA-256, size,
#' modification time) as `config_ini`. The copy is not compared by
#' [run_status()]. A run is recorded without `config_ini` when the file cannot
#' be found or copied.
#'
#' If a step fails, no further jobs are submitted and the error names the
#' runs already submitted, which [finalize_runs()] can record once they
#' finish.
#'
#' A submission that yields no job ID and no local result is recorded with
#' `submission.ok = false` and is not monitored.
#'
#' Once all jobs are submitted, the function polls the job queue until every
#' submitted job has finished, then records each run's completion in a
#' `completion/` folder of the run: the output files written since submission
#' (`outputs.json`), the statistics parsed from the run's results
#' (`summary.json`: `summary.txt` for Monolix, the result tables under
#' `PKanalix/IndividualParameters` for PKanalix, the files under
#' `Simulation/` and `Endpoints/` for Simulx) and, last, `done.json`.
#' A Monolix, PKanalix or Simulx run recorded without `summary.json` is in
#' state `"no_results"` (see [runs_data()]).
#'
#' The local runners `monolix.sh`, `pkanalix.sh` and `simulx.sh` run the
#' project in the foreground with `--no-gui`;
#' the submission succeeded when the command exits with status 0, and the run
#' is recorded straight away.
#'
#' Paths inside the store are relative to the folder that holds the store
#' when the file is inside it, and absolute otherwise.
#'
#' @examples
#' \dontrun{
#' # Basic usage with default settings
#' mono("path/to/project.mlxtran")
#'
#' # Multiple jobs
#' mono(c("project1.mlxtran", "project2.mlxtran"))
#'
#' # Specify custom output directory and thread count
#' mono(
#'   path = "project.mlxtran",
#'   output_dir = "custom-project-output",
#'   thread = 4
#' )
#'
#' # Record runs in a specific store
#' mono("project.mlxtran", store = "path/to/monolix/.mlxtrx")
#'
#' # PKanalix project on the grid, or with the local runner
#' pk("project.pkx")
#' pk("project.pkx", cmd = "/path/to/MonolixSuite2024R1/bin/pkanalix.sh")
#' }
#'
#' @export
mono <- function(
  path,
  output_dir = NULL,
  thread = NULL,
  tool = NULL,
  mode = NULL,
  config = NULL,
  cmd = getOption("mlxtrx.monolix_cmd", "mono24"),
  store = default_store(),
  require_charts_data = TRUE
) {
  assertthat::assert_that(
    all(file.exists(path)),
    msg = "All `path`s should be paths to existing Monolix, PKanalix or Simulx project files."
  )

  assertthat::assert_that(
    is.character(cmd),
    all(Sys.which(cmd) != ""),
    all(grepl("mono|pk|sim", cmd, ignore.case = TRUE)),
    msg = "All `cmd` commands must be 'mono', 'pk' or 'sim' commands that can be identified by `Sys.which()`."
  )

  validate_tool(
    if (is.null(tool)) NULL else rep_len(tool, length(path)),
    path
  )

  assertthat::assert_that(
    assertthat::is.string(store),
    msg = "`store` must be a path to the run store directory."
  )

  if (require_charts_data) {
    for (.cmd in unique(cmd)) {
      check_config_ini(cmd = Sys.which(.cmd))
    }
  }

  # Recycle all arguments to match length of path
  recycle <- function(x) if (is.null(x)) NULL else rep_len(x, length(path))
  cmd_recycled <- rep_len(cmd, length(path))
  output_dir_recycled <- recycle(output_dir)
  thread_recycled <- recycle(thread)
  tool_recycled <- recycle(tool)
  mode_recycled <- recycle(mode)
  config_recycled <- recycle(config)

  root <- store_root_dir(store)
  run_ids <- character(length(path))
  run_dirs <- character(length(path))
  job_ids <- rep(NA_integer_, length(path))

  submitted <- 0L
  tryCatch(
    for (i in seq_along(path)) {
      # Everything that reads the project or the store happens before the
      # submission, so a failure here stops the batch before this job runs.
      project <- file_record(path[i], root)
      config_path <- resolve_config_path(config_recycled[i], path[i])
      inputs <- input_records(path[i], root, config = config_path)
      # The effective output directory is resolved and saved now, so
      # completion does not depend on later project edits or on the working
      # directory it runs in.
      handler <- get_file_handler(fs::path_ext(path[i]))
      resolved_output_dir <- path_to_record(
        handler$get_output_dir(path[i], output_dir_recycled[i]),
        root
      )
      settings <- list(
        output_dir = output_dir_recycled[i],
        thread = thread_recycled[i],
        tool = tool_recycled[i],
        mode = mode_recycled[i],
        config = config_path
      )
      run <- store_create_run(store)
      # A snapshot or launch that errors or is interrupted leaves no run.json,
      # so its run folder is removed before the condition carries on.
      remove_unwritten_run <- function(cnd) {
        if (!file.exists(file.path(run$run_dir, "run.json"))) {
          unlink(run$run_dir, recursive = TRUE)
        }
      }
      withCallingHandlers(
        {
          config_ini <- snapshot_config_ini(cmd_recycled[i], run$run_dir, root)
          submitted_at <- Sys.time()
          submission <- execute_job(
            path = path[i],
            output_dir = output_dir_recycled[i],
            thread = thread_recycled[i],
            tool = tool_recycled[i],
            mode = mode_recycled[i],
            config = config_path,
            cmd = cmd_recycled[i]
          )
        },
        error = remove_unwritten_run,
        interrupt = remove_unwritten_run
      )
      submitted <- i
      run_ids[i] <- run$run_id
      run_dirs[i] <- run$run_dir
      job_ids[i] <- submission$job_id

      store_write_json(
        list(
          schema = 1L,
          run_id = run$run_id,
          launcher = "cli",
          project = project,
          inputs = inputs,
          config_ini = config_ini,
          settings = settings,
          output_dir = resolved_output_dir,
          cmd = cmd_recycled[i],
          job_id = if (is.na(submission$job_id)) NULL else submission$job_id,
          software_version = na_to_null(cmd_software_version(cmd_recycled[i])),
          submitted_at = format_utc(submitted_at),
          submission = list(ok = submission$ok, output = I(submission$output)),
          user = Sys.info()[["user"]],
          host = Sys.info()[["nodename"]],
          mlxtrx_version = as.character(utils::packageVersion("mlxtrx"))
        ),
        file.path(run$run_dir, "run.json")
      )
    },
    error = function(e) {
      if (submitted == 0L) {
        stop(e)
      }
      stop(
        conditionMessage(e),
        "\nRuns already submitted: ",
        paste(run_ids[seq_len(submitted)], collapse = ", "),
        ". Record them with finalize_runs() once they finish.",
        call. = FALSE
      )
    }
  )

  monitor_jobs(
    path = path,
    run_id = run_ids,
    run_dir = run_dirs,
    job_id = job_ids,
    cmd = cmd_recycled,
    store = store
  )

  return(run_ids)
}

# Whether `cmd` is a local runner, which runs the project in the foreground
# and has finished when it returns.
is_local_runner <- function(cmd) {
  basename(cmd) %in% c("monolix.sh", "pkanalix.sh", "simulx.sh")
}

#' @rdname mono
#' @export
pk <- function(
  path,
  thread = NULL,
  mode = NULL,
  cmd = getOption("mlxtrx.pkanalix_cmd", "pk24"),
  store = default_store(),
  require_charts_data = TRUE
) {
  mono(
    path = path,
    thread = thread,
    mode = mode,
    cmd = cmd,
    store = store,
    require_charts_data = require_charts_data
  )
}

#' @rdname mono
#' @export
sim <- function(
  path,
  thread = NULL,
  mode = NULL,
  cmd = getOption("mlxtrx.simulx_cmd", "sim24"),
  store = default_store(),
  require_charts_data = FALSE
) {
  mono(
    path = path,
    thread = thread,
    mode = mode,
    cmd = cmd,
    store = store,
    require_charts_data = require_charts_data
  )
}

na_to_null <- function(x) {
  if (length(x) == 0L || is.na(x)) NULL else x
}

# File records of a project's input files, each with its role ("data",
# "model", "other"), plus the configuration file passed with `config` (role
# "config"). Files that do not exist are left out; built-in library models
# are kept.
input_records <- function(path, root, config = NULL) {
  handler <- get_file_handler(fs::path_ext(path))
  inputs <- handler$get_input_files(path)
  if (!is.null(config)) {
    inputs[[length(inputs) + 1L]] <- list(role = "config", path = config)
  }
  records <- list()
  for (input in inputs) {
    if (file.exists(input$path) || is_builtin_path(input$path)) {
      records[[length(records) + 1L]] <- c(
        list(role = input$role),
        file_record(input$path, root)
      )
    }
  }
  records
}

# Config file path as an absolute path; a relative path that does not exist
# from the working directory is looked up next to the project file.
resolve_config_path <- function(config, path) {
  if (is.null(config)) {
    return(NULL)
  }
  if (!fs::is_absolute_path(config) && !file.exists(config)) {
    config_built <- file.path(dirname(path), config)
    if (file.exists(config_built)) {
      config <- config_built
    }
  }
  normalizePath(config, mustWork = FALSE)
}

#' Execute a single Monolix job
#'
#' Submits a single Monolix job to the grid and extracts the job ID.
#'
#' @param path Character scalar. Path to a single existing Monolix project file.
#' @param output_dir Character scalar or `NULL`. Directory for output files.
#' @param thread Integer scalar or `NULL`. Number of threads used by Monolix.
#' @param tool Character scalar or `NULL`. Monolix tool to launch (see
#'   [mono()]).
#' @param mode Character scalar or `NULL`. Console mode.
#' @param config Character scalar or `NULL`. Configuration file path.
#' @param cmd Character scalar. The Monolix command to execute.
#'
#' @return A list with `job_id` (integer, `NA` when no job ID was found),
#'   `ok` (logical) and `output` (character, the command's output). For the
#'   local runners `monolix.sh`, `pkanalix.sh` and `simulx.sh`, `ok` is
#'   `TRUE` when the
#'   command exits with status 0. For other commands, `ok` is `TRUE` when a
#'   job ID was found or the command reports that results have been loaded.
#'
#' @keywords internal
execute_job <- function(
  path,
  output_dir = NULL,
  thread = NULL,
  tool = NULL,
  mode = NULL,
  config = NULL,
  cmd = "mono24"
) {
  # A non-zero exit status is reported below from the "status" attribute, so
  # system2()'s own warning about it is muffled.
  result <- suppressWarnings(system2(
    cmd,
    args = c(
      if (is_local_runner(cmd)) "--no-gui" else NULL,
      paste("-p", shQuote(normalizePath(path))),
      if (!is.null(output_dir)) {
        paste("--output-dir", shQuote(output_dir))
      } else {
        NULL
      },
      if (!is.null(thread)) paste("--thread", thread) else NULL,
      if (!is.null(tool)) paste("--tool", tool) else NULL,
      if (!is.null(mode)) paste("--mode", mode) else NULL,
      if (!is.null(config)) paste("--config", shQuote(config)) else NULL
    ),
    stdout = TRUE,
    stderr = TRUE
  ))
  output <- as.character(result)

  # Local runners execute the project in the foreground: success is exit
  # status 0. system2() sets the "status" attribute only when it is non-zero.
  if (is_local_runner(cmd)) {
    status <- attr(result, "status") %||% 0L
    if (status == 0L) {
      message("Ran ", cmd, " for file: ", path)
      return(list(job_id = NA_integer_, ok = TRUE, output = output))
    }
    warning(
      cmd,
      " exited with status ",
      status,
      " for file: ",
      path,
      ". Last lines of output:\n",
      paste(utils::tail(output, 20), collapse = "\n")
    )
    return(list(job_id = NA_integer_, ok = FALSE, output = output))
  }

  job_id <- NA_integer_
  if (length(output) > 0) {
    job_match <- stringr::str_extract(
      output[1],
      "(?<=Submitted batch job )\\d+"
    )
    if (!is.na(job_match)) {
      job_id <- as.integer(job_match)
    }
  }

  if (is.na(job_id)) {
    if (
      any(stringr::str_detect(
        utils::head(output, 10),
        "Results have been successfully loaded"
      ))
    ) {
      message("Submitted ", cmd, " for file: ", path)
      return(list(job_id = NA_integer_, ok = TRUE, output = output))
    }
    warning(
      "Could not extract job ID from ",
      cmd,
      " output: ",
      paste(output, collapse = "\n")
    )
    return(list(job_id = NA_integer_, ok = FALSE, output = output))
  }

  message("Submitted ", cmd, " job ", job_id, " for file: ", path)
  list(job_id = job_id, ok = TRUE, output = output)
}

#' Monitor multiple jobs and record completed ones
#'
#' Polls every `poll_interval` seconds until each submitted job has finished,
#' then records its completion in the run store with `record_completion()`. A
#' job with a job ID has finished when it is no longer in the queue; a job
#' run by the local runners `monolix.sh`, `pkanalix.sh` or `simulx.sh` has
#' finished already;
#' any other job without a job ID has finished when one of its project type's
#' result files (`summary.txt` for Monolix) exists in the output directory
#' saved in its `run.json`.
#' Runs whose
#' submission failed are skipped. A run whose completion cannot be recorded
#' gives a warning naming it, and the other runs are still monitored and
#' recorded.
#'
#' The queue is read with `sq` once per poll. When `sq` fails, a warning is
#' given and the jobs with a job ID count as still queued for that poll. After
#' `sq_failure_limit` consecutive failures those runs are no longer monitored
#' and are left unrecorded, for [finalize_runs()] to record once they finish.
#'
#' @param path Character vector. Paths to Monolix project files.
#' @param run_id Character vector. Run IDs.
#' @param run_dir Character vector. Run folders in the store.
#' @param job_id Integer vector. External job IDs (from job scheduler).
#' @param cmd Character vector. The commands used for each job.
#' @param store Character scalar. The run store directory (see [default_store()]).
#' @param poll_interval Numeric. Seconds between polls.
#' @param sq_failure_limit Integer. Consecutive `sq` failures after which runs
#'   with a job ID are no longer monitored.
#'
#' @return NULL (invisible). Called for side effects.
#'
#' @keywords internal
monitor_jobs <- function(
  path,
  run_id,
  run_dir,
  job_id,
  cmd,
  store,
  poll_interval = 5,
  sq_failure_limit = 12
) {
  assertthat::assert_that(
    length(path) == length(run_id) &&
      length(run_id) == length(run_dir) &&
      length(run_id) == length(job_id),
    msg = "`path`, `run_id`, `run_dir`, and `job_id` must have the same length"
  )

  runs <- lapply(run_dir, function(dir) {
    jsonlite::read_json(file.path(dir, "run.json"))
  })
  submitted_ok <- vapply(
    runs,
    function(run) !isFALSE(run$submission$ok),
    logical(1)
  )

  # Track which jobs are still running
  running_jobs <- which(submitted_ok)

  sq_failures <- 0L

  while (length(running_jobs) > 0) {
    # Check which running jobs have completed
    completed_now <- c()

    # NULL when sq failed: every job with a job ID counts as still queued.
    queued <- character()
    if (any(!is.na(job_id[running_jobs]))) {
      queued <- tryCatch(
        sq_job_ids(),
        error = function(e) {
          warning(conditionMessage(e), call. = FALSE)
          NULL
        }
      )
      sq_failures <- if (is.null(queued)) sq_failures + 1L else 0L
    }

    for (i in running_jobs) {
      job_completed <- FALSE

      if (!is.na(job_id[i])) {
        job_completed <- !is.null(queued) &&
          !as.character(job_id[i]) %in% queued
      } else if (is_local_runner(cmd[i])) {
        # Local runners have finished when execute_job() returns.
        job_completed <- TRUE
      } else {
        ext <- fs::path_ext(path[i])
        handler <- get_file_handler(ext)

        if (!handler$can_monitor()) {
          warning(
            "Can't currently monitor .",
            ext,
            " jobs that are not submitted to the grid."
          )
          job_completed <- TRUE
        } else {
          output_dir <- path_from_record(
            runs[[i]]$output_dir,
            store_root_dir(store)
          )
          job_completed <- length(handler$result_files(
            output_dir,
            tool = runs[[i]]$settings$tool
          )) > 0L
        }
      }

      if (job_completed) {
        completed_now <- c(completed_now, i)
      }
    }

    for (i in completed_now) {
      tryCatch(
        record_completion(run_dir[i], store),
        error = function(e) {
          warning(
            "Could not record completion of run ",
            run_id[i],
            ": ",
            conditionMessage(e),
            call. = FALSE
          )
        }
      )
    }
    running_jobs <- setdiff(running_jobs, completed_now)

    # Runs with a job ID are given up once; runs without one (found by their
    # result files) keep being monitored.
    abandoned <- if (sq_failures >= sq_failure_limit) {
      running_jobs[!is.na(job_id[running_jobs])]
    } else {
      integer()
    }
    if (length(abandoned) > 0L) {
      running_jobs <- setdiff(running_jobs, abandoned)
      message(
        "sq failed ",
        sq_failures,
        " times in a row; no longer monitoring runs ",
        paste(run_id[abandoned], collapse = ", "),
        ". Record them with finalize_runs() once they finish."
      )
    }

    # Sleep before next check if there are still running jobs
    if (length(running_jobs) > 0) {
      Sys.sleep(poll_interval)
    }
  }

  invisible(NULL)
}

# Copies the tool's config.ini into `run_dir` and returns its record for
# run.json, or NULL when the file is missing or cannot be copied.
snapshot_config_ini <- function(cmd, run_dir, root) {
  ini <- config_ini_path(cmd)
  if (is.na(ini) || !file.exists(ini)) {
    return(NULL)
  }
  copy <- file.path(run_dir, "config.ini")
  if (!isTRUE(suppressWarnings(file.copy(ini, copy)))) {
    return(NULL)
  }
  c(file_record(ini, root), list(copy = "config.ini"))
}
