#' Report one condition per model and tool
#'
#' Tells, for each model a path covers, whether the results on disk still
#' match the files that produced them. Each model has an estimation row
#' (`tool` NA) plus one row per Monolix tool (`mono(tool = )`) it has run, and
#' each row is judged by its own latest run: the run of that project file and
#' tool with the latest `submitted_at`, whatever its state. Only file content
#' (SHA-256) counts: a changed timestamp with the same content is not a change.
#'
#' What `path` covers:
#' \itemize{
#'   \item a directory: every `.mlxtran`, `.pkx` and `.smlx` file under it,
#'     recursively (as in [check_completion_status()]), with every row of
#'     each model;
#'   \item a project file: every row of that model;
#'   \item a file recorded as an input or output of the latest run of some
#'     models and tools: one row per such model and tool;
#'   \item any other existing file: one row with condition `"untracked"`.
#' }
#' A path that does not exist and is not recorded in the store is an error.
#'
#' Conditions, most serious first:
#' \enumerate{
#'   \item `"never_run"`: no estimation run of the model is recorded.
#'   \item `"untracked_results"`: results exist in the model's output folder
#'     but no recorded run produced them, e.g. a run from the GUI or
#'     lixoftConnectors.
#'   \item `"failed"`: the latest run failed to submit or finished without
#'     results.
#'   \item `"unfinished"`: the latest run's completion was not recorded, or
#'     recording it crashed.
#'   \item `"inputs_changed"`: the project file or a recorded input of the
#'     latest run has different content or is missing. Monolix library
#'     models (`lib:`) never count.
#'   \item `"output_edited"`: a recorded output of the latest run has
#'     different content or is missing.
#'   \item `"output_suspect"`: an unchanged recorded output was flagged when
#'     the latest run's completion was recorded late.
#'   \item `"clean_late"`: the latest run was recorded late and nothing above
#'     applies.
#'   \item `"clean"`: nothing above applies.
#'   \item `"untracked"`: the path is not a model, nor a file recorded by the
#'     latest run of any model.
#' }
#'
#' @param path Character vector. Files or directories to report on. Relative
#'   paths resolve against the working directory. Defaults to `"."`.
#' @param store Character scalar. The run store directory (see [default_store()]).
#'   Defaults to `default_store()`. Nothing is written to it, nor anywhere else.
#'
#' @return A data frame with one row per path, model and tool (duplicates
#'   removed), in the order of `path`; within a path, by project file, with
#'   the estimation row before the tool rows. Columns:
#'   \itemize{
#'     \item `path` (character): The path given, absolute and normalised
#'     \item `project_file` (character): Full path to the model's project file
#'       (NA when untracked)
#'     \item `tool` (character): The Monolix tool of the row's runs
#'       (`"assessment"`, `"bootstrap"` or `"modelBuilding"`); NA for the
#'       estimation row, for PKanalix and Simulx models, and when untracked
#'     \item `run_id` (character): The row's latest run (NA if none)
#'     \item `condition` (character): The most serious condition that applies
#'     \item `other_conditions` (character): The other conditions that apply,
#'       comma-separated, most serious first (NA if none)
#'     \item `details` (character): Short notes behind the conditions,
#'       separated by `"; "`. A failed or unfinished run's state comes first
#'       (`"submit failed"`, `"no results"`, `"completion not recorded"` or
#'       `"completion crashed"`). For a grid run without results, the last
#'       line of the job's stderr file (`<project file>.e<job_id>`, next to
#'       the project file) that is not a warning follows, e.g.
#'       `"job stderr (run1.mlxtran.e123): FATAL: ..."`. Then come the files,
#'       named relative to the folder that holds the store where possible,
#'       e.g.
#'       `"data/pk.csv modified; run1/summary.txt missing"`; `"recorded late"`
#'       for `"clean_late"`; for an untracked path that only older runs
#'       recorded, `"recorded only by an older run (<run_id>)"` naming the
#'       most recent of them (NA if none)
#'     \item `archived` (logical): Whether the row's latest run has been
#'       archived with [archive_run()] (FALSE when there is no run; NA when
#'       untracked)
#'     \item `submitted_at` (POSIXct): When the row's latest run was submitted
#'     \item `completed_at` (POSIXct): When the row's latest run completed
#'       (NA if not completed)
#'   }
#'   Each column has a `label` attribute, shown by RStudio's `View()`.
#'
#' @seealso [print_report_summary()]
#' @export
run_status <- function(path = ".", store = default_store()) {
  assertthat::assert_that(
    is.character(path),
    msg = "`path` must be a character vector"
  )
  data <- store_read(store)
  runs <- data$runs
  runs$project_file <- path_key(runs$project_path)
  runs$key <- model_tool_key(runs$project_file, runs$tool)
  latest <- latest_by(runs, runs$key, runs$submitted_at)

  files <- data$files[data$files$run_id %in% latest$run_id, , drop = FALSE]
  files$key <- path_key(files$path)
  files$project_file <- latest$project_file[match(files$run_id, latest$run_id)]
  files$tool <- run_tool(latest$tool[match(files$run_id, latest$run_id)])
  known <- data$files
  known$key <- path_key(known$path)
  known$submitted_at <- runs$submitted_at[match(known$run_id, runs$run_id)]

  targets <- lapply(status_path_key(path), function(p) {
    status_targets(p, files, known, runs)
  })
  targets <- do.call(rbind, c(
    list(data.frame(
      path = character(),
      project_file = character(),
      tool = character(),
      note = character()
    )),
    targets
  ))
  targets <- targets[
    !duplicated(targets[c("path", "project_file", "tool")]), ,
    drop = FALSE
  ]

  idx <- match(model_tool_key(targets$project_file, targets$tool), latest$key)
  idx[is.na(targets$project_file)] <- NA_integer_
  root <- path_key(fs::path_abs(store_root_dir(store)))
  sha_cache <- new.env(parent = emptyenv())
  judged <- lapply(seq_len(nrow(targets)), function(i) {
    if (is.na(targets$project_file[[i]])) {
      note <- targets$note[[i]]
      return(list(conditions = "untracked", details = note[!is.na(note)]))
    }
    if (is.na(idx[[i]])) {
      return(judge_unrun(targets$project_file[[i]], root, known, runs))
    }
    run <- latest[idx[[i]], , drop = FALSE]
    judge_run(run, files[files$run_id == run$run_id, , drop = FALSE], root, sha_cache)
  })
  conditions <- lapply(judged, `[[`, "conditions")
  details <- vapply(judged, function(j) {
    if (length(j$details) == 0L) NA_character_ else paste(j$details, collapse = "; ")
  }, character(1))

  condition <- vapply(conditions, `[[`, character(1), 1L)
  run_dir <- latest$run_dir[idx]
  archived <- !is.na(run_dir) & file.exists(file.path(run_dir, "archive.json"))
  archived[condition == "untracked"] <- NA

  label_columns(data.frame(
    path = targets$path,
    project_file = targets$project_file,
    tool = targets$tool,
    run_id = latest$run_id[idx],
    condition = condition,
    other_conditions = vapply(conditions, function(x) {
      if (length(x) < 2L) NA_character_ else paste(x[-1], collapse = ", ")
    }, character(1)),
    details = details,
    archived = archived,
    submitted_at = latest$submitted_at[idx],
    completed_at = latest$completed_at[idx],
    stringsAsFactors = FALSE,
    row.names = NULL
  ), overrides = c(path = "Path given"))
}

# path_key() of a user-given path: absolute against the working directory,
# with `.` and `..` removed even when the file does not exist.
status_path_key <- function(path) {
  path_key(as.character(fs::path_norm(fs::path_abs(path))))
}

# Rows (path, project_file, tool, note) one path covers. `files` holds the
# file records of each model and tool's latest run with `key`, `project_file`
# and `tool`; `known` holds every file record in the store with `key` and its
# run's `submitted_at`; `runs` holds every run with `project_path` and `tool`.
# A directory or project file covers every row of each model (see
# model_rows()); a recorded file covers each model and tool whose latest run
# recorded it. An untracked path that older runs recorded gets a note naming
# the most recent of them.
status_targets <- function(p, files, known, runs) {
  ext <- c("mlxtran", "pkx", "smlx")
  rows <- function(models, note = NA_character_) {
    data.frame(
      path = rep(p, nrow(models)),
      project_file = models$project_file,
      tool = models$tool,
      note = rep(note, nrow(models)),
      stringsAsFactors = FALSE
    )
  }
  if (dir.exists(p)) {
    return(rows(model_rows(find_project_files(p, ext), runs)))
  }
  if (!file.exists(p) && !p %in% known$key) {
    stop("Path not found: ", p, call. = FALSE)
  }
  if (grepl(paste0("\\.", ext, "$", collapse = "|"), p, ignore.case = TRUE)) {
    return(rows(model_rows(p, runs)))
  }
  hits <- files$io_type %in% c("input", "output") & files$key == p
  models <- unique(files[hits, c("project_file", "tool"), drop = FALSE])
  models <- models[
    order(models$project_file, !is.na(models$tool), models$tool), ,
    drop = FALSE
  ]
  if (nrow(models) == 0L) {
    older <- known[known$key == p, , drop = FALSE]
    note <- if (nrow(older) > 0L) {
      newest <- older$run_id[order(older$submitted_at, decreasing = TRUE)][[1]]
      paste0("recorded only by an older run (", newest, ")")
    } else {
      NA_character_
    }
    untracked <- data.frame(
      project_file = NA_character_,
      tool = NA_character_,
      stringsAsFactors = FALSE
    )
    return(rows(untracked, note))
  }
  rows(models)
}

# Conditions and detail notes for a model with no recorded run of its own.
# Results in its output folder that some run recorded as outputs (e.g. a copy
# of a project file sharing the export path) make it "never_run" with a note
# naming that run; results no run recorded make it "untracked_results". A
# project file that cannot be parsed, or an unknown extension, counts as
# having no results. `known` holds every file record in the store with `key`
# and `submitted_at`; `runs` has `run_id` and `project_file`.
judge_unrun <- function(project_file, root, known, runs) {
  found <- tryCatch(
    {
      handler <- suppressMessages(get_file_handler(fs::path_ext(project_file)))
      dir <- handler$get_output_dir(project_file)
      list(dir = dir, files = path_key(handler$result_files(dir)))
    },
    error = function(e) NULL,
    warning = function(w) NULL
  )
  if (is.null(found) || length(found$files) == 0L) {
    return(list(conditions = "never_run", details = character()))
  }
  out_dir <- rel_to(path_key(found$dir), root)
  recorded <- known[known$io_type == "output" & known$key %in% found$files, ,
    drop = FALSE]
  if (all(found$files %in% recorded$key)) {
    run_id <- recorded$run_id[order(recorded$submitted_at, decreasing = TRUE)][[1]]
    owner <- runs$project_file[match(run_id, runs$run_id)]
    return(list(
      conditions = "never_run",
      details = paste0(
        "output folder ", out_dir, " holds results of ",
        rel_to(owner, root), " (run ", run_id, ")"
      )
    ))
  }
  list(
    conditions = "untracked_results",
    details = paste0("results in ", out_dir, " not produced by a recorded run")
  )
}

# Conditions (most serious first) and detail notes for one latest run, from
# its file records compared with disk.
judge_run <- function(run, files, root, sha_cache) {
  inputs <- files[files$io_type %in% c("project", "input") & !files$builtin, , drop = FALSE]
  outputs <- files[files$io_type == "output", , drop = FALSE]
  input_change <- disk_change(inputs$key, inputs$sha256, sha_cache)
  output_change <- disk_change(outputs$key, outputs$sha256, sha_cache)
  flagged <- is.na(output_change) &
    is_late_flagged(outputs$key, rep(run$late_flags, nrow(outputs)))

  state <- run$state
  conditions <- c(
    failed = state %in% c("submit_failed", "no_results"),
    unfinished = state %in% c("unrecorded", "completion_crashed"),
    inputs_changed = any(!is.na(input_change)),
    output_edited = any(!is.na(output_change)),
    output_suspect = any(flagged)
  )
  conditions <- names(conditions)[conditions]
  state_note <- c(
    submit_failed = "submit failed",
    no_results = "no results",
    unrecorded = "completion not recorded",
    completion_crashed = "completion crashed"
  )[state]
  stderr_note <- if (state == "no_results") {
    job_stderr_note(run$project_file, run$job_id, root)
  } else {
    NA_character_
  }
  details <- c(
    unname(state_note[!is.na(state_note)]),
    stderr_note[!is.na(stderr_note)],
    paste(rel_to(inputs$key, root), input_change)[!is.na(input_change)],
    paste(rel_to(outputs$key, root), output_change)[!is.na(output_change)],
    paste(rel_to(outputs$key, root), "flagged late")[flagged]
  )
  if (length(conditions) == 0L && state == "recorded_late") {
    conditions <- "clean_late"
    details <- "recorded late"
  }
  if (length(conditions) == 0L) {
    conditions <- "clean"
  }
  list(conditions = conditions, details = details)
}

# "missing", "modified" or NA (unchanged) for each recorded file. Content is
# compared only when both hashes are known. Each path is hashed at most once
# per `sha_cache`.
disk_change <- function(keys, recorded_sha256, sha_cache) {
  current <- vapply(keys, function(k) {
    if (is.null(sha_cache[[k]])) {
      sha_cache[[k]] <- calculate_sha256(k)
    }
    sha_cache[[k]]
  }, character(1), USE.NAMES = FALSE)
  dplyr::case_when(
    is.na(current) ~ "missing",
    !is.na(recorded_sha256) & current != recorded_sha256 ~ "modified",
    TRUE ~ NA_character_
  )
}

# The last line of a grid job's stderr file that is neither blank nor a
# warning (such as bash's "setlocale" warning), with runs of spaces collapsed,
# as "job stderr (<file>): <line>". The grid writes the file next to the
# project file as `<project file>.e<job_id>`. NA when the run has no job ID,
# the file does not exist, or no line is left.
job_stderr_note <- function(project_file, job_id, root) {
  if (is.na(job_id)) {
    return(NA_character_)
  }
  path <- paste0(project_file, ".e", job_id)
  if (!file.exists(path)) {
    return(NA_character_)
  }
  lines <- trimws(gsub("\\s+", " ", readLines(path, warn = FALSE), useBytes = TRUE))
  keep <- nzchar(lines) &
    !grepl("(^|: )warning:", lines, ignore.case = TRUE, useBytes = TRUE)
  lines <- lines[keep]
  if (length(lines) == 0L) {
    return(NA_character_)
  }
  paste0("job stderr (", rel_to(path, root), "): ", lines[[length(lines)]])
}

# Paths relative to `root` where they are inside it, otherwise unchanged.
rel_to <- function(paths, root) {
  inside <- fs::path_has_parent(paths, root)
  paths[inside] <- as.character(fs::path_rel(paths[inside], root))
  paths
}
