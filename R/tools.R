# Monolix 2024R1 tools that `mono(tool = )` can launch, the folder each writes
# next to the project, and the file that marks its results as complete.
#' @noRd
monolix_tools <- function() {
  data.frame(
    tool = c("assessment", "bootstrap", "modelBuilding"),
    folder = c("Assessment", "Bootstrap", "ModelBuilding"),
    results_file = c(
      "Assessment/assessment.txt",
      "Bootstrap/populationSummary.txt",
      "ModelBuilding/modelBuilding.txt"
    ),
    stringsAsFactors = FALSE
  )
}

# Results folder of each tool; `NA` for an `NA` tool.
#' @noRd
tool_folder <- function(tool) {
  tools <- monolix_tools()
  tools$folder[match(tool, tools$tool)]
}

# Stops unless `tool` is `NULL` or holds only tools Monolix 2024R1 accepts,
# each on a Monolix project in `path`.
#' @noRd
validate_tool <- function(tool, path) {
  if (is.null(tool)) {
    return(invisible(TRUE))
  }
  if (anyNA(tool)) {
    stop("`tool` must not be NA.", call. = FALSE)
  }
  if ("convergenceAssessment" %in% tool) {
    stop(
      "`tool = \"convergenceAssessment\"` is not accepted by Monolix 2024R1; ",
      "use `tool = \"assessment\"` for convergence assessment.",
      call. = FALSE
    )
  }
  if ("monolix" %in% tool) {
    stop(
      "`tool = \"monolix\"` is not accepted by Monolix 2024R1; ",
      "leave `tool` as NULL to run the project's tasks.",
      call. = FALSE
    )
  }
  bad <- setdiff(tool, monolix_tools()$tool)
  if (length(bad) > 0L) {
    stop(
      "`tool` must be NULL, \"assessment\", \"bootstrap\" or ",
      "\"modelBuilding\", not \"", bad[1L], "\".",
      call. = FALSE
    )
  }
  not_monolix <- !grepl("\\.mlxtran$", path, ignore.case = TRUE)
  if (any(not_monolix)) {
    stop(
      "`tool` applies only to Monolix projects (.mlxtran): ",
      path[not_monolix][1L],
      call. = FALSE
    )
  }
  invisible(TRUE)
}

# The tool a recorded run launched: its recorded `tool` when that is one of
# monolix_tools(), otherwise `NA`. Monolix 2024R1 aborts on any other tool, so
# a run recorded with one counts as an estimation run.
#' @noRd
run_tool <- function(tool) {
  if (is.null(tool)) {
    return(NA_character_)
  }
  tools <- monolix_tools()$tool
  tools[match(tool, tools)]
}

# Identifies a model and tool together; an `NA` tool is an estimation run, and
# so is a tool that run_tool() does not keep.
#' @noRd
model_tool_key <- function(project_file, tool) {
  tool <- run_tool(tool)
  paste(project_file, ifelse(is.na(tool), "", tool), sep = "\u001f")
}

# Rows (project_file, tool) of the models in `project_files`: an estimation
# row (`tool = NA`) for each, plus one row per tool (see run_tool()) among
# `runs` (with `project_path` and `tool`) of that project file. Ordered by
# project file, then the estimation row, then tool alphabetically.
#' @noRd
model_rows <- function(project_files, runs) {
  project_files <- unique(project_files)
  keys <- path_key(runs$project_path)
  run_tools <- run_tool(runs$tool)
  tools <- lapply(project_files, function(pf) {
    hit <- !is.na(keys) & keys == pf & !is.na(run_tools)
    c(NA_character_, sort(unique(run_tools[hit])))
  })
  rows <- data.frame(
    project_file = rep(project_files, lengths(tools)),
    tool = as.character(unlist(tools)),
    stringsAsFactors = FALSE
  )
  ord <- order(rows$project_file, !is.na(rows$tool), rows$tool)
  rows <- rows[ord, , drop = FALSE]
  row.names(rows) <- NULL
  rows
}

# TRUE for the projects Monolix writes for each run of the assessment and
# model-building tools (`Assessment/Assessment_<n>/Assessment_<n>.mlxtran`).
#' @noRd
is_tool_subrun_project <- function(path) {
  grepl(
    "(^|/)(Assessment|ModelBuilding)/\\2_[0-9]+/\\2_[0-9]+\\.mlxtran$",
    gsub("\\", "/", path, fixed = TRUE),
    ignore.case = TRUE
  )
}

# Summary of a tool's results in `tool_dir` (the tool's results folder):
# `list(summary_stats = list(tool, n_runs, ofv, bicc))`, or `NULL` when the
# results file is missing or unreadable. `ofv` and `bicc` are those of the
# model with the lowest finite BICc for `modelBuilding` and `NA` otherwise.
#' @noRd
parse_tool_results <- function(tool, tool_dir) {
  tools <- monolix_tools()
  results_file <- file.path(
    tool_dir,
    basename(tools$results_file[match(tool, tools$tool)])
  )
  if (!file.exists(results_file)) {
    return(NULL)
  }
  stats <- list(tool = tool, n_runs = NA_integer_, ofv = NA_real_, bicc = NA_real_)
  parsed <- tryCatch(
    switch(
      tool,
      assessment = list(n_runs = count_header_runs(results_file, "^Run_[0-9]+$")),
      bootstrap = list(n_runs = count_header_runs(
        file.path(tool_dir, "populationEstimates.txt"),
        "^Run[0-9]+$"
      )),
      modelBuilding = parse_model_building(results_file)
    ),
    error = function(e) NULL,
    warning = function(w) NULL
  )
  if (is.null(parsed)) {
    return(NULL)
  }
  stats[names(parsed)] <- parsed
  list(summary_stats = stats)
}

# Number of columns of the CSV header of `path` matching `pattern`; `NA` when
# the file does not exist.
#' @noRd
count_header_runs <- function(path, pattern) {
  if (!file.exists(path)) {
    return(NA_integer_)
  }
  header <- strsplit(readLines(path, n = 1L, warn = FALSE), ",", fixed = TRUE)[[1]]
  sum(grepl(pattern, trimws(header)))
}

# Number of models in a `modelBuilding.txt` and the -2LL and BICc of the one
# with the lowest finite BICc; both `NA` when no model has a finite BICc
# (Monolix writes `nan` when it cannot compute the likelihood, e.g. for some
# categorical and time-to-event models).
#' @noRd
parse_model_building <- function(path) {
  lines <- readLines(path, warn = FALSE)
  starts <- grep("^Model [0-9]+\\s*$", lines)
  if (length(starts) == 0L) {
    stop("no models found", call. = FALSE)
  }
  ends <- c(starts[-1L] - 1L, length(lines))
  value <- function(block, label) {
    line <- grep(paste0("^", label, "\\s*:"), block, value = TRUE)[1L]
    as.numeric(trimws(sub("^[^:]*:", "", line)))
  }
  blocks <- Map(function(s, e) lines[s:e], starts, ends)
  ofv <- vapply(blocks, value, numeric(1), label = "-2 \\* LL")
  bicc <- vapply(blocks, value, numeric(1), label = "BICc")
  bicc[!is.finite(bicc)] <- NA_real_
  best <- which.min(bicc)
  if (length(best) == 0L) {
    return(list(n_runs = length(starts), ofv = NA_real_, bicc = NA_real_))
  }
  ofv_best <- ofv[[best]]
  list(
    n_runs = length(starts),
    ofv = if (is.finite(ofv_best)) ofv_best else NA_real_,
    bicc = bicc[[best]]
  )
}
