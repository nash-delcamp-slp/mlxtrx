# Records what a finished run produced into a completion folder of the run:
# outputs.json, summary.json (when the handler's result files parse) and,
# last, done.json. done.json holds the software version stated in the
# outputs' summary.txt header, when one is found. Outputs are read from the
# output directory saved in run.json at launch (see run_output_files()). Only
# result files that are recorded outputs and are not flagged are parsed; for
# a Monolix tool run (`settings$tool`, see run_tool()) that is the tool's
# results file.
# Returns "recorded", or "claimed_elsewhere" when another process holds the
# completion claim (nothing is written then). `late` marks a recording made
# by someone other than the launching session; a retry is always late. A late
# recording flags outputs written more than `late_tolerance` seconds after
# the median output mtime, or for a tool run after its results file.
# `until` is the submission time of a later run that may write the same
# files (see next_submission()): outputs written at or after it may be that
# run's, so they are flagged.
record_completion <- function(
  run_dir,
  store,
  late = FALSE,
  retry = FALSE,
  late_tolerance = 300,
  until = NULL
) {
  late <- isTRUE(late) || isTRUE(retry)
  root <- store_root_dir(store)
  run <- jsonlite::read_json(
    file.path(run_dir, "run.json"),
    simplifyVector = FALSE
  )
  project_path <- path_from_record(run$project, root)
  submitted_at <- as.POSIXct(
    run$submitted_at,
    format = "%Y-%m-%dT%H:%M:%OSZ",
    tz = "UTC"
  )
  if (length(submitted_at) != 1L || is.na(submitted_at)) {
    stop("run.json has no valid submitted_at", call. = FALSE)
  }
  if (is.null(run$output_dir$path)) {
    stop("run.json has no output_dir", call. = FALSE)
  }
  handler <- get_file_handler(tools::file_ext(project_path))
  output_dir <- path_from_record(run$output_dir, root)
  tool <- run_tool(run$settings$tool)

  # Everything above can fail on a malformed run.json; the claim comes after
  # it so such a failure leaves no completion folder.
  completion_dir <- claim_completion(run_dir, retry = retry)
  if (is.null(completion_dir)) {
    message("Completion of ", basename(run_dir), " is already being recorded.")
    return("claimed_elsewhere")
  }

  files <- run_output_files(output_dir, tool)
  listed_mtimes <- file.info(files)$mtime
  files <- files[!is.na(listed_mtimes) & listed_mtimes >= submitted_at]
  outputs <- lapply(files, file_record, root = root)
  store_write_json(outputs, file.path(completion_dir, "outputs.json"))
  mtimes <- as.POSIXct(
    vapply(outputs, function(rec) rec$mtime, character(1)),
    format = "%Y-%m-%dT%H:%M:%OSZ",
    tz = "UTC"
  )

  flagged <- character()
  if (late) {
    # A tool run writes its sub-runs over minutes to hours and its results
    # file last, so its outputs are judged against that file's mtime.
    reference <- NULL
    if (!is.na(tool)) {
      results <- handler$result_files(output_dir, files, tool = tool)
      if (length(results) > 0L) {
        reference <- max(mtimes[files %in% results])
      }
    }
    flagged <- late_output_files(files, mtimes, late_tolerance, reference)
  }
  if (!is.null(until)) {
    flagged <- union(flagged, files[mtimes >= until])
  }

  result_files <- handler$result_files(
    output_dir,
    setdiff(files, flagged),
    tool = tool
  )
  if (length(result_files) > 0L) {
    parsed <- handler$parse_results(result_files, tool = tool)
    if (!is.null(parsed)) {
      parsed$summary_extracted_at <- format_utc(Sys.time())
      store_write_json(parsed, file.path(completion_dir, "summary.json"))
    }
  }

  recorded_at <- Sys.time()
  info <- Sys.info()
  done <- list(
    completed_at = format_utc(if (length(mtimes) > 0) max(mtimes) else recorded_at),
    recorded_at = format_utc(recorded_at),
    recorded_by = paste0(info[["user"]], "@", info[["nodename"]]),
    recorded_late = late,
    late_flags = lapply(flagged, path_to_record, root = root)
  )
  done$software_version <- output_software_version(setdiff(files, flagged))
  store_write_json(done, file.path(completion_dir, "done.json"))
  "recorded"
}

# Files under `output_dir` that a run with `tool` may have written: for a
# Monolix tool run, the files of its tool folder (`Assessment/`,
# `Bootstrap/` or `ModelBuilding/`); otherwise every file outside the tool
# folders, so an estimation run does not take a tool run's files.
run_output_files <- function(output_dir, tool = NULL) {
  folder <- if (is.null(tool)) NA_character_ else tool_folder(tool)
  rel <- list.files(
    output_dir,
    recursive = TRUE,
    all.files = TRUE,
    no.. = TRUE
  )
  in_folder <- grepl("/", rel, fixed = TRUE)
  top <- sub("/.*", "", rel)
  keep <- if (is.na(folder)) {
    !(in_folder & top %in% monolix_tools()$folder)
  } else {
    in_folder & top == folder
  }
  file.path(output_dir, rel[keep])
}

# Outputs written more than `tolerance` seconds after `reference`, by default
# the median output mtime.
late_output_files <- function(files, mtimes, tolerance, reference = NULL) {
  if (length(files) == 0L) {
    return(character())
  }
  reference <- reference %||% stats::median(mtimes)
  files[as.numeric(difftime(mtimes, reference, units = "secs")) > tolerance]
}

# The MonolixSuite version stated in the header of the first summary.txt
# among `files` that has one ("Monolix version : 2024R1", "PKanalix version :
# 2024R1"), or NULL when none does.
output_software_version <- function(files) {
  summaries <- sort(files[basename(files) == "summary.txt"])
  for (path in summaries) {
    lines <- tryCatch(
      readLines(path, n = 20L, warn = FALSE),
      error = function(e) character()
    )
    version <- stats::na.omit(stringr::str_extract(
      lines,
      "\\b(?:Monolix|PKanalix|Simulx) version\\s*:\\s*(\\d{4}R\\d+)",
      group = 1
    ))
    if (length(version) > 0L) {
      return(version[[1]])
    }
  }
  NULL
}
