# A root holding a copy of the theoph fixture and one run whose run.json
# points at it. `submitted_at` is one hour before now.
local_theoph_run <- function(.env = parent.frame()) {
  root <- withr::local_tempdir(.local_envir = .env)
  file.copy(
    test_path("fixtures", "theoph"),
    root,
    recursive = TRUE
  )
  project <- file.path(root, "theoph", "theoph.mlxtran")
  out_dir <- file.path(root, "theoph", "theoph")
  submitted <- Sys.time() - 3600
  # Fixture files predate the run; make the summary a fresh output.
  Sys.setFileTime(file.path(out_dir, "summary.txt"), Sys.time() - 1800)
  run <- fake_run_json(
    "r1",
    project = file_record(project, root),
    output_dir = path_to_record(out_dir, root),
    submitted_at = format_utc(submitted)
  )
  s <- local_store_with_runs(
    list(list(id = "r1", run = run)),
    root = root,
    .env = .env
  )
  c(s, list(out_dir = out_dir, run_dir = s$run_dirs[["r1"]]))
}

run_state <- function(s) {
  store_read(s$store)$runs
}

test_that("records outputs, summary and done", {
  s <- local_theoph_run()
  expect_equal(record_completion(s$run_dir, s$store), "recorded")
  res <- store_read(s$store)
  expect_equal(res$runs$state, "recorded")
  outs <- res$files[res$files$io_type == "output", ]
  expect_equal(nrow(outs), 1L)
  expect_equal(outs$name, "summary.txt")
  expect_equal(
    outs$sha256,
    calculate_sha256(file.path(s$out_dir, "summary.txt"))
  )
  expect_equal(res$summary$n_individuals, 12L)
  expect_equal(res$summary$n_doses, 12L)
  expect_equal(res$observations$n_observations[res$observations$obs_type == "CONC"], 132L)
  done <- jsonlite::read_json(file.path(s$run_dir, "completion", "done.json"))
  expect_false(done$recorded_late)
  expect_length(done$late_flags, 0L)
  expect_match(done$recorded_by, "@")
})

test_that("outputs older than submitted_at are not recorded", {
  s <- local_theoph_run()
  old <- file.path(s$out_dir, "old.txt")
  writeLines("x", old)
  Sys.setFileTime(old, Sys.time() - 7200)
  record_completion(s$run_dir, s$store)
  res <- store_read(s$store)
  outs <- res$files[res$files$io_type == "output", ]
  expect_equal(outs$name, "summary.txt")
})

test_that("a second call backs off and changes nothing", {
  s <- local_theoph_run()
  record_completion(s$run_dir, s$store)
  snap <- function() {
    f <- list.files(s$run_dir, recursive = TRUE, full.names = TRUE)
    file.info(f)$mtime
  }
  before <- snap()
  expect_message(
    res <- record_completion(s$run_dir, s$store),
    "already"
  )
  expect_equal(res, "claimed_elsewhere")
  expect_equal(snap(), before)
})

test_that("late recordings flag outputs written long after the summary", {
  s <- local_theoph_run()
  extra <- file.path(s$out_dir, "extra.txt")
  writeLines("x", extra)
  Sys.setFileTime(extra, Sys.time() + 1800)
  record_completion(s$run_dir, s$store, late = TRUE)
  res <- store_read(s$store)
  expect_equal(res$runs$state, "recorded_late")
  flags <- res$runs$late_flags[[1]]
  expect_equal(basename(flags), "extra.txt")
  expect_length(flags, 1L)
})

test_that("retry records into completion-2 and is always late", {
  s <- local_theoph_run()
  dir.create(file.path(s$run_dir, "completion"))
  expect_equal(record_completion(s$run_dir, s$store, retry = TRUE), "recorded")
  expect_true(file.exists(file.path(s$run_dir, "completion-2", "done.json")))
  expect_equal(run_state(s)$state, "recorded_late")
})

test_that("a summary.txt older than submitted_at is not parsed or recorded", {
  s <- local_theoph_run()
  Sys.setFileTime(file.path(s$out_dir, "summary.txt"), Sys.time() - 7200)
  expect_equal(record_completion(s$run_dir, s$store), "recorded")
  expect_false(file.exists(file.path(s$run_dir, "completion", "summary.json")))
  expect_true(file.exists(file.path(s$run_dir, "completion", "done.json")))
  res <- store_read(s$store)
  expect_equal(nrow(res$summary), 0L)
})

test_that("an edited summary.txt is flagged against the median mtime", {
  s <- local_theoph_run()
  t0 <- Sys.time() - 1800
  for (nm in c("a.txt", "b.txt", "c.txt")) {
    f <- file.path(s$out_dir, nm)
    writeLines("x", f)
    Sys.setFileTime(f, t0)
  }
  Sys.setFileTime(file.path(s$out_dir, "summary.txt"), t0 + 3600)
  record_completion(s$run_dir, s$store, late = TRUE)
  flags <- store_read(s$store)$runs$late_flags[[1]]
  expect_equal(basename(flags), "summary.txt")
})

test_that("a malformed submitted_at errors before the completion is claimed", {
  s <- local_theoph_run()
  run <- jsonlite::read_json(file.path(s$run_dir, "run.json"))
  run$submitted_at <- "yesterday"
  unlink(file.path(s$run_dir, "run.json"))
  store_write_json(run, file.path(s$run_dir, "run.json"))
  expect_error(record_completion(s$run_dir, s$store), "submitted_at")
  expect_length(list.files(s$run_dir, pattern = "^completion"), 0L)
})

test_that("outputs are read from the output dir saved at launch", {
  s <- local_theoph_run()
  # The project's export path changed after launch; a fresh file there is not
  # this run's.
  project <- file.path(s$root, "theoph", "theoph.mlxtran")
  lines <- readLines(project)
  writeLines(sub("exportpath = 'theoph'", "exportpath = 'other'", lines), project)
  other <- file.path(s$root, "theoph", "other")
  dir.create(other)
  writeLines("x", file.path(other, "new.txt"))
  expect_equal(record_completion(s$run_dir, s$store), "recorded")
  res <- store_read(s$store)
  expect_equal(res$files$name[res$files$io_type == "output"], "summary.txt")
  expect_equal(res$summary$n_individuals, 12L)
})

test_that("a run.json without output_dir errors before the completion is claimed", {
  s <- local_theoph_run()
  run <- jsonlite::read_json(file.path(s$run_dir, "run.json"))
  run$output_dir <- NULL
  unlink(file.path(s$run_dir, "run.json"))
  store_write_json(run, file.path(s$run_dir, "run.json"))
  expect_error(record_completion(s$run_dir, s$store), "output_dir")
  expect_length(list.files(s$run_dir, pattern = "^completion"), 0L)
})

# Prepends a MonolixSuite-style version header to `path`, keeping its mtime.
add_version_header <- function(path, tool, version) {
  mtime <- file.mtime(path)
  writeLines(
    c(
      "********************************************************************************",
      sprintf("*                        %s version : %s                              *", tool, version),
      "********************************************************************************",
      readLines(path)
    ),
    path
  )
  Sys.setFileTime(path, mtime)
}

test_that("the software version is read from the summary.txt header", {
  s <- local_theoph_run()
  add_version_header(file.path(s$out_dir, "summary.txt"), "Monolix", "2024R2")
  record_completion(s$run_dir, s$store)
  done <- jsonlite::read_json(file.path(s$run_dir, "completion", "done.json"))
  expect_equal(done$software_version, "2024R2")
  expect_equal(store_read(s$store)$runs$software_version, "2024R2")
})

test_that("without a version in the outputs, the launch version is kept", {
  s <- local_theoph_run()
  record_completion(s$run_dir, s$store)
  done <- jsonlite::read_json(file.path(s$run_dir, "completion", "done.json"))
  expect_null(done$software_version)
  expect_equal(store_read(s$store)$runs$software_version, "2024R1")
})

test_that("a flagged summary.txt is not used for the version", {
  s <- local_theoph_run()
  add_version_header(file.path(s$out_dir, "summary.txt"), "Monolix", "2024R2")
  run <- jsonlite::read_json(file.path(s$run_dir, "run.json"))
  until <- as.POSIXct(run$submitted_at, format = "%Y-%m-%dT%H:%M:%OSZ", tz = "UTC")
  record_completion(s$run_dir, s$store, until = until)
  done <- jsonlite::read_json(file.path(s$run_dir, "completion", "done.json"))
  expect_null(done$software_version)
})

# A root holding a copy of the synthetic Simulx fixture and one run whose
# run.json points at it, submitted one hour ago.
local_smlx_run <- function(.env = parent.frame()) {
  root <- withr::local_tempdir(.local_envir = .env)
  file.copy(test_path("fixtures", "smlx"), root, recursive = TRUE)
  project <- file.path(root, "smlx", "project.smlx")
  out_dir <- file.path(root, "smlx", "sim")
  Sys.setFileTime(
    list.files(file.path(root, "smlx"), recursive = TRUE, full.names = TRUE),
    Sys.time() - 7200
  )
  run <- fake_run_json(
    "r1",
    project = file_record(project, root),
    output_dir = path_to_record(out_dir, root),
    submitted_at = format_utc(Sys.time() - 3600),
    cmd = "sim24"
  )
  s <- local_store_with_runs(
    list(list(id = "r1", run = run)),
    root = root,
    .env = .env
  )
  c(s, list(out_dir = out_dir, run_dir = s$run_dirs[["r1"]]))
}

test_that("a Simulx run with simulation files is recorded with its tasks", {
  s <- local_smlx_run()
  dir.create(file.path(s$out_dir, "Simulation"))
  writeLines("x", file.path(s$out_dir, "Simulation", "simulatedData.txt"))
  Sys.setFileTime(file.path(s$out_dir, "Simulation", "simulatedData.txt"), Sys.time() - 1800)
  record_completion(s$run_dir, s$store)
  res <- store_read(s$store)
  expect_equal(res$runs$state, "recorded")
  expect_equal(res$summary$tasks, "simulation")
})

test_that("a Simulx run that wrote no simulation files is no_results", {
  s <- local_smlx_run()
  record_completion(s$run_dir, s$store)
  expect_equal(store_read(s$store)$runs$state, "no_results")
})

# Sets `settings$tool` in the run.json of `s` (see local_theoph_run()).
set_run_tool <- function(s, tool) {
  path <- file.path(s$run_dir, "run.json")
  run <- jsonlite::read_json(path)
  run$settings$tool <- tool
  unlink(path)
  store_write_json(run, path)
}

test_that("a tool run records only the files of its tool folder", {
  s <- local_theoph_run()
  set_run_tool(s, "assessment")
  file.copy(test_path("fixtures", "tools", "Assessment"), s$out_dir, recursive = TRUE)
  dir.create(file.path(s$out_dir, ".Internals"))
  file.create(file.path(s$out_dir, ".Internals", "state.dat"))
  expect_equal(record_completion(s$run_dir, s$store), "recorded")
  res <- store_read(s$store)
  outs <- res$files$path[res$files$io_type == "output"]
  expect_true(all(startsWith(outs, file.path(s$out_dir, "Assessment", ""))))
  expect_true(
    file.path(s$out_dir, "Assessment", "assessment.txt") %in% outs
  )
  expect_equal(res$runs$state, "recorded")
  done <- jsonlite::read_json(file.path(s$run_dir, "completion", "done.json"))
  expect_equal(done$software_version, "2024R1")
  summary <- jsonlite::read_json(file.path(s$run_dir, "completion", "summary.json"))
  expect_equal(summary$summary_stats$tool, "assessment")
  expect_equal(summary$summary_stats$n_runs, 2L)
})

test_that("a tool run without its results file is no_results", {
  s <- local_theoph_run()
  set_run_tool(s, "bootstrap")
  dir.create(file.path(s$out_dir, ".Internals"))
  file.create(file.path(s$out_dir, ".Internals", "state.dat"))
  record_completion(s$run_dir, s$store)
  expect_equal(store_read(s$store)$runs$state, "no_results")
  expect_false(file.exists(file.path(s$run_dir, "completion", "summary.json")))
})

test_that("an estimation run's outputs leave out the tool folders", {
  s <- local_theoph_run()
  for (folder in c("Assessment", "Bootstrap", "ModelBuilding")) {
    dir.create(file.path(s$out_dir, folder))
    writeLines("x", file.path(s$out_dir, folder, "x.txt"))
  }
  writeLines("x", file.path(s$out_dir, "Bootstrap.txt"))
  record_completion(s$run_dir, s$store)
  res <- store_read(s$store)
  outs <- res$files$name[res$files$io_type == "output"]
  expect_setequal(outs, c("summary.txt", "Bootstrap.txt"))
})

# A bootstrap run whose Bootstrap/ files span more than the late tolerance,
# populationSummary.txt (its results file) written last.
local_bootstrap_run <- function(.env = parent.frame()) {
  s <- local_theoph_run(.env = .env)
  set_run_tool(s, "bootstrap")
  file.copy(test_path("fixtures", "tools", "Bootstrap"), s$out_dir, recursive = TRUE)
  boot <- file.path(s$out_dir, "Bootstrap")
  Sys.setFileTime(file.path(boot, "populationEstimates.txt"), Sys.time() - 3000)
  Sys.setFileTime(file.path(boot, "populationSummary.txt"), Sys.time() - 1000)
  c(s, list(boot = boot))
}

test_that("a late tool run is judged against its results file, not the median", {
  s <- local_bootstrap_run()
  record_completion(s$run_dir, s$store, late = TRUE)
  done <- jsonlite::read_json(file.path(s$run_dir, "completion", "done.json"))
  expect_length(done$late_flags, 0L)
  expect_equal(store_read(s$store)$runs$state, "recorded_late")
  expect_true(file.exists(file.path(s$run_dir, "completion", "summary.json")))
})

test_that("a late tool run flags files written long after its results file", {
  s <- local_bootstrap_run()
  writeLines("x", file.path(s$boot, "extra.txt"))
  Sys.setFileTime(file.path(s$boot, "extra.txt"), Sys.time() - 500)
  record_completion(s$run_dir, s$store, late = TRUE)
  done <- jsonlite::read_json(file.path(s$run_dir, "completion", "done.json"))
  flagged <- vapply(done$late_flags, function(x) x$path, character(1))
  expect_equal(flagged, "theoph/theoph/Bootstrap/extra.txt")
  expect_true(file.exists(file.path(s$run_dir, "completion", "summary.json")))
})

test_that("a run with a tool Monolix rejects is recorded as an estimation run", {
  s <- local_theoph_run()
  set_run_tool(s, "convergenceAssessment")
  expect_equal(record_completion(s$run_dir, s$store), "recorded")
  res <- store_read(s$store)
  expect_equal(res$runs$state, "recorded")
  expect_equal(res$runs$tool, "convergenceAssessment")
  expect_true(
    file.path(s$out_dir, "summary.txt") %in% res$files$path[res$files$io_type == "output"]
  )
  expect_true(file.exists(file.path(s$run_dir, "completion", "summary.json")))
})
