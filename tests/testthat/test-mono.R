test_that("mono() records launch and completion of each job", {
  skip_on_os("windows")
  e <- local_mono_env()
  suppressMessages(
    ids <- mono(e$paths, store = e$store, require_charts_data = FALSE)
  )
  expect_type(ids, "character")
  expect_length(ids, 2L)
  for (i in seq_along(ids)) {
    run <- read_run_json(e$store, ids[i])
    expect_equal(run$schema, 1L)
    expect_equal(run$run_id, ids[i])
    expect_equal(run$launcher, "cli")
    expect_equal(run$cmd, "mono24")
    expect_equal(run$job_id, i)
    expect_equal(run$software_version, "2024R1")
    expect_true(run$submission$ok)
    expect_equal(unlist(run$submission$output), paste("Submitted batch job", i))
    expect_equal(run$user, Sys.info()[["user"]])
    expect_equal(run$host, Sys.info()[["nodename"]])
    expect_equal(run$mlxtrx_version, as.character(utils::packageVersion("mlxtrx")))
    expect_equal(
      run$project$path,
      file.path(c("a", "b")[i], "theoph", "theoph.mlxtran")
    )
    expect_equal(run$project$sha256, calculate_sha256(e$paths[i]))
    roles <- vapply(run$inputs, function(x) x$role, character(1))
    expect_equal(roles, c("data", "model"))
    expect_equal(run$inputs[[2]]$path, "lib:oral1_1cpt_kaVCl.txt")
    expect_true(run$inputs[[2]]$builtin)
    expect_named(
      run$settings,
      c("output_dir", "thread", "tool", "mode", "config")
    )
    expect_true(all(vapply(run$settings, is.null, logical(1))))
    expect_match(run$submitted_at, "^\\d{4}-\\d\\d-\\d\\dT\\d\\d:\\d\\d:\\d\\d\\.\\d{3}Z$")
  }
  runs <- store_read(e$store)$runs
  expect_setequal(runs$run_id, ids)
  expect_equal(runs$state, c("recorded", "recorded"))
})

test_that("settings given to mono() are recorded", {
  skip_on_os("windows")
  e <- local_mono_env()
  suppressMessages(
    id <- mono(
      e$paths[1],
      thread = 4L,
      mode = "none",
      store = e$store,
      require_charts_data = FALSE
    )
  )
  run <- read_run_json(e$store, id)
  expect_equal(run$settings$thread, 4L)
  expect_equal(run$settings$mode, "none")
  expect_null(run$settings$tool)
  expect_null(run$settings$output_dir)
  expect_null(run$settings$config)
})

test_that("run.json is written before monitoring starts", {
  skip_on_os("windows")
  e <- local_mono_env()
  local_mocked_bindings(monitor_jobs = function(...) stop("boom"))
  expect_error(
    suppressMessages(mono(e$paths, store = e$store, require_charts_data = FALSE)),
    "boom"
  )
  runs <- store_read(e$store)$runs
  expect_equal(nrow(runs), 2L)
  expect_equal(runs$state, c("unrecorded", "unrecorded"))
})

test_that("a failed submission is recorded and not monitored", {
  skip_on_os("windows")
  e <- local_mono_env()
  file.create(file.path(e$fake, "garbage"))
  expect_warning(
    id <- mono(e$paths[1], store = e$store, require_charts_data = FALSE),
    "Could not extract job ID"
  )
  run <- read_run_json(e$store, id)
  expect_false(run$submission$ok)
  expect_equal(unlist(run$submission$output), "nope")
  expect_null(run$job_id)
  expect_equal(store_read(e$store)$runs$state, "submit_failed")
})

test_that("mono() writes only to the store", {
  skip_on_os("windows")
  e <- local_mono_env()
  suppressMessages(
    mono(e$paths, store = e$store, require_charts_data = FALSE)
  )
  expect_true(dir.exists(e$store))
  found <- list.files(
    file.path(e$root, c("a", "b")),
    pattern = "^\\.mlxtrx$",
    recursive = TRUE,
    all.files = TRUE,
    include.dirs = TRUE
  )
  expect_length(found, 0L)
})

test_that("a failing project stops the batch before it is submitted", {
  skip_on_os("windows")
  e <- local_mono_env()
  # A data path that is a folder cannot be hashed.
  data_b <- file.path(e$root, "b", "theoph", "data", "theoph.csv")
  unlink(data_b)
  dir.create(data_b)
  expect_error(
    suppressMessages(mono(e$paths, store = e$store, require_charts_data = FALSE)),
    "Runs already submitted: .*Record them with finalize_runs\\(\\) once they finish\\."
  )
  expect_equal(readLines(file.path(e$fake, "next_job")), "2")
  runs <- store_read(e$store)$runs
  expect_equal(nrow(runs), 1L)
  expect_equal(runs$state, "unrecorded")
  expect_length(list.files(file.path(e$store, "runs")), 1L)
})

test_that("a failed completion warns and the other runs are recorded", {
  skip_on_os("windows")
  e <- local_mono_env()
  real <- record_completion
  calls <- 0L
  local_mocked_bindings(record_completion = function(run_dir, store, ...) {
    calls <<- calls + 1L
    if (calls == 1L) stop("disk full")
    real(run_dir, store, ...)
  })
  w <- expect_warning(
    suppressMessages(
      ids <- mono(e$paths, store = e$store, require_charts_data = FALSE)
    ),
    "disk full"
  )
  expect_match(conditionMessage(w), ids[1], fixed = TRUE)
  runs <- store_read(e$store)$runs
  expect_equal(runs$state[runs$run_id == ids[1]], "unrecorded")
  expect_equal(runs$state[runs$run_id == ids[2]], "recorded")
})

test_that("a local runner that exits 0 is recorded without a warning", {
  skip_on_os("windows")
  e <- local_mono_env()
  cmd <- local_fake_monolix_sh()
  expect_no_warning(
    suppressMessages(
      id <- mono(e$paths[1], cmd = cmd, store = e$store, require_charts_data = FALSE)
    )
  )
  run <- read_run_json(e$store, id)
  expect_true(run$submission$ok)
  expect_null(run$job_id)
  res <- store_read(e$store)
  expect_equal(res$runs$state, "recorded")
  expect_equal(nrow(res$summary), 1L)
  expect_equal(res$summary$n_individuals, 12L)
})

test_that("a local runner that exits non-zero is a failed submission", {
  skip_on_os("windows")
  e <- local_mono_env()
  cmd <- local_fake_monolix_sh()
  file.create(file.path(e$fake, "fail"))
  w <- expect_warning(
    id <- mono(e$paths[1], cmd = cmd, store = e$store, require_charts_data = FALSE),
    "exited with status 255"
  )
  expect_match(conditionMessage(w), "invalid project")
  expect_no_match(conditionMessage(w), "log line 1\n", fixed = TRUE)
  run <- read_run_json(e$store, id)
  expect_false(run$submission$ok)
  expect_length(run$submission$output, 31L)
  expect_equal(store_read(e$store)$runs$state, "submit_failed")
})

test_that("a failing sq leaves runs unrecorded instead of finished", {
  skip_on_os("windows")
  e <- local_mono_env()
  file.create(file.path(e$fake, "hold"))
  file.create(file.path(e$fake, "sq_fail"))
  real <- monitor_jobs
  local_mocked_bindings(monitor_jobs = function(...) {
    real(..., poll_interval = 0, sq_failure_limit = 2)
  })
  warnings <- character()
  msgs <- character()
  withCallingHandlers(
    ids <- mono(e$paths, store = e$store, require_charts_data = FALSE),
    warning = function(w) {
      warnings <<- c(warnings, conditionMessage(w))
      invokeRestart("muffleWarning")
    },
    message = function(m) {
      msgs <<- c(msgs, conditionMessage(m))
      invokeRestart("muffleMessage")
    }
  )
  expect_length(warnings, 2L)
  expect_match(warnings, "sq failed")
  expect_true(any(grepl("finalize_runs()", msgs, fixed = TRUE)))
  expect_equal(store_read(e$store)$runs$state, c("unrecorded", "unrecorded"))
})

test_that("a local runner that writes no summary.txt is recorded when it exits", {
  skip_on_os("windows")
  e <- local_mono_env()
  cmd <- local_fake_monolix_sh()
  file.create(file.path(e$fake, "no_summary"))
  setTimeLimit(elapsed = 30, transient = TRUE)
  on.exit(setTimeLimit(elapsed = Inf), add = TRUE)
  suppressMessages(
    id <- mono(e$paths[1], cmd = cmd, store = e$store, require_charts_data = FALSE)
  )
  res <- store_read(e$store)
  expect_equal(res$runs$state, "no_results")
  expect_equal(nrow(res$summary), 0L)
})

test_that("a launch that errors leaves no run folder behind", {
  skip_on_os("windows")
  e <- local_mono_env()
  local_mocked_bindings(execute_job = function(...) stop("launch failed"))
  expect_error(
    mono(e$paths[1], store = e$store, require_charts_data = FALSE),
    "launch failed"
  )
  expect_length(list.files(file.path(e$store, "runs")), 0L)
})

test_that("a failing config.ini snapshot leaves no run folder behind", {
  skip_on_os("windows")
  e <- local_mono_env()
  local_mocked_bindings(
    snapshot_config_ini = function(...) stop("snapshot failed")
  )
  expect_error(
    mono(e$paths[1], store = e$store, require_charts_data = FALSE),
    "snapshot failed"
  )
  expect_length(list.files(file.path(e$store, "runs")), 0L)
})

test_that("completion reads outputs from the output dir resolved at launch", {
  skip_on_os("windows")
  e <- local_mono_env()
  real <- monitor_jobs
  local_mocked_bindings(monitor_jobs = function(...) {
    # The project's export path changes after the launch; a fresh file there
    # is not this run's.
    lines <- readLines(e$paths[1])
    writeLines(sub("exportpath = 'theoph'", "exportpath = 'other'", lines), e$paths[1])
    other <- file.path(e$root, "a", "theoph", "other")
    dir.create(other)
    writeLines("x", file.path(other, "new.txt"))
    real(...)
  })
  suppressMessages(
    id <- mono(e$paths[1], store = e$store, require_charts_data = FALSE)
  )
  run <- read_run_json(e$store, id)
  expect_equal(run$output_dir, list(path = "a/theoph/theoph", absolute = FALSE))
  expect_null(run$settings$output_dir)
  res <- store_read(e$store)
  expect_equal(res$runs$output_dir, file.path(e$root, "a", "theoph", "theoph"))
  outs <- res$files[res$files$io_type == "output", ]
  expect_equal(outs$path, file.path(e$root, "a", "theoph", "theoph", "summary.txt"))
  expect_equal(res$summary$n_individuals, 12L)
})

test_that("a config file given to mono() is fingerprinted as an input", {
  skip_on_os("windows")
  e <- local_mono_env()
  config <- file.path(dirname(e$paths[1]), "settings.ini")
  writeLines("[misc]", config)
  suppressMessages(
    id <- mono(
      e$paths[1],
      config = "settings.ini",
      store = e$store,
      require_charts_data = FALSE
    )
  )
  run <- read_run_json(e$store, id)
  roles <- vapply(run$inputs, `[[`, "", "role")
  expect_true("config" %in% roles)
  rec <- run$inputs[[which(roles == "config")]]
  expect_equal(rec$path, "a/theoph/settings.ini")
  expect_equal(rec$sha256, calculate_sha256(config))

  cat("verbose=true\n", file = config, append = TRUE)
  status <- run_status(e$paths[1], store = e$store)
  expect_equal(unlabel(status$condition), "inputs_changed")
  expect_match(status$details, "settings.ini modified")
})

test_that("a relative config file reaches the command as one absolute path", {
  skip_on_os("windows")
  e <- local_mono_env()
  # Monolix resolves a relative --config against its own install folder, so
  # the command must get the path mono() resolved next to the project.
  dir.create(file.path(dirname(e$paths[1]), "my settings"))
  config <- file.path(dirname(e$paths[1]), "my settings", "settings.ini")
  writeLines("[assessment]", config)
  suppressMessages(
    mono(
      e$paths[1],
      config = file.path("my settings", "settings.ini"),
      store = e$store,
      require_charts_data = FALSE
    )
  )
  args <- readLines(file.path(e$fake, "args"))
  expect_equal(args[which(args == "--config") + 1L], normalizePath(config))
})

test_that("giving up on a failing sq is reported once", {
  skip_on_os("windows")
  e <- local_finalize_env()
  file.create(file.path(e$fake, "sq_fail"))
  # The second run has no job ID; its results appear on the fifth poll, so
  # monitoring goes on after the first run is given up.
  polls <- 0L
  local_mocked_bindings(
    get_file_handler = function(ext) {
      list(
        can_monitor = function() TRUE,
        result_files = function(output_dir, files = NULL, tool = NULL) {
          polls <<- polls + 1L
          if (polls < 5L) character() else "summary.txt"
        }
      )
    },
    record_completion = function(...) "recorded"
  )
  msgs <- character()
  withCallingHandlers(
    monitor_jobs(
      path = rep("theoph.mlxtran", 2),
      run_id = c("r1", "r1"),
      run_dir = rep(e$run_dir, 2),
      job_id = c(7L, NA),
      cmd = c("mono24", "mono24"),
      store = e$store,
      poll_interval = 0,
      sq_failure_limit = 2
    ),
    warning = function(w) invokeRestart("muffleWarning"),
    message = function(m) {
      msgs <<- c(msgs, conditionMessage(m))
      invokeRestart("muffleMessage")
    }
  )
  expect_equal(sum(grepl("no longer monitoring", msgs)), 1L)
})

test_that("each run keeps a copy of the tool's config.ini", {
  skip_on_os("windows")
  e <- local_mono_env()
  home <- local_config_ini("monolix/monolix2024R1", "exportChartsData=true")
  ini <- file.path(home, "lixoft/monolix/monolix2024R1/config/config.ini")
  suppressMessages(
    id <- mono(e$paths[1], store = e$store, require_charts_data = FALSE)
  )
  run <- read_run_json(e$store, id)
  copy <- file.path(e$store, "runs", id, "config.ini")
  expect_identical(readLines(copy), readLines(ini))
  expect_equal(run$config_ini$sha256, calculate_sha256(ini))
  expect_equal(run$config_ini$copy, "config.ini")

  cat("extra=1\n", file = ini, append = TRUE)
  expect_equal(
    unlabel(run_status(e$paths[1], store = e$store)$condition),
    "clean"
  )
})

test_that("a missing config.ini is not recorded and does not warn", {
  skip_on_os("windows")
  e <- local_mono_env()
  withr::local_envvar(HOME = withr::local_tempdir())
  expect_no_warning(
    suppressMessages(
      id <- mono(e$paths[1], store = e$store, require_charts_data = FALSE)
    )
  )
  run <- read_run_json(e$store, id)
  expect_null(run$config_ini)
})

# Paths of a run's recorded outputs, relative to the store root.
output_record_paths <- function(store, run_id) {
  outputs <- jsonlite::read_json(
    file.path(store, "runs", run_id, "completion", "outputs.json")
  )
  vapply(outputs, function(rec) rec$path, character(1))
}

# Checks the recording of an assessment run of the first theoph copy.
expect_assessment_recorded <- function(e, id) {
  paths <- output_record_paths(e$store, id)
  expect_gt(length(paths), 0L)
  expect_true(all(startsWith(paths, "a/theoph/theoph/Assessment/")))
  expect_false("a/theoph/theoph/.Internals/state.dat" %in% paths)
  summary <- jsonlite::read_json(
    file.path(e$store, "runs", id, "completion", "summary.json")
  )
  expect_equal(summary$summary_stats$n_runs, 2L)
  done <- jsonlite::read_json(
    file.path(e$store, "runs", id, "completion", "done.json")
  )
  expect_equal(done$software_version, "2024R1")
  expect_equal(store_read(e$store)$runs$state, "recorded")
}

test_that("a local assessment run records only its Assessment folder", {
  skip_on_os("windows")
  e <- local_mono_env()
  cmd <- local_fake_monolix_sh()
  suppressMessages(
    id <- mono(
      e$paths[1],
      tool = "assessment",
      cmd = cmd,
      store = e$store,
      require_charts_data = FALSE
    )
  )
  expect_assessment_recorded(e, id)
})

test_that("a grid assessment run records only its Assessment folder", {
  skip_on_os("windows")
  e <- local_mono_env()
  suppressMessages(
    id <- mono(
      e$paths[1],
      tool = "assessment",
      store = e$store,
      require_charts_data = FALSE
    )
  )
  expect_assessment_recorded(e, id)
})

test_that("a bootstrap run that writes no bootstrap results is no_results", {
  skip_on_os("windows")
  e <- local_mono_env()
  file.create(file.path(e$fake, "no_tool_results"))
  suppressMessages(
    mono(e$paths[1], tool = "bootstrap", store = e$store, require_charts_data = FALSE)
  )
  res <- store_read(e$store)
  expect_equal(res$runs$state, "no_results")
  expect_equal(nrow(res$summary), 0L)
})

test_that("a local bootstrap run that writes no bootstrap results is no_results", {
  skip_on_os("windows")
  e <- local_mono_env()
  cmd <- local_fake_monolix_sh()
  file.create(file.path(e$fake, "no_tool_results"))
  suppressMessages(
    mono(
      e$paths[1],
      tool = "bootstrap",
      cmd = cmd,
      store = e$store,
      require_charts_data = FALSE
    )
  )
  expect_equal(store_read(e$store)$runs$state, "no_results")
})

test_that("an estimation run does not record files of a tool folder", {
  skip_on_os("windows")
  e <- local_mono_env()
  out <- file.path(e$root, "a", "theoph", "theoph")
  real <- monitor_jobs
  local_mocked_bindings(monitor_jobs = function(...) {
    # A bootstrap of the same model writes while the estimation is recorded.
    dir.create(file.path(out, "Bootstrap"))
    writeLines("x", file.path(out, "Bootstrap", "x.txt"))
    real(...)
  })
  suppressMessages(
    id <- mono(e$paths[1], store = e$store, require_charts_data = FALSE)
  )
  paths <- output_record_paths(e$store, id)
  expect_equal(paths, "a/theoph/theoph/summary.txt")
  expect_equal(store_read(e$store)$runs$state, "recorded")
})

test_that("a tool run with output_dir records the tool folder under it", {
  skip_on_os("windows")
  e <- local_mono_env()
  # A relative output dir is under the project's folder, as Monolix resolves
  # `--output-dir`, also when it does not exist before the run.
  expect_false(dir.exists(file.path(e$root, "a", "theoph", "alt")))
  suppressMessages(
    id <- mono(
      e$paths[1],
      tool = "assessment",
      output_dir = "alt",
      store = e$store,
      require_charts_data = FALSE
    )
  )
  paths <- output_record_paths(e$store, id)
  expect_gt(length(paths), 0L)
  expect_true(all(startsWith(paths, "a/theoph/alt/Assessment/")))
  expect_equal(store_read(e$store)$runs$state, "recorded")
})

test_that("a tool run does not record older files in its tool folder", {
  skip_on_os("windows")
  e <- local_mono_env()
  old <- file.path(
    e$root, "a", "theoph", "theoph", "Assessment", "Assessment_009", "old.txt"
  )
  dir.create(dirname(old), recursive = TRUE)
  writeLines("x", old)
  Sys.setFileTime(old, Sys.time() - 3600)
  suppressMessages(
    id <- mono(e$paths[1], tool = "assessment", store = e$store, require_charts_data = FALSE)
  )
  paths <- output_record_paths(e$store, id)
  expect_false("a/theoph/theoph/Assessment/Assessment_009/old.txt" %in% paths)
  expect_true("a/theoph/theoph/Assessment/assessment.txt" %in% paths)
})

test_that("a tool run without a job ID is recorded once its results file exists", {
  skip_on_os("windows")
  e <- local_mono_env()
  out <- file.path(e$root, "a", "theoph", "theoph")
  # An earlier estimation left its summary.txt in the output dir.
  dir.create(out)
  file.copy(file.path(e$fake, "summary.txt"), out)
  # A non-grid command that returns at once and writes the assessment results
  # a moment later, moving the finished folder in at once.
  bin <- withr::local_tempdir()
  cmd <- file.path(bin, "mono_direct")
  writeLines(
    c(
      "#!/bin/sh",
      "fake=\"$MLXTRX_FAKE_DIR\"",
      paste0("out='", out, "'"),
      "(",
      "  sleep 1",
      "  cp -R \"$fake/tools/Assessment\" \"$fake/staged\"",
      "  mv \"$fake/staged\" \"$out/Assessment\"",
      ") > /dev/null 2>&1 &",
      "echo 'Results have been successfully loaded'"
    ),
    cmd
  )
  Sys.chmod(cmd, "755")
  real <- monitor_jobs
  local_mocked_bindings(monitor_jobs = function(...) {
    real(..., poll_interval = 0.1)
  })
  setTimeLimit(elapsed = 30, transient = TRUE)
  on.exit(setTimeLimit(elapsed = Inf), add = TRUE)
  suppressMessages(
    id <- mono(
      e$paths[1],
      tool = "assessment",
      cmd = cmd,
      store = e$store,
      require_charts_data = FALSE
    )
  )
  expect_equal(store_read(e$store)$runs$state, "recorded")
  summary <- jsonlite::read_json(
    file.path(e$store, "runs", id, "completion", "summary.json")
  )
  expect_equal(summary$summary_stats$n_runs, 2L)
})

test_that("the fake runners stop on an unknown tool", {
  skip_on_os("windows")
  e <- local_mono_env()
  for (cmd in c("mono24", local_fake_monolix_sh())) {
    out <- suppressWarnings(system2(
      cmd,
      c("-p", shQuote(e$paths[1]), "--tool", "nope"),
      stdout = TRUE,
      stderr = TRUE
    ))
    expect_equal(attr(out, "status"), 2L)
    expect_true(any(grepl("unknown tool nope", out, fixed = TRUE)))
  }
})
