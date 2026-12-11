test_that("sq_job_ids() lists the queued job IDs", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = c("11", "22"))
  expect_equal(sq_job_ids(), c("11", "22"))
})

test_that("sq_job_ids() treats a header-only listing as an empty queue", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = character())
  expect_equal(sq_job_ids(), character())
})

test_that("sq_job_ids() errors when sq fails", {
  skip_on_os("windows")
  e <- local_finalize_env()
  file.create(file.path(e$fake, "sq_fail"))
  expect_error(sq_job_ids(), "sq failed")
})

test_that("sq_job_ids() errors when sq is missing", {
  withr::local_path(character(), action = "replace")
  expect_error(sq_job_ids(), "sq failed")
})

test_that("an unrecorded run whose job left the queue is recorded late", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = "999999")
  expect_message(res <- finalize_runs(e$store), "recorded_late")
  expect_equal(
    unlabel(res),
    data.frame(run_id = "r1", action = "recorded_late")
  )
  runs <- store_read(e$store)$runs
  expect_equal(runs$state, "recorded_late")
  expect_true(runs$recorded_late)
})

test_that("a run whose job is still queued is left alone", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = c("7", "999999"))
  suppressMessages(res <- finalize_runs(e$store))
  expect_equal(unlabel(res$action), "still_queued")
  expect_false(dir.exists(file.path(e$run_dir, "completion")))
  expect_equal(store_read(e$store)$runs$state, "unrecorded")
})

test_that("finalize_runs() stops and writes nothing when sq fails", {
  skip_on_os("windows")
  e <- local_finalize_env()
  file.create(file.path(e$fake, "sq_fail"))
  expect_error(finalize_runs(e$store), "sq failed")
  expect_false(dir.exists(file.path(e$run_dir, "completion")))
})

test_that("a run without a job ID needs summary.txt in its output dir", {
  skip_on_os("windows")
  e <- local_finalize_env(job_id = NULL)
  file.create(file.path(e$fake, "sq_fail"))
  summary <- file.path(e$out_dir, "summary.txt")
  file.rename(summary, paste0(summary, ".hidden"))
  suppressMessages(res <- finalize_runs(e$store))
  expect_equal(unlabel(res$action), "no_summary_yet")
  expect_false(dir.exists(file.path(e$run_dir, "completion")))
  file.rename(paste0(summary, ".hidden"), summary)
  suppressMessages(res <- finalize_runs(e$store))
  expect_equal(unlabel(res$action), "recorded_late")
})

test_that("a local runner's run is recorded without summary.txt", {
  skip_on_os("windows")
  e <- local_finalize_env(job_id = NULL, cmd = "/opt/monolix/bin/simulx.sh")
  file.create(file.path(e$fake, "sq_fail"))
  unlink(file.path(e$out_dir, "summary.txt"))
  suppressMessages(res <- finalize_runs(e$store))
  expect_equal(unlabel(res$action), "recorded_late")
  expect_equal(store_read(e$store)$runs$state, "no_results")
})

test_that("a crashed completion is reported and retried on request", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = "999999")
  dir.create(file.path(e$run_dir, "completion"))
  suppressMessages(res <- finalize_runs(e$store))
  expect_equal(unlabel(res$action), "completion_crashed")
  suppressMessages(res <- finalize_runs(e$store, retry_crashed = TRUE))
  expect_equal(unlabel(res$action), "recorded_late")
  expect_true(file.exists(
    file.path(e$run_dir, "completion-2", "done.json")
  ))
  expect_equal(store_read(e$store)$runs$state, "recorded_late")
})

test_that("recorded runs are not in the result", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = "999999")
  record_completion(e$run_dir, e$store)
  expect_message(res <- finalize_runs(e$store), "No runs to finalize")
  expect_equal(nrow(res), 0L)
  expect_named(res, c("run_id", "action"))
  expect_equal(store_read(e$store)$runs$state, "recorded")
})

test_that("run_id limits which runs are finalized", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = "999999")
  suppressMessages(res <- finalize_runs(e$store, run_id = "other"))
  expect_equal(nrow(res), 0L)
  expect_equal(store_read(e$store)$runs$state, "unrecorded")
})

test_that("a failed submission is skipped when named", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = "999999")
  failed <- fake_run_json(
    "bad",
    job_id = NULL,
    submission = list(ok = FALSE, output = list("nope"))
  )
  dir.create(file.path(e$store, "runs", "bad"))
  store_write_json(failed, file.path(e$store, "runs", "bad", "run.json"))
  suppressMessages(res <- finalize_runs(e$store))
  expect_equal(unlabel(res$run_id), "r1")
  suppressMessages(res <- finalize_runs(e$store, run_id = "bad"))
  expect_equal(unlabel(res$action), "skipped_submit_failed")
})

test_that("a late recording does not take a later run's outputs", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = "999999")
  # Run B of the same project was submitted after A and is recorded; its
  # summary.txt (30 min ago) overwrote A's outputs.
  later <- fake_run_json(
    "r2",
    project = file_record(file.path(e$root, "theoph", "theoph.mlxtran"), e$root),
    output_dir = path_to_record(e$out_dir, e$root),
    submitted_at = format_utc(Sys.time() - 2400),
    job_id = 8L
  )
  dir.create(file.path(e$store, "runs", "r2", "completion"), recursive = TRUE)
  store_write_json(later, file.path(e$store, "runs", "r2", "run.json"))
  store_write_json(
    fake_done_json(),
    file.path(e$store, "runs", "r2", "completion", "done.json")
  )
  suppressMessages(res <- finalize_runs(e$store))
  expect_equal(unlabel(res$action), "recorded_late")
  expect_false(file.exists(file.path(e$run_dir, "completion", "summary.json")))
  done <- jsonlite::read_json(file.path(e$run_dir, "completion", "done.json"))
  flagged <- vapply(done$late_flags, function(x) x$path, character(1))
  expect_equal(flagged, "theoph/theoph/summary.txt")
  res <- store_read(e$store)
  expect_false("r1" %in% res$summary$run_id)
})

test_that("a later run of another project into another output dir does not flag outputs", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = "999999")
  # Run B of another project was submitted after A and writes to another
  # output dir, so A's outputs are its own.
  other_project <- file.path(e$root, "theoph", "other.mlxtran")
  file.copy(file.path(e$root, "theoph", "theoph.mlxtran"), other_project)
  later <- fake_run_json(
    "r2",
    project = file_record(other_project, e$root),
    output_dir = path_to_record(file.path(e$root, "theoph", "other"), e$root),
    submitted_at = format_utc(Sys.time() - 2400),
    job_id = 8L
  )
  dir.create(file.path(e$store, "runs", "r2", "completion"), recursive = TRUE)
  store_write_json(later, file.path(e$store, "runs", "r2", "run.json"))
  store_write_json(
    fake_done_json(),
    file.path(e$store, "runs", "r2", "completion", "done.json")
  )
  suppressMessages(res <- finalize_runs(e$store))
  expect_equal(unlabel(res$action), "recorded_late")
  done <- jsonlite::read_json(file.path(e$run_dir, "completion", "done.json"))
  expect_length(done$late_flags, 0L)
  expect_true(file.exists(file.path(e$run_dir, "completion", "summary.json")))
  expect_true("r1" %in% store_read(e$store)$summary$run_id)
})

test_that("a later run of the same project cuts off when its output dir is spelled differently", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = "999999")
  # B's output dir is the same folder spelled with different case (one folder
  # on case-insensitive file systems), so string compare does not match it.
  later <- fake_run_json(
    "r2",
    project = file_record(file.path(e$root, "theoph", "theoph.mlxtran"), e$root),
    output_dir = list(path = "theoph/Theoph", absolute = FALSE),
    submitted_at = format_utc(Sys.time() - 2400),
    job_id = 8L
  )
  dir.create(file.path(e$store, "runs", "r2", "completion"), recursive = TRUE)
  store_write_json(later, file.path(e$store, "runs", "r2", "run.json"))
  store_write_json(
    fake_done_json(),
    file.path(e$store, "runs", "r2", "completion", "done.json")
  )
  suppressMessages(res <- finalize_runs(e$store))
  expect_equal(unlabel(res$action), "recorded_late")
  done <- jsonlite::read_json(file.path(e$run_dir, "completion", "done.json"))
  flagged <- vapply(done$late_flags, function(x) x$path, character(1))
  expect_equal(flagged, "theoph/theoph/summary.txt")
  expect_false(file.exists(file.path(e$run_dir, "completion", "summary.json")))
})

test_that("another user's runs are left for their owner to finalize", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = "999999", user = "someone_else")
  msgs <- character()
  withCallingHandlers(
    res <- finalize_runs(e$store),
    message = function(m) {
      msgs <<- c(msgs, conditionMessage(m))
      invokeRestart("muffleMessage")
    }
  )
  expect_equal(unlabel(res), data.frame(run_id = "r1", action = "other_user"))
  expect_true(any(grepl("other_user = 1", msgs, fixed = TRUE)))
  expect_true(any(grepl("finalized by their owner: r1", msgs, fixed = TRUE)))
  expect_false(dir.exists(file.path(e$run_dir, "completion")))
  expect_false("all_users" %in% names(formals(finalize_runs)))
})

test_that("a late estimation recording flags files a later tool run touched", {
  skip_on_os("windows")
  e <- local_mono_env()
  # Both runs are left unrecorded, as when the launching session dies.
  local_mocked_bindings(monitor_jobs = function(...) invisible(NULL))
  suppressMessages(
    est <- mono(e$paths[1], store = e$store, require_charts_data = FALSE)
  )
  # The estimation was submitted well before the assessment and wrote its
  # summary.txt seconds before it, so the two never share a second; within
  # the late tolerance of state.dat, so only the assessment's submission
  # flags state.dat.
  run_json <- file.path(e$store, "runs", est, "run.json")
  run <- jsonlite::read_json(run_json)
  run$submitted_at <- format_utc(Sys.time() - 3600)
  unlink(run_json)
  store_write_json(run, run_json)
  out <- file.path(e$root, "a", "theoph", "theoph")
  Sys.setFileTime(file.path(out, "summary.txt"), Sys.time() - 10)
  suppressMessages(
    ass <- mono(e$paths[1], tool = "assessment", store = e$store, require_charts_data = FALSE)
  )
  # The fake touches state.dat milliseconds after the assessment's
  # submitted_at, and file times come from a coarser clock than Sys.time(),
  # so its mtime can fall just before submitted_at. The submission is moved
  # one second earlier, still after summary.txt, so state.dat is always
  # written after it.
  ass_json <- file.path(e$store, "runs", ass, "run.json")
  ass_run <- jsonlite::read_json(ass_json)
  ass_run$submitted_at <- format_utc(
    as.POSIXct(ass_run$submitted_at, format = "%Y-%m-%dT%H:%M:%OSZ", tz = "UTC") - 1
  )
  unlink(ass_json)
  store_write_json(ass_run, ass_json)
  suppressMessages(res <- finalize_runs(e$store))
  expect_equal(unlabel(res$action), c("recorded_late", "recorded_late"))
  late_flags <- function(id) {
    done <- jsonlite::read_json(
      file.path(e$store, "runs", id, "completion", "done.json")
    )
    vapply(done$late_flags, function(x) x$path, character(1))
  }
  expect_equal(late_flags(est), "a/theoph/theoph/.Internals/state.dat")
  expect_length(late_flags(ass), 0L)
  runs <- store_read(e$store)$runs
  expect_equal(runs$state[runs$run_id == ass], "recorded_late")
})

test_that("a tool run's outputs are cut off only by a later run of its tool", {
  t0 <- as.POSIXct("2026-12-01 10:00:00", tz = "UTC")
  all_runs <- data.frame(
    run_id = c("est1", "boot1", "est2", "ass1", "boot2"),
    project_path = "/p/m.mlxtran",
    output_dir = "/p/m",
    tool = c(NA, "bootstrap", NA, "assessment", "bootstrap"),
    submitted_at = t0 + c(0, 60, 120, 180, 240),
    stringsAsFactors = FALSE
  )
  expect_equal(next_submission(all_runs[1, ], all_runs), t0 + 60)
  expect_equal(next_submission(all_runs[2, ], all_runs), t0 + 240)
  expect_equal(next_submission(all_runs[3, ], all_runs), t0 + 180)
  expect_null(next_submission(all_runs[4, ], all_runs))
  expect_null(next_submission(all_runs[5, ], all_runs))
})

test_that("a tool run's result files are its tool's results file", {
  out <- withr::local_tempdir()
  dir.create(file.path(out, "Assessment"))
  file.create(file.path(out, "Assessment", "assessment.txt"))
  run <- data.frame(
    project_path = "/p/m.mlxtran",
    output_dir = out,
    tool = c("assessment", "bootstrap", NA),
    stringsAsFactors = FALSE
  )
  expect_true(run_has_result_files(run[1, ]))
  expect_false(run_has_result_files(run[2, ]))
  expect_false(run_has_result_files(run[3, ]))
})

test_that("a run with a tool Monolix rejects is finalized as an estimation run", {
  t0 <- as.POSIXct("2026-12-01 10:00:00", tz = "UTC")
  out <- withr::local_tempdir()
  file.create(file.path(out, "summary.txt"))
  all_runs <- data.frame(
    run_id = c("bad1", "boot1", "est1"),
    project_path = "/p/m.mlxtran",
    output_dir = out,
    tool = c("convergenceAssessment", "bootstrap", NA),
    submitted_at = t0 + c(0, 60, 120),
    stringsAsFactors = FALSE
  )
  expect_equal(next_submission(all_runs[1, ], all_runs), t0 + 60)
  expect_true(run_has_result_files(all_runs[1, ]))
})
