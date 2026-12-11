read_manifest <- function(s, id = "r1") {
  jsonlite::read_json(
    file.path(s$run_dirs[[id]], "archive.json"),
    simplifyVector = FALSE
  )
}

object_files <- function(archive) {
  list.files(file.path(archive, "objects"), recursive = TRUE)
}

test_that("archive: every recorded file of the latest run gets an object", {
  s <- local_archive_store()
  res <- suppressMessages(archive_run(s$project, store = s$store))

  ini_copy <- file.path(s$run_dirs[["r1"]], "config.ini")
  sources <- c(s$project, s$data, s$summary, ini_copy)
  for (f in sources) {
    obj <- archive_object_path(s$store, calculate_sha256(f))
    expect_true(file.exists(obj), label = f)
    expect_identical(
      readBin(obj, "raw", file.size(obj)),
      readBin(f, "raw", file.size(f))
    )
  }

  m <- read_manifest(s)
  expect_length(m$files, 4L)
  expect_setequal(
    vapply(m$files, `[[`, "", "io_type"),
    c("project", "input", "output", "config_ini")
  )
  roles <- vapply(m$files, function(f) f$role %||% NA_character_, "")
  expect_identical(roles[vapply(m$files, `[[`, "", "io_type") == "input"], "data")
  expect_setequal(
    vapply(m$files, `[[`, "", "sha256"),
    vapply(sources, calculate_sha256, "", USE.NAMES = FALSE)
  )
  root <- store_root_dir(s$store)
  manifest_paths <- vapply(m$files, function(f) path_from_record(f$path, root), "")
  expect_setequal(
    path_key(manifest_paths),
    path_key(c(s$project, s$data, s$summary, s$ini))
  )
  expect_false(is.null(m$archived_at))
  expect_false(is.null(m$archived_by))

  expect_s3_class(res, "data.frame")
  expect_named(res, c("project_file", "tool", "run_id", "n_files", "n_new", "bytes_new"))
  expect_true(is.na(res$tool))
  expect_identical(unlabel(res$run_id), "r1")
  expect_equal(unlabel(res$n_files), 4L)
  expect_equal(unlabel(res$n_new), 4L)
  expect_equal(unlabel(res$bytes_new), sum(file.size(sources)))
  expect_true(run_status(s$project, store = s$store)$archived)
})

test_that("archive: the live project folder is left unchanged", {
  s <- local_archive_store()
  snap <- function() {
    f <- list.files(file.path(s$root, "theoph"), recursive = TRUE, full.names = TRUE)
    stats::setNames(vapply(f, calculate_sha256, ""), f)
  }
  before <- snap()
  suppressMessages(archive_run(s$project, store = s$store))
  expect_identical(snap(), before)
})

test_that("default location: objects under the store, or the mlxtrx.archive option", {
  s <- local_archive_store()
  suppressMessages(archive_run(s$project, store = s$store))
  expect_length(object_files(s$store), 4L)
  expect_true(all(grepl("^[0-9a-f]{2}/[0-9a-f]{62}$", object_files(s$store))))
  m <- read_manifest(s)
  expect_identical(
    path_key(path_from_record(m$archive, store_root_dir(s$store))),
    path_key(s$store)
  )

  s2 <- local_archive_store()
  elsewhere <- withr::local_tempdir()
  withr::local_options(mlxtrx.archive = elsewhere)
  suppressMessages(archive_run(s2$project, store = s2$store))
  expect_length(object_files(elsewhere), 4L)
  expect_false(dir.exists(file.path(s2$store, "objects")))
  m2 <- read_manifest(s2)
  expect_identical(
    path_key(path_from_record(m2$archive, store_root_dir(s2$store))),
    path_key(elsewhere)
  )
})

test_that("dedupe: a data file shared by two models is stored once", {
  root <- local_theoph_root()
  p <- theoph_paths(root)
  project2 <- file.path(root, "theoph", "theoph2.mlxtran")
  summary2 <- file.path(root, "theoph", "theoph2", "summary.txt")
  writeLines(c(readLines(p$project), "; second model"), project2)
  dir.create(dirname(summary2))
  writeLines(c(readLines(p$summary), "second"), summary2)

  spec1 <- theoph_run_spec(root, "r1")
  spec2 <- theoph_run_spec(root, "r2")
  spec2$run$project <- file_record(project2, root)
  spec2$run$output_dir <- path_to_record(dirname(summary2), root)
  spec2$completions$completion$outputs <- list(file_record(summary2, root))
  s <- local_store_with_runs(list(spec1, spec2), root = root)

  first <- suppressMessages(archive_run(p$project, store = s$store))
  second <- suppressMessages(archive_run(project2, store = s$store))
  expect_equal(unlabel(first$n_new), 3L)
  expect_equal(unlabel(second$n_files), 3L)
  expect_equal(unlabel(second$n_new), 2L)
  expect_equal(unlabel(second$bytes_new), sum(file.size(c(project2, summary2))))
  expect_length(object_files(s$store), 5L)
  expect_true(file.exists(archive_object_path(s$store, calculate_sha256(p$data))))
})

test_that("refuses unclean: names the model and its condition, writes nothing", {
  s <- local_archive_store()
  cat("extra\n", file = s$data, append = TRUE)
  expect_error(
    archive_run(s$project, store = s$store),
    "theoph\\.mlxtran.*inputs_changed"
  )
  expect_false(dir.exists(file.path(s$store, "objects")))
  expect_false(file.exists(file.path(s$run_dirs[["r1"]], "archive.json")))
})

test_that("refuses unclean: checks every model before writing anything", {
  root <- local_theoph_root()
  p <- theoph_paths(root)
  project2 <- file.path(root, "theoph", "theoph2.mlxtran")
  summary2 <- file.path(root, "theoph", "theoph2", "summary.txt")
  writeLines(c(readLines(p$project), "; second model"), project2)
  dir.create(dirname(summary2))
  writeLines(c(readLines(p$summary), "second"), summary2)
  spec2 <- theoph_run_spec(root, "r2")
  spec2$run$project <- file_record(project2, root)
  spec2$run$output_dir <- path_to_record(dirname(summary2), root)
  spec2$completions$completion$outputs <- list(file_record(summary2, root))
  s <- local_store_with_runs(list(theoph_run_spec(root, "r1"), spec2), root = root)
  cat("edited\n", file = summary2, append = TRUE)

  expect_error(
    archive_run(c(p$project, project2), store = s$store),
    "theoph2\\.mlxtran \\(output_edited\\)"
  )
  expect_false(dir.exists(file.path(s$store, "objects")))
  expect_false(file.exists(file.path(s$run_dirs[["r1"]], "archive.json")))
})

test_that("a model never run is skipped with a message naming it", {
  s <- local_archive_store()
  never <- file.path(s$root, "theoph", "never.mlxtran")
  file.copy(s$project, never)
  expect_message(
    res <- archive_run(c(s$project, never), store = s$store),
    "never\\.mlxtran has no recorded run; nothing archived for it"
  )
  expect_identical(unlabel(res$run_id), "r1")
  expect_true(file.exists(file.path(s$run_dirs[["r1"]], "archive.json")))

  expect_message(
    res <- archive_run(never, store = s$store),
    "never\\.mlxtran has no recorded run; nothing archived for it"
  )
  expect_equal(nrow(res), 0L)
  expect_named(res, c("project_file", "tool", "run_id", "n_files", "n_new", "bytes_new"))
})

test_that("idempotent: archiving again writes nothing", {
  s <- local_archive_store()
  suppressMessages(archive_run(s$project, store = s$store))
  manifest <- file.path(s$run_dirs[["r1"]], "archive.json")
  before <- readLines(manifest)
  expect_message(
    res <- archive_run(s$project, store = s$store),
    "already archived"
  )
  expect_equal(unlabel(res$n_new), 0L)
  expect_equal(unlabel(res$bytes_new), 0)
  expect_equal(unlabel(res$n_files), 4L)
  expect_identical(readLines(manifest), before)
  expect_identical(
    list.files(s$run_dirs[["r1"]], pattern = "archive"),
    "archive.json"
  )
})

test_that("archive_put: reuses an existing object, rejects a wrong hash", {
  archive <- withr::local_tempdir()
  f <- withr::local_tempfile(lines = "content")
  sha <- calculate_sha256(f)
  expect_true(archive_put(f, sha, archive))
  expect_false(archive_put(f, sha, archive))
  expect_identical(object_files(archive), sub("^(..)", "\\1/", sha))

  wrong <- strrep("0", 64)
  expect_error(archive_put(f, wrong, archive), "hash")
  expect_false(file.exists(archive_object_path(archive, wrong)))
  expect_length(list.files(dirname(archive_object_path(archive, wrong))), 0L)
})

test_that("archived: FALSE before archiving, NA for untracked rows", {
  s <- local_archive_store()
  other <- file.path(s$root, "notes.txt")
  writeLines("x", other)
  res <- run_status(c(s$project, other), store = s$store)
  expect_identical(unlabel(res$archived), c(FALSE, NA))
})

test_that("verify_archive: intact archive is all ok", {
  s <- local_archive_store()
  suppressMessages(archive_run(s$project, store = s$store))
  expect_message(res <- verify_archive(s$store), "4 archived files: 4 ok, 0 missing, 0 mismatch")
  expect_named(res, c("run_id", "path", "sha256", "status"))
  expect_equal(nrow(res), 4L)
  expect_true(all(res$status == "ok"))
  expect_true(all(res$run_id == "r1"))
  expect_setequal(
    path_key(res$path),
    path_key(c(s$project, s$data, s$summary, s$ini))
  )
})

test_that("verify_archive: a deleted object is missing, a changed one is a mismatch", {
  s <- local_archive_store()
  suppressMessages(archive_run(s$project, store = s$store))
  unlink(archive_object_path(s$store, calculate_sha256(s$data)))
  writeLines("tampered", archive_object_path(s$store, calculate_sha256(s$summary)))
  res <- suppressMessages(verify_archive(s$store))
  status <- stats::setNames(res$status, path_key(res$path))
  expect_identical(status[[path_key(s$data)]], "missing")
  expect_identical(status[[path_key(s$summary)]], "mismatch")
  expect_identical(status[[path_key(s$project)]], "ok")
  expect_message(verify_archive(s$store), "2 ok, 1 missing, 1 mismatch")
})

test_that("verify_archive: leftover temporary files are ignored; no archives gives zero rows", {
  s <- local_archive_store()
  expect_message(res <- verify_archive(s$store), "0 archived files")
  expect_equal(nrow(res), 0L)
  expect_named(res, c("run_id", "path", "sha256", "status"))
  expect_type(res$status, "character")
  suppressMessages(archive_run(s$project, store = s$store))
  obj <- archive_object_path(s$store, calculate_sha256(s$data))
  writeLines("partial", paste0(obj, ".tmp-abcd1234"))
  res <- suppressMessages(verify_archive(s$store))
  expect_true(all(res$status == "ok"))
})

test_that("verify_archive: an object shared by two runs is hashed once", {
  s <- local_archive_store()
  suppressMessages(archive_run(s$project, store = s$store))
  m <- read_manifest(s)
  dir <- file.path(s$store, "runs", "r2")
  dir.create(dir)
  store_write_json(m, file.path(dir, "archive.json"))
  calls <- 0L
  real <- calculate_sha256
  local_mocked_bindings(calculate_sha256 = function(...) {
    calls <<- calls + 1L
    real(...)
  })
  res <- suppressMessages(verify_archive(s$store))
  expect_equal(nrow(res), 8L)
  expect_equal(calls, 4L)
})

test_that("verify_archive: a moved archive is missing unless `archive =` names it", {
  s <- local_archive_store()
  first <- file.path(withr::local_tempdir(), "arch")
  suppressMessages(archive_run(s$project, store = s$store, archive = first))
  moved <- file.path(withr::local_tempdir(), "moved")
  expect_true(file.rename(first, moved))
  res <- suppressMessages(verify_archive(s$store))
  expect_true(all(res$status == "missing"))
  expect_message(
    res <- verify_archive(s$store, archive = moved),
    "4 archived files: 4 ok, 0 missing, 0 mismatch"
  )
  expect_true(all(res$status == "ok"))
})

test_that("verify_archive: an unreadable manifest or a missing store is an error naming it", {
  s <- local_archive_store()
  suppressMessages(archive_run(s$project, store = s$store))
  manifest <- file.path(s$run_dirs[["r1"]], "archive.json")
  writeLines("{\"files\": [", manifest)
  expect_error(verify_archive(s$store), "r1.archive\\.json")

  nowhere <- file.path(withr::local_tempdir(), "nowhere", ".mlxtrx")
  expect_error(verify_archive(nowhere), "nowhere")
})

# Runs mono() quietly with the fake local runner and no charts data.
archive_mono_quiet <- function(e, path, tool = NULL) {
  suppressMessages(mono(
    path,
    tool = tool,
    cmd = local_fake_monolix_sh(.env = parent.frame()),
    store = e$store,
    require_charts_data = FALSE
  ))
}

test_that("a bootstrap output path archives the bootstrap and its estimation run", {
  skip_on_os("windows")
  e <- local_mono_env()
  p <- e$paths[1]
  archive_mono_quiet(e, p)
  archive_mono_quiet(e, p, "bootstrap")
  runs <- store_read(e$store)$runs
  est <- runs$run_id[is.na(runs$tool)]
  boot <- runs$run_id[runs$tool %in% "bootstrap"]
  out <- file.path(dirname(p), "theoph")

  res <- suppressMessages(archive_run(
    file.path(out, "Bootstrap", "populationSummary.txt"),
    store = e$store
  ))
  expect_named(res, c("project_file", "tool", "run_id", "n_files", "n_new", "bytes_new"))
  expect_equal(nrow(res), 2L)
  expect_equal(unlabel(res$tool), c(NA, "bootstrap"))
  expect_equal(unlabel(res$run_id), c(est, boot))
  expect_equal(unlabel(res$project_file), rep(path_key(p), 2L))
  for (id in c(est, boot)) {
    expect_true(file.exists(file.path(e$store, "runs", id, "archive.json")), label = id)
  }
  ver <- suppressMessages(verify_archive(e$store))
  expect_setequal(unique(ver$run_id), c(est, boot))
  expect_true(all(ver$status == "ok"))
  expect_equal(unlabel(run_status(p, store = e$store)$archived), c(TRUE, TRUE))
})

test_that("a model with only an assessment archives the assessment run", {
  skip_on_os("windows")
  e <- local_mono_env()
  p <- e$paths[1]
  archive_mono_quiet(e, p, "assessment")
  runs <- store_read(e$store)$runs

  expect_no_message(res <- archive_run(p, store = e$store))
  expect_equal(nrow(res), 1L)
  expect_equal(unlabel(res$tool), "assessment")
  expect_equal(unlabel(res$run_id), runs$run_id)
  expect_true(file.exists(file.path(e$store, "runs", runs$run_id, "archive.json")))
})

test_that("a failed bootstrap blocks archiving and names the tool", {
  skip_on_os("windows")
  e <- local_mono_env()
  p <- e$paths[1]
  archive_mono_quiet(e, p)
  file.create(file.path(e$fake, "no_tool_results"))
  archive_mono_quiet(e, p, "bootstrap")

  expect_error(
    archive_run(p, store = e$store),
    "theoph\\.mlxtran \\[bootstrap\\] \\(failed\\)"
  )
  expect_length(Sys.glob(file.path(e$store, "runs", "*", "archive.json")), 0L)
})

test_that("a bootstrap whose estimation run is not clean blocks archiving", {
  skip_on_os("windows")
  e <- local_mono_env()
  p <- e$paths[1]
  archive_mono_quiet(e, p)
  archive_mono_quiet(e, p, "bootstrap")
  out <- file.path(dirname(p), "theoph")
  cat("edited\n", file = file.path(out, "summary.txt"), append = TRUE)

  expect_error(
    archive_run(file.path(out, "Bootstrap", "populationSummary.txt"), store = e$store),
    "needs its model's estimation run archived too; .*theoph\\.mlxtran estimation is output_edited"
  )
  expect_length(Sys.glob(file.path(e$store, "runs", "*", "archive.json")), 0L)
  expect_false(dir.exists(file.path(e$store, "objects")))
})

test_that("a bootstrap without an estimation run blocks archiving", {
  skip_on_os("windows")
  e <- local_mono_env()
  p <- e$paths[1]
  archive_mono_quiet(e, p, "bootstrap")

  expect_error(
    archive_run(p, store = e$store),
    "theoph\\.mlxtran estimation is never_run"
  )
  expect_length(Sys.glob(file.path(e$store, "runs", "*", "archive.json")), 0L)
})

test_that("a run with a tool Monolix rejects is hidden by a later estimation run", {
  root <- local_theoph_root()
  # Monolix aborts on such a tool and writes no results.
  rejected <- theoph_run_spec(root, "r1", submitted_at = Sys.time() - 7200)
  rejected$run$settings$tool <- "convergenceAssessment"
  rejected$completions$completion$outputs <- list()
  rejected$completions$completion$summary <- NULL
  estimation <- theoph_run_spec(root, "r2", submitted_at = Sys.time() - 3600)
  s <- local_store_with_runs(list(rejected, estimation), root = root)
  project <- theoph_paths(root)$project

  res <- run_status(project, store = s$store)
  expect_equal(unlabel(res$tool), NA_character_)
  expect_equal(unlabel(res$run_id), "r2")
  expect_equal(unlabel(res$condition), "clean")
  expect_equal(
    unlabel(run_status(dirname(project), store = s$store)$run_id),
    "r2"
  )
  expect_equal(
    unlabel(check_completion_status(dirname(project), store = s$store)$status),
    "completed"
  )

  archived <- suppressMessages(archive_run(project, store = s$store))
  expect_identical(unlabel(archived$run_id), "r2")
  expect_true(file.exists(file.path(s$run_dirs[["r2"]], "archive.json")))
})
