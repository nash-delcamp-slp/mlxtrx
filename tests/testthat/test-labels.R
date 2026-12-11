labels_of <- function(df) {
  vapply(df, function(col) attr(col, "label") %||% NA_character_, character(1))
}

expect_all_labelled <- function(df) {
  labels <- labels_of(df)
  missing <- names(labels)[is.na(labels) | !nzchar(labels)]
  expect(
    length(missing) == 0,
    paste0("Columns without a label: ", paste(missing, collapse = ", "))
  )
  invisible(df)
}

test_that("every column of the run and status functions has a label", {
  s <- local_theoph_store(list(list(id = "r1")))
  expect_all_labelled(runs_data(s$store))
  expect_all_labelled(runs_data(s$store, include_summary = TRUE))
  expect_all_labelled(runs_data(s$store, include_files = TRUE))
  expect_all_labelled(get_run_files("r1", store = s$store))
  expect_all_labelled(run_status(s$project, store = s$store))
  expect_all_labelled(check_completion_status(dirname(s$project), store = s$store))
  expect_all_labelled(check_project_file_status(dirname(s$project), store = s$store))
  expect_all_labelled(check_input_file_status("r1", store = s$store))
  expect_all_labelled(check_output_file_status("r1", store = s$store))
  expect_all_labelled(check_output_files(s$summary, store = s$store))
})

test_that("every column of the archive functions has a label", {
  s <- local_archive_store()
  expect_all_labelled(suppressMessages(archive_run(s$project, store = s$store)))
  expect_all_labelled(suppressMessages(verify_archive(store = s$store)))
  to <- file.path(withr::local_tempdir(), "restored")
  expect_all_labelled(suppressMessages(restore_run("r1", to, store = s$store)))
})

test_that("a column means one thing: path is labelled per function", {
  s <- local_archive_store()
  expect_identical(
    attr(run_status(s$project, store = s$store)$path, "label"),
    "Path given"
  )
  suppressMessages(archive_run(s$project, store = s$store))
  expect_identical(
    attr(suppressMessages(verify_archive(store = s$store))$path, "label"),
    "Original path"
  )
})

test_that("observation and bioequivalence columns are labelled from their names", {
  expect_identical(pattern_label("n_obs_CONC"), "Number of observations (CONC)")
  expect_identical(pattern_label("be_Cmax_ratio"), "Bioequivalence ratio (Cmax)")
  expect_identical(
    pattern_label("be_test_AUClast_ci_lower"),
    "Bioequivalence CI lower bound (test_AUClast)"
  )
  expect_identical(pattern_label("be_Cmax_bioequivalent"), "Bioequivalent (Cmax)")
  expect_true(is.na(pattern_label("something_else")))
})

test_that("labels survive the dplyr verbs people use on the results", {
  s <- local_theoph_store(list(list(id = "r1")))
  d <- runs_data(s$store, include_summary = TRUE) |>
    dplyr::filter(!is.na(run_id)) |>
    dplyr::select(project_name, ofv) |>
    dplyr::arrange(ofv)
  expect_identical(attr(d$ofv, "label"), "-2 x log-likelihood (OFV)")
})

test_that("every column of finalize_runs() has a label", {
  skip_on_os("windows")
  e <- local_finalize_env(queue = "999999")
  expect_all_labelled(suppressMessages(finalize_runs(e$store)))
})
