# Column labels for the data frames mlxtrx returns. Each label is set as the
# column's "label" attribute, which RStudio's View() shows under the column
# name. One table serves every function, so a column has the same label
# wherever it appears; a function passes `overrides` for a column whose
# meaning is its own (e.g. `path`, `status`).
column_labels <- c(
  # Runs
  run_id = "Run ID",
  job_id = "Job ID",
  project_name = "Project file name",
  project_path = "Project file path",
  project_file = "Project file",
  data_file = "Data file",
  model_file = "Model file",
  thread = "Threads requested",
  tool = "Monolix tool (NA: estimation)",
  mode = "Grid mode",
  config = "Tool settings file (--config)",
  project_file_timestamp = "Project file modified at (at submission)",
  project_file_sha256 = "Project file SHA-256 (at submission)",
  cmd = "Command",
  software_version = "MonolixSuite version",
  user = "Submitted by",
  submitted_at = "Submitted at",
  completed_at = "Completed at",
  state = "Run state",
  recorded_late = "Completion recorded late",

  # Run files
  io_type = "File type",
  file_name = "File name",
  file_path = "File path",
  file_timestamp = "File modified at (recorded)",
  path = "File path",
  name = "File name",
  timestamp = "File modified at (recorded)",
  sha256 = "SHA-256 (recorded)",
  size = "Size (bytes)",
  builtin = "Built-in library model",
  role = "Input role",

  # Run statistics
  tasks = "Tasks with results",
  exploratory_iterations = "SAEM exploratory iterations",
  smoothing_iterations = "SAEM smoothing iterations",
  fisher_matrix_estimation = "Fisher information matrix estimated",
  eigenvalue_min = "Smallest eigenvalue of the correlation matrix",
  eigenvalue_max = "Largest eigenvalue of the correlation matrix",
  condition_number = "Condition number (largest / smallest eigenvalue)",
  ofv = "-2 x log-likelihood (OFV)",
  aic = "AIC",
  bicc = "BICc",
  bic = "BIC",
  ca_cost = "Compartmental analysis cost",
  n_individuals = "Number of individuals",
  n_runs = "Runs inside the tool run",
  n_doses = "Number of doses",
  summary_extracted_at = "Statistics read at",

  # Status
  condition = "Condition",
  other_conditions = "Other conditions",
  details = "Details",
  archived = "Archived",
  has_run = "Has a run",
  has_successful_run = "Latest run has results",
  latest_run_id = "Latest run ID",
  latest_completed_at = "Latest run completed at",
  run_completed_at = "Run completed at",
  run_submitted_at = "Run submitted at",
  recorded_timestamp = "Modified at (recorded)",
  recorded_sha256 = "SHA-256 (recorded)",
  current_timestamp = "Modified at (now)",
  current_sha256 = "SHA-256 (now)",
  timestamp_changed = "Modification time changed",
  checksum_changed = "Content changed",
  file_exists = "File exists",
  predates_submission = "Written before the run was submitted",
  status = "Status",
  action = "Action",

  # Archive
  n_files = "Files in the archive manifest",
  n_new = "Files newly archived",
  bytes_new = "Bytes newly archived",
  group = "File group",
  restored_to = "Restored to"
)

# The label of a column whose name is built from the data: observation
# counts and bioequivalence results. NA for any other name.
pattern_label <- function(name) {
  rules <- list(
    c("^n_obs_(.+)$", "Number of observations (\\1)"),
    c("^be_(.+)_ratio$", "Bioequivalence ratio (\\1)"),
    c("^be_(.+)_ci_lower$", "Bioequivalence CI lower bound (\\1)"),
    c("^be_(.+)_ci_upper$", "Bioequivalence CI upper bound (\\1)"),
    c("^be_(.+)_bioequivalent$", "Bioequivalent (\\1)")
  )
  for (rule in rules) {
    if (grepl(rule[[1]], name)) {
      return(sub(rule[[1]], rule[[2]], name))
    }
  }
  NA_character_
}

# Sets the "label" attribute of each column of `df` that has one: from
# `overrides`, else `column_labels`, else pattern_label(). Columns without a
# label are left as they are.
label_columns <- function(df, overrides = character()) {
  if (is.null(df)) {
    return(df)
  }
  for (col in names(df)) {
    label <- if (col %in% names(overrides)) {
      overrides[[col]]
    } else if (col %in% names(column_labels)) {
      column_labels[[col]]
    } else {
      pattern_label(col)
    }
    if (!is.na(label)) {
      attr(df[[col]], "label") <- label
    }
  }
  df
}
