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

# Identifies a model and tool together; an `NA` tool is an estimation run.
#' @noRd
model_tool_key <- function(project_file, tool) {
  paste0(project_file, "\u001f", ifelse(is.na(tool), "", tool))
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
