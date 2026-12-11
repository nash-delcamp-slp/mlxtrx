test_that("validate_tool() accepts NULL and the three valid tools", {
  expect_true(validate_tool(NULL, "a.mlxtran"))
  expect_true(validate_tool(
    c("assessment", "bootstrap", "modelBuilding"),
    rep("a.mlxtran", 3)
  ))
})

test_that("validate_tool() rejects the values Monolix 2024R1 does not accept", {
  expect_error(
    validate_tool("convergenceAssessment", "a.mlxtran"),
    "use `tool = \"assessment\"`",
    fixed = TRUE
  )
  expect_error(
    validate_tool("monolix", "a.mlxtran"),
    "leave `tool` as NULL",
    fixed = TRUE
  )
  expect_error(
    validate_tool("boot", "a.mlxtran"),
    "must be NULL, \"assessment\", \"bootstrap\" or \"modelBuilding\"",
    fixed = TRUE
  )
  expect_error(validate_tool(NA_character_, "a.mlxtran"), "must not be NA")
})

test_that("validate_tool() restricts tools to Monolix projects", {
  expect_error(validate_tool("bootstrap", "p.pkx"), "only to Monolix projects")
  expect_error(validate_tool("bootstrap", "s.SMLX"), "only to Monolix projects")
})

test_that("tool_folder() maps tools to folders and keeps NA", {
  expect_equal(tool_folder(c(NA, "bootstrap")), c(NA, "Bootstrap"))
  expect_equal(
    tool_folder(c("assessment", "modelBuilding")),
    c("Assessment", "ModelBuilding")
  )
})

test_that("monolix_tools() lists the three tools", {
  tools <- monolix_tools()
  expect_equal(nrow(tools), 3L)
  expect_equal(names(tools), c("tool", "folder", "results_file"))
  expect_equal(
    tools$results_file,
    c(
      "Assessment/assessment.txt",
      "Bootstrap/populationSummary.txt",
      "ModelBuilding/modelBuilding.txt"
    )
  )
})

test_that("model_tool_key() separates the project from the tool", {
  expect_equal(
    model_tool_key(c("m.mlxtran", "m.mlxtran"), c(NA, "bootstrap")),
    c("m.mlxtran\u001f", "m.mlxtran\u001fbootstrap")
  )
})

test_that("is_tool_subrun_project() recognises tool sub-run projects", {
  expect_equal(
    is_tool_subrun_project(c(
      "x/m/ModelBuilding/ModelBuilding_001/ModelBuilding_001.mlxtran",
      "x/m/Assessment/Assessment_012/Assessment_012.mlxtran",
      "x\\m\\Assessment\\Assessment_012\\Assessment_012.mlxtran",
      "x/Assessment/run.mlxtran",
      "x/ModelBuilding/ModelBuilding_001/other.mlxtran",
      "x/Assessment/ModelBuilding_001/ModelBuilding_001.mlxtran"
    )),
    c(TRUE, TRUE, TRUE, FALSE, FALSE, FALSE)
  )
})

test_that("mono() rejects an invalid tool before writing to the store", {
  skip_on_os("windows")
  e <- local_mono_env()
  expect_error(
    mono(
      e$paths,
      tool = "convergenceAssessment",
      store = e$store,
      require_charts_data = FALSE
    ),
    "use `tool = \"assessment\"`",
    fixed = TRUE
  )
  expect_false(dir.exists(e$store))
})

test_that("parse_tool_results() summarises an assessment", {
  dir <- test_path("fixtures", "tools", "Assessment")
  stats <- parse_tool_results("assessment", dir)$summary_stats
  expect_equal(stats$tool, "assessment")
  expect_equal(stats$n_runs, 2L)
  expect_true(is.na(stats$ofv))
  expect_true(is.na(stats$bicc))
})

test_that("parse_tool_results() counts bootstrap runs, NA without the estimates", {
  dir <- test_path("fixtures", "tools", "Bootstrap")
  expect_equal(parse_tool_results("bootstrap", dir)$summary_stats$n_runs, 5L)

  copy <- withr::local_tempdir()
  file.copy(file.path(dir, "populationSummary.txt"), copy)
  res <- parse_tool_results("bootstrap", copy)
  expect_false(is.null(res))
  expect_true(is.na(res$summary_stats$n_runs))
})

test_that("parse_tool_results() takes the lowest BICc model of a model building", {
  dir <- test_path("fixtures", "tools", "ModelBuilding")
  stats <- parse_tool_results("modelBuilding", dir)$summary_stats
  expect_equal(stats$n_runs, 3L)
  expect_equal(stats$ofv, 330.12)
  expect_equal(stats$bicc, 365.10)
})

test_that("parse_tool_results() skips models whose criteria are nan", {
  dir <- withr::local_tempdir()
  lines <- readLines(test_path("fixtures", "tools", "ModelBuilding", "modelBuilding.txt"))
  # Model 2 (the lowest BICc in the fixture) reports nan, as Monolix does
  # when it cannot compute the likelihood.
  model2 <- grep("^Model 2", lines)
  lines[model2 + 5:6] <- c("-2 * LL              :      nan", "BICc                 :      nan")
  writeLines(lines, file.path(dir, "modelBuilding.txt"))

  stats <- parse_tool_results("modelBuilding", dir)$summary_stats
  expect_equal(stats$n_runs, 3L)
  expect_equal(stats$ofv, 335.00)
  expect_equal(stats$bicc, 368.20)
})

test_that("parse_tool_results() gives NA criteria when every model reports nan", {
  dir <- withr::local_tempdir()
  writeLines(
    c(
      "Model Building History",
      "Model 1",
      "",
      "MODEL BUILDING RESULTS__________________________________________________________",
      "LOG-LIKELIHOOD",
      "",
      "-2 * LL              :      nan",
      "BICc                 :      nan",
      "",
      "",
      "Best Model: 1"
    ),
    file.path(dir, "modelBuilding.txt")
  )

  stats <- parse_tool_results("modelBuilding", dir)$summary_stats
  expect_equal(stats$tool, "modelBuilding")
  expect_equal(stats$n_runs, 1L)
  expect_true(is.na(stats$ofv))
  expect_true(is.na(stats$bicc))
})

test_that("parse_tool_results() is NULL without the results file", {
  expect_null(parse_tool_results("assessment", withr::local_tempdir()))
  expect_null(parse_tool_results("modelBuilding", withr::local_tempdir()))
})

test_that("model_rows() gives an estimation row plus one row per tool run", {
  runs <- data.frame(
    project_path = c("/m/b.mlxtran", "/m/a.mlxtran", "/m/a.mlxtran", "/m/a.mlxtran"),
    tool = c("bootstrap", "modelBuilding", NA, "assessment"),
    stringsAsFactors = FALSE
  )
  rows <- model_rows(path_key(c("/m/b.mlxtran", "/m/a.mlxtran", "/m/c.mlxtran")), runs)
  expect_equal(
    rows$project_file,
    path_key(c(rep("/m/a.mlxtran", 3), rep("/m/b.mlxtran", 2), "/m/c.mlxtran"))
  )
  expect_equal(
    rows$tool,
    c(NA, "assessment", "modelBuilding", NA, "bootstrap", NA)
  )
  expect_equal(nrow(model_rows(character(), runs)), 0L)
  expect_named(model_rows(character(), runs), c("project_file", "tool"))
})

test_that("model_tool_key() of no models is empty", {
  expect_identical(model_tool_key(character(), character()), character())
})

test_that("run_tool() keeps the tools Monolix accepts and gives NA otherwise", {
  expect_equal(
    run_tool(c(NA, "bootstrap", "convergenceAssessment", "monolix", "Bootstrap")),
    c(NA, "bootstrap", NA, NA, NA)
  )
  expect_identical(run_tool(NULL), NA_character_)
})

test_that("a run with a tool Monolix rejects keys and rows as an estimation run", {
  expect_equal(
    model_tool_key("m.mlxtran", "convergenceAssessment"),
    model_tool_key("m.mlxtran", NA)
  )
  runs <- data.frame(
    project_path = c("/m/a.mlxtran", "/m/a.mlxtran"),
    tool = c("convergenceAssessment", "assessment"),
    stringsAsFactors = FALSE
  )
  rows <- model_rows(path_key("/m/a.mlxtran"), runs)
  expect_equal(rows$tool, c(NA, "assessment"))
})
