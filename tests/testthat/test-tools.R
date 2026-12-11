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
