# A root with two copies of the theoph fixture, a store path, and the fake
# `mono24`/`sq` scripts on PATH driven by a fresh MLXTRX_FAKE_DIR.
local_mono_env <- function(.env = parent.frame()) {
  root <- withr::local_tempdir(.local_envir = .env)
  for (sub in c("a", "b")) {
    dir.create(file.path(root, sub))
    file.copy(test_path("fixtures", "theoph"), file.path(root, sub), recursive = TRUE)
    unlink(file.path(root, sub, "theoph", "theoph"), recursive = TRUE)
  }
  fake <- withr::local_tempdir(.local_envir = .env)
  file.copy(
    test_path("fixtures", "theoph", "theoph", "summary.txt"),
    file.path(fake, "summary.txt")
  )
  # A shared grid queue is rarely empty: an unrelated job keeps `sq` output to
  # a header plus rows.
  writeLines("999999", file.path(fake, "queue"))
  withr::local_path(
    normalizePath(test_path("fixtures", "bin")),
    .local_envir = .env
  )
  withr::local_envvar(MLXTRX_FAKE_DIR = fake, .local_envir = .env)
  list(
    root = root,
    store = file.path(root, ".mlxtrx"),
    fake = fake,
    paths = file.path(root, c("a", "b"), "theoph", "theoph.mlxtran")
  )
}

read_run_json <- function(store, run_id) {
  jsonlite::read_json(file.path(store, "runs", run_id, "run.json"))
}
