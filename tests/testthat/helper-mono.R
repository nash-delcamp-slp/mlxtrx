# A root with two copies of the theoph fixture, a store path, and the fake
# `mono24`/`sq` scripts on PATH driven by a fresh MLXTRX_FAKE_DIR. The fake
# dir holds the theoph summary.txt and the tool results under `tools/`.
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
  file.copy(test_path("fixtures", "tools"), fake, recursive = TRUE)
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

# A fake local runner named monolix.sh in its own temp dir. It prints 30 lines
# of log and exits 0. It writes into the project's export folder, or into
# `--output-dir` (relative to the project folder) when given. Without
# `--tool` it copies $MLXTRX_FAKE_DIR/summary.txt there; with
# $MLXTRX_FAKE_DIR/no_summary present it writes nothing. With `--tool <T>` it
# touches `.Internals/state.dat` and copies $MLXTRX_FAKE_DIR/tools/<Folder>/
# into `<Folder>/` (no top-level summary.txt); with
# $MLXTRX_FAKE_DIR/no_tool_results present it only touches state.dat; an
# unknown tool exits 2. With $MLXTRX_FAKE_DIR/fail present it exits 255
# without writing anything.
local_fake_monolix_sh <- function(.env = parent.frame()) {
  dir <- withr::local_tempdir(.local_envir = .env)
  cmd <- file.path(dir, "monolix.sh")
  writeLines(
    c(
      "#!/bin/sh",
      "fake=\"$MLXTRX_FAKE_DIR\"",
      "i=1",
      "while [ $i -le 30 ]; do echo \"log line $i\"; i=$((i + 1)); done",
      "if [ -e \"$fake/fail\" ]; then echo 'Error: invalid project'; exit 255; fi",
      "project=\"\"",
      "output_dir=\"\"",
      "tool=\"\"",
      "while [ $# -gt 0 ]; do",
      "  case \"$1\" in",
      "    -p) project=\"$2\"; shift 2 ;;",
      "    --output-dir) output_dir=\"$2\"; shift 2 ;;",
      "    --tool) tool=\"$2\"; shift 2 ;;",
      "    *) shift ;;",
      "  esac",
      "done",
      "dir=$(dirname \"$project\")",
      "if [ -n \"$output_dir\" ]; then",
      "  case \"$output_dir\" in /*) out=\"$output_dir\" ;; *) out=\"$dir/$output_dir\" ;; esac",
      "else",
      "  export_path=$(sed -n \"s/^[[:space:]]*exportpath[[:space:]]*=[[:space:]]*['\\\"]\\(.*\\)['\\\"].*/\\1/p\" \"$project\")",
      "  out=\"$dir/$export_path\"",
      "fi",
      "if [ -n \"$tool\" ]; then",
      "  case \"$tool\" in",
      "    assessment) folder=Assessment ;;",
      "    bootstrap) folder=Bootstrap ;;",
      "    modelBuilding) folder=ModelBuilding ;;",
      "    *) echo \"unknown tool $tool\"; exit 2 ;;",
      "  esac",
      "  mkdir -p \"$out/.Internals\"",
      "  touch \"$out/.Internals/state.dat\"",
      "  if [ ! -e \"$fake/no_tool_results\" ]; then",
      "    mkdir -p \"$out/$folder\"",
      "    cp -R \"$fake/tools/$folder/.\" \"$out/$folder/\"",
      "  fi",
      "  exit 0",
      "fi",
      "if [ -e \"$fake/no_summary\" ]; then exit 0; fi",
      "mkdir -p \"$out\"",
      "cp \"$fake/summary.txt\" \"$out/summary.txt\"",
      "exit 0"
    ),
    cmd
  )
  Sys.chmod(cmd, "755")
  cmd
}
