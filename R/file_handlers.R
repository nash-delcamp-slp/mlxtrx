#' Base file handler class
#' @keywords internal
#' @importFrom R6 R6Class
FileHandler <- R6::R6Class(
  "FileHandler",
  public = list(
    #' @description Parse project file and extract metadata
    #' @param path Path to project file
    parse_file = function(path) {
      stop("parse_file must be implemented by subclass")
    },

    #' @description Input files of a project
    #' @param path Path to project file
    #' @return A list of `list(role, path)`, `role` one of `"data"`,
    #'   `"model"` or `"other"`
    get_input_files = function(path) {
      list()
    },

    #' @description Get expected output directory
    #' @param path Path to project file
    #' @param output_dir User-specified output directory (may be NULL)
    get_output_dir = function(path, output_dir = NULL) {
      stop("get_output_dir must be implemented by subclass")
    },

    #' @description Check if job monitoring is supported
    can_monitor = function() {
      TRUE
    },

    #' @description Parse summary file
    #' @param summary_file_path Path to summary.txt file
    parse_summary = function(summary_file_path) {
      NULL
    },

    #' @description Whether a finished run of this project type produces
    #'   results (a `summary.json` in its completion record)
    expects_summary = function() {
      FALSE
    },

    #' @description Result files of a run into `output_dir`: the files this
    #'   handler parses into `summary.json`. The default is `summary.txt` in
    #'   the output directory.
    #' @param output_dir Output directory of the run
    #' @param files Character vector of candidate file paths, such as the
    #'   recorded outputs of a run. `NULL` (default) looks in `output_dir`.
    #' @param tool Monolix tool the run launched, or `NULL`; ignored here
    #' @return The result files among `files`, or those that exist in
    #'   `output_dir` when `files` is `NULL`
    result_files = function(output_dir, files = NULL, tool = NULL) {
      summary_path <- file.path(output_dir, "summary.txt")
      if (is.null(files)) {
        return(summary_path[file.exists(summary_path)])
      }
      files[fs::path_norm(files) == fs::path_norm(summary_path)]
    },

    #' @description Parse result files into the content of `summary.json`
    #' @param files Result files to parse, as returned by `result_files()`
    #' @param tool Monolix tool the run launched, or `NULL`; ignored here
    #' @return A list, or `NULL` when nothing could be parsed
    parse_results = function(files, tool = NULL) {
      if (length(files) == 0L) {
        return(NULL)
      }
      self$parse_summary(files[[1]])
    }
  )
)

#' Monolix file handler
#' @keywords internal
MonolixHandler <- R6::R6Class(
  "MonolixHandler",
  inherit = FileHandler,
  public = list(
    #' @description Result files of a run into `output_dir`: the files this
    #'   handler parses into `summary.json`. Without a tool this is
    #'   `summary.txt` in the output directory; with a tool it is the tool's
    #'   results file (see `monolix_tools()`).
    #' @param output_dir Output directory of the run
    #' @param files Character vector of candidate file paths, such as the
    #'   recorded outputs of a run. `NULL` (default) looks in `output_dir`.
    #' @param tool Monolix tool the run launched, or `NULL` or `NA` for an
    #'   estimation run
    #' @return The result files among `files`, or those that exist in
    #'   `output_dir` when `files` is `NULL`
    result_files = function(output_dir, files = NULL, tool = NULL) {
      if (is.null(tool) || is.na(tool)) {
        return(super$result_files(output_dir, files))
      }
      tools <- monolix_tools()
      path <- file.path(output_dir, tools$results_file[match(tool, tools$tool)])
      if (is.null(files)) {
        return(path[file.exists(path)])
      }
      files[fs::path_norm(files) == fs::path_norm(path)]
    },

    #' @description Parse result files into the content of `summary.json`
    #' @param files Result files to parse, as returned by `result_files()`
    #' @param tool Monolix tool the run launched, or `NULL` or `NA` for an
    #'   estimation run
    #' @return A list, or `NULL` when nothing could be parsed
    parse_results = function(files, tool = NULL) {
      if (is.null(tool) || is.na(tool)) {
        return(super$parse_results(files))
      }
      if (length(files) == 0L) {
        return(NULL)
      }
      parse_tool_results(tool, dirname(files[[1]]))
    },

    #' @description Parse project file and extract metadata
    #' @param path Path to project file
    parse_file = function(path) {
      lines <- readLines(path, warn = FALSE)
      lines <- trimws(lines)
      lines <- lines[lines != ""]

      result <- list()
      current_path <- character(0)

      for (line in lines) {
        # Check for different header levels
        if (grepl("^<.*>$", line)) {
          # Header Level 1: <HEADER>
          header_name <- gsub("^<|>$", "", line)
          current_path <- header_name
          result[[header_name]] <- list()
        } else if (grepl("^\\[.*\\]$", line)) {
          # Header Level 2: [HEADER]
          header_name <- gsub("^\\[|\\]$", "", line)
          current_path <- c(current_path[1], header_name) # Keep level 1, add level 2
          result[[current_path[1]]][[header_name]] <- list()
        } else if (grepl(":$", line)) {
          # Header Level 3: HEADER:
          header_name <- gsub(":$", "", line)
          current_path <- c(current_path[1], current_path[2], header_name)
          result[[current_path[1]]][[current_path[2]]][[header_name]] <- list()
        } else if (grepl("=", line)) {
          # Key-value pair: item = 'value' or item = "value"
          parts <- stringr::str_split(line, "\\s*=\\s*", 2)[[1]]
          if (length(parts) == 2) {
            key <- trimws(parts[1])
            value <- trimws(parts[2])

            # Further parse path when wrapped in {}
            if (stringr::str_detect(value, "\\{path\\s*=")) {
              value <- gsub("^\\{path\\s*=\\s*|\\}$", "", value)
            }

            # Remove quotes from value if present
            value <- gsub("^['\"]|['\"]$", "", value)

            # Add to the appropriate level in the structure
            if (length(current_path) == 1) {
              result[[current_path[1]]][[key]] <- value
            } else if (length(current_path) == 2) {
              result[[current_path[1]]][[current_path[2]]][[key]] <- value
            } else if (length(current_path) == 3) {
              result[[current_path[1]]][[current_path[2]]][[current_path[3]]][[
                key
              ]] <- value
            }
          }
        }
      }

      return(result)
    },
    #' @description Input files of a project: every file the project
    #'   references (see [project_file_references()])
    #' @param path Path to project file
    #' @return A list of `list(role, path)`
    get_input_files = function(path) {
      project_file_references(path)
    },
    #' @description Get expected output directory
    #' @param path Path to project file
    #' @param output_dir User-specified output directory (may be NULL)
    get_output_dir = function(path, output_dir = NULL) {
      path_content <- self$parse_file(path)
      path_based_output_dir <- file.path(
        dirname(path),
        path_content$MONOLIX$SETTINGS$GLOBAL$exportpath
      )
      if (is.null(output_dir)) {
        return(path_based_output_dir)
      }
      resolve_output_dir(path = path, output_dir = output_dir)
    },

    #' @description Monolix runs produce a summary
    expects_summary = function() {
      TRUE
    },

    #' @description Parse Monolix summary file
    #' @param summary_file_path Path to summary.txt file
    parse_summary = function(summary_file_path) {
      if (!file.exists(summary_file_path)) {
        return(NULL)
      }

      tryCatch(
        {
          summary_lines <- readLines(summary_file_path)

          # Initialize summary data structure
          summary_data <- list(
            summary_stats = list(
              exploratory_iterations = NA_integer_,
              smoothing_iterations = NA_integer_,
              fisher_matrix_estimation = FALSE,
              eigenvalue_min = NA_real_,
              eigenvalue_max = NA_real_,
              condition_number = NA_real_,
              ofv = NA_real_,
              aic = NA_real_,
              bicc = NA_real_,
              bic = NA_real_,
              n_individuals = NA_integer_,
              n_doses = NA_integer_
            ),

            # Flexible observations data
            observations = list()
          )

          # Parse iterations
          exp_match <- stringr::str_extract(
            summary_lines,
            "(Exploratory phase iterations\\s*:\\s*)(\\d*)",
            group = 2
          )
          summary_data$summary_stats$exploratory_iterations <- as.integer(exp_match[
            !is.na(exp_match)
          ][1])

          smooth_match <- stringr::str_extract(
            summary_lines,
            "(Smoothing phase iterations\\s*:\\s*)(\\d+)",
            group = 2
          )
          summary_data$summary_stats$smoothing_iterations <- as.integer(smooth_match[
            !is.na(smooth_match)
          ][1])

          # Check for Fisher matrix estimation
          fisher_line <- any(stringr::str_detect(
            summary_lines,
            "ESTIMATION OF THE FISHER INFORMATION MATRIX"
          ))
          summary_data$summary_stats$fisher_matrix_estimation <- fisher_line

          # Parse eigenvalues if Fisher matrix exists
          if (fisher_line) {
            eigen_lines <- summary_lines[stringr::str_detect(
              summary_lines,
              "Eigen values"
            )]
            if (length(eigen_lines) > 0) {
              # Numbers after the first colon: signed, decimal, optional exponent
              eigen_text <- sub("^[^:]*:", "", eigen_lines[1])
              eigen_numbers <- as.numeric(stringr::str_extract_all(
                eigen_text,
                "[-+]?(?:\\d+\\.?\\d*|\\.\\d+)(?:[eE][-+]?\\d+)?"
              )[[1]])
              # Monolix writes min, max and max/min, in that order, under a
              # "min max max/min" header line.
              if (length(eigen_numbers) >= 3) {
                summary_data$summary_stats$eigenvalue_min <- eigen_numbers[[1]]
                summary_data$summary_stats$eigenvalue_max <- eigen_numbers[[2]]
                summary_data$summary_stats$condition_number <- eigen_numbers[[3]]
              }
            }
          }

          # Parse statistical criteria
          ofv_match <- stringr::str_extract(
            summary_lines,
            "(-2 x log-likelihood\\s*\\(OFV\\)\\s*:\\s*)([-+]?\\d*\\.?\\d+)",
            group = 2
          )
          summary_data$summary_stats$ofv <- as.numeric(ofv_match[
            !is.na(ofv_match)
          ][1])

          aic_match <- stringr::str_extract(
            summary_lines,
            "(Akaike Information Criteria\\s*\\(AIC\\)\\s*:\\s*)([-+]?\\d*\\.?\\d+)",
            group = 2
          )
          summary_data$summary_stats$aic <- as.numeric(aic_match[
            !is.na(aic_match)
          ][1])

          bicc_match <- stringr::str_extract(
            summary_lines,
            "(Corrected Bayesian Information Criteria\\s*\\(BICc\\)\\s*:\\s*)([-+]?\\d*\\.?\\d+)",
            group = 2
          )
          summary_data$summary_stats$bicc <- as.numeric(bicc_match[
            !is.na(bicc_match)
          ][1])

          bic_match <- stringr::str_extract(
            summary_lines,
            "(Bayesian Information Criteria\\s*\\(BIC\\)\\s*:\\s*)([-+]?\\d*\\.?\\d+)",
            group = 2
          )
          summary_data$summary_stats$bic <- as.numeric(bic_match[
            !is.na(bic_match)
          ][1])

          # Parse dataset information
          indiv_match <- stringr::str_extract(
            summary_lines,
            "(Number of individuals\\s*:\\s*)(\\d+)",
            group = 2
          )
          summary_data$summary_stats$n_individuals <- as.integer(indiv_match[
            !is.na(indiv_match)
          ][1])

          doses_match <- stringr::str_extract(
            summary_lines,
            "(Number of doses\\s*:\\s*)(\\d+)",
            group = 2
          )
          summary_data$summary_stats$n_doses <- as.integer(doses_match[
            !is.na(doses_match)
          ][1])

          # Parse observations
          obs_lines <- summary_lines[stringr::str_detect(
            summary_lines,
            "Number of observations"
          )]

          for (obs_line in obs_lines) {
            obs_match <- stringr::str_match(
              obs_line,
              "Number of observations\\s*\\((.+?)\\):\\s*(\\d+)"
            )
            if (!is.na(obs_match[1])) {
              obs_type <- stringr::str_trim(obs_match[2])
              obs_count <- as.integer(obs_match[3])
              summary_data$observations[[obs_type]] <- obs_count
            }
          }

          return(summary_data)
        },
        error = function(e) {
          warning(
            "Failed to parse summary file ",
            summary_file_path,
            ": ",
            e$message
          )
          return(NULL)
        }
      )
    }
  )
)

#' Simulx file handler
#'
#' Reads `.smlx` projects, which share the `.mlxtran` section syntax. The
#' input files are every file the project references. The output directory is
#' the `exportpath` of `<SIMULX>` `[SETTINGS]`, or the project name next to the
#' project file without one. A run has results when it wrote files under
#' `Simulation/` or `Endpoints/` in the output directory; `tasks` names the
#' tasks with results (`simulation`, `endpoint`).
#' @keywords internal
SimulxHandler <- R6::R6Class(
  "SimulxHandler",
  inherit = MonolixHandler,
  public = list(
    #' @description Get expected output directory
    #' @param path Path to project file
    #' @param output_dir User-specified output directory (may be NULL)
    get_output_dir = function(path, output_dir = NULL) {
      exportpath <- self$parse_file(path)$SIMULX$SETTINGS$GLOBAL$exportpath
      path_based_output_dir <- file.path(
        dirname(path),
        exportpath %||% fs::path_ext_remove(basename(path))
      )
      if (is.null(output_dir)) {
        return(path_based_output_dir)
      }
      resolve_output_dir(path = path, output_dir = output_dir)
    },

    #' @description Result files of a run into `output_dir`: the files under
    #'   `Simulation/` and `Endpoints/`
    #' @param output_dir Output directory of the run
    #' @param files Character vector of candidate file paths, such as the
    #'   recorded outputs of a run. `NULL` (default) looks in `output_dir`.
    #' @param tool Not used; accepted for the interface of `MonolixHandler`
    #' @return The result files among `files`, or those that exist in
    #'   `output_dir` when `files` is `NULL`
    result_files = function(output_dir, files = NULL, tool = NULL) {
      if (is.null(files)) {
        files <- list.files(
          file.path(output_dir, c("Simulation", "Endpoints")),
          recursive = TRUE,
          full.names = TRUE
        )
      }
      if (length(files) == 0L) {
        return(character())
      }
      rel <- as.character(fs::path_rel(fs::path_norm(files), fs::path_norm(output_dir)))
      files[grepl("^(Simulation|Endpoints)/", rel)]
    },

    #' @description Parse Simulx result files into the content of
    #'   `summary.json`: the tasks with results
    #' @param files Result files, as returned by `result_files()`
    #' @param tool Not used; accepted for the interface of `MonolixHandler`
    #' @return A list with `summary_stats` (`tasks`) and `observations`
    #'   (empty), or `NULL` when `files` is empty
    parse_results = function(files, tool = NULL) {
      if (length(files) == 0L) {
        return(NULL)
      }
      has <- function(folder) any(grepl(paste0("(^|[/\\\\])", folder, "[/\\\\]"), files))
      tasks <- c("simulation", "endpoint")[c(has("Simulation"), has("Endpoints"))]
      list(
        summary_stats = list(tasks = paste(tasks, collapse = ",")),
        observations = stats::setNames(list(), character())
      )
    }
  )
)

#' PKanalix file handler
#'
#' Reads `.pkx` projects, which share the `.mlxtran` section syntax. The input
#' files are every file the project references (see
#' [project_file_references()]): the data file, the model used by
#' compartmental analysis when the project has one, and files such as
#' separate dose tables. The output
#' directory is the `exportpath` of `<PKANALIX>` `[SETTINGS]`, or the project
#' name next to the project file without one.
#'
#' Results are read from `PKanalix/IndividualParameters/` in the output
#' directory, one folder per task: `nca/ncaIndividualParameters.txt`,
#' `ca/caIndividualParameters.txt`, `ca/cost.txt` and
#' `be/confidenceInterval_<formulation>.txt`. They give the tasks with results
#' (`tasks`, in the order `nca,ca,be`), the number of individuals
#' (`n_individuals`, unique `id` in the NCA parameters, else in the CA
#' parameters), the CA criteria (`-2LL` as `ofv`, `AIC` as `aic`, `BIC` as
#' `bic`, `Cost` as `ca_cost`) and, per formulation and parameter, the
#' bioequivalence ratio, its confidence interval and conclusion.
#' @keywords internal
PkanalixHandler <- R6::R6Class(
  "PkanalixHandler",
  inherit = MonolixHandler,
  public = list(
    #' @description Get expected output directory
    #' @param path Path to project file
    #' @param output_dir User-specified output directory (may be NULL)
    get_output_dir = function(path, output_dir = NULL) {
      exportpath <- self$parse_file(path)$PKANALIX$SETTINGS$GLOBAL$exportpath
      path_based_output_dir <- file.path(
        dirname(path),
        exportpath %||% fs::path_ext_remove(basename(path))
      )
      if (is.null(output_dir)) {
        return(path_based_output_dir)
      }
      resolve_output_dir(path = path, output_dir = output_dir)
    },

    #' @description Result files of a run into `output_dir`: the individual
    #'   parameter tables of NCA and CA, the CA cost table and the
    #'   bioequivalence confidence interval tables
    #' @param output_dir Output directory of the run
    #' @param files Character vector of candidate file paths, such as the
    #'   recorded outputs of a run. `NULL` (default) looks in `output_dir`.
    #' @param tool Not used; accepted for the interface of `MonolixHandler`
    #' @return The result files among `files`, or those that exist in
    #'   `output_dir` when `files` is `NULL`
    result_files = function(output_dir, files = NULL, tool = NULL) {
      results_dir <- file.path(output_dir, "PKanalix", "IndividualParameters")
      if (is.null(files)) {
        files <- list.files(results_dir, recursive = TRUE, full.names = TRUE)
      }
      if (length(files) == 0L) {
        return(character())
      }
      rel <- as.character(fs::path_rel(fs::path_norm(files), fs::path_norm(results_dir)))
      files[grepl(
        paste0(
          "^(nca/ncaIndividualParameters|ca/caIndividualParameters|ca/cost)",
          "\\.txt$|^be/confidenceInterval_[^/]+\\.txt$"
        ),
        rel
      )]
    },

    #' @description Parse PKanalix result files into the content of
    #'   `summary.json`
    #' @param files Result files to parse, as returned by `result_files()`
    #' @param tool Not used; accepted for the interface of `MonolixHandler`
    #' @return A list with `summary_stats`, `observations` (empty) and
    #'   `bioequivalence` (one entry per formulation and parameter), or `NULL`
    #'   when the files cannot be parsed
    parse_results = function(files, tool = NULL) {
      if (length(files) == 0L) {
        return(NULL)
      }
      task <- basename(dirname(files))
      name <- basename(files)
      find <- function(t, n) files[task == t & name == n]
      tryCatch(
        {
          tasks <- intersect(c("nca", "ca", "be"), task)
          stats <- list(
            tasks = paste(tasks, collapse = ","),
            n_individuals = NA_integer_,
            ofv = NA_real_,
            aic = NA_real_,
            bic = NA_real_,
            ca_cost = NA_real_
          )

          individuals <- c(
            find("nca", "ncaIndividualParameters.txt"),
            find("ca", "caIndividualParameters.txt")
          )
          if (length(individuals) > 0L) {
            stats$n_individuals <- count_pkanalix_ids(individuals[[1]])
          }

          cost_file <- find("ca", "cost.txt")
          if (length(cost_file) > 0L) {
            cost <- read_pkanalix_table(cost_file[[1]])
            stats$ofv <- as_number(cost[["-2LL"]][1])
            stats$aic <- as_number(cost[["AIC"]][1])
            stats$bic <- as_number(cost[["BIC"]][1])
            stats$ca_cost <- as_number(cost[["Cost"]][1])
          }

          ci_files <- files[
            task == "be" & grepl("^confidenceInterval_.+\\.txt$", name)
          ]
          bioequivalence <- list()
          for (ci_file in ci_files) {
            formulation <- sub("^confidenceInterval_(.+)\\.txt$", "\\1", basename(ci_file))
            ci <- read_pkanalix_table(ci_file)
            for (i in seq_len(nrow(ci))) {
              bioequivalence[[length(bioequivalence) + 1L]] <- list(
                formulation = formulation,
                parameter = ci[["Parameter"]][i],
                ratio = as_number(ci[["Ratio"]][i]),
                ci_lower = as_number(ci[["CILower"]][i]),
                ci_upper = as_number(ci[["CIUpper"]][i]),
                bioequivalent = as.logical(as_number(ci[["Bioequivalence"]][i]))
              )
            }
          }

          list(
            summary_stats = stats,
            observations = stats::setNames(list(), character()),
            bioequivalence = bioequivalence
          )
        },
        error = function(e) {
          warning(
            "Failed to parse PKanalix result files ",
            paste(files, collapse = ", "),
            ": ",
            e$message
          )
          NULL
        }
      )
    }
  )
)

# A PKanalix CSV result table with every column as character and the column
# names as written (e.g. "-2LL"). PKanalix can leave out the final newline,
# so lines are read without the warning about it.
read_pkanalix_table <- function(path) {
  utils::read.csv(
    text = readLines(path, warn = FALSE, encoding = "UTF-8"),
    colClasses = "character",
    check.names = FALSE,
    encoding = "UTF-8",
    strip.white = TRUE
  )
}

# A PKanalix table cell as a number. Cells that are not numbers, such as an
# empty cell or "-nan(ind)", are NA without a coercion warning.
as_number <- function(x) {
  suppressWarnings(as.numeric(x))
}

# Number of unique individuals in a PKanalix individual parameters table.
# The first column is `id`; the extra header rows that can follow the column
# names (CDISC names, labels, units) have `id` or nothing in that column.
count_pkanalix_ids <- function(path) {
  table <- read_pkanalix_table(path)
  ids <- table[[1]]
  ids <- ids[!is.na(ids) & ids != "" & ids != names(table)[1]]
  length(unique(ids))
}

#' Files referenced by a MonolixSuite project file
#'
#' Scans a `.mlxtran`, `.pkx` or `.smlx` project for quoted values of `file`,
#' `origin` and `path` keys, e.g. `file = 'data/pk.csv'`,
#' `additionalColumns = {{file='data/regressors.txt'}}` or
#' `administrations={{file={path='data/doses.xlsx', sheet='doses'}}}`.
#' Comment lines (starting with `;`) are skipped. A line `file = ...` under
#' `[FILEINFO]` gives role `"data"`, under `[LONGITUDINAL]` role `"model"`;
#' every other reference has role `"other"`. A file referenced more than once
#' keeps its first role.
#' Paths are resolved against the project's folder; built-in library models
#' (`lib:...`) are kept as written.
#'
#' @param path Path to the project file.
#' @return A list of `list(role, path)` in the order of the project file.
#' @keywords internal
project_file_references <- function(path) {
  lines <- readLines(path, warn = FALSE)
  section <- ""
  refs <- list()
  seen <- character()
  for (line in trimws(lines)) {
    if (grepl("^\\[.*\\]$", line)) {
      section <- gsub("^\\[|\\]$", "", line)
      next
    }
    if (grepl("^<.*>$", line)) {
      section <- ""
      next
    }
    if (startsWith(line, ";")) {
      next
    }
    values <- stringr::str_match_all(
      line,
      "\\b(?:file|origin|path)\\s*=\\s*(['\"])(.*?)\\1"
    )[[1]][, 3]
    role <- if (grepl("^file\\s*=", line)) {
      switch(section, FILEINFO = "data", LONGITUDINAL = "model", "other")
    } else {
      "other"
    }
    for (value in values) {
      resolved <- if (is_builtin_path(value)) {
        value
      } else {
        project_relative_path(value, dirname(path))
      }
      if (!resolved %in% seen) {
        seen <- c(seen, resolved)
        refs[[length(refs) + 1L]] <- list(role = role, path = resolved)
      }
    }
  }
  refs
}

# A path from a project file as an absolute path: normalised when it exists,
# else joined to the project folder (or kept when already absolute).
project_relative_path <- function(file_path, project_dir) {
  candidate <- if (fs::is_absolute_path(file_path)) {
    file_path
  } else {
    file.path(project_dir, file_path)
  }
  if (file.exists(candidate)) normalizePath(candidate) else candidate
}

#' Get appropriate file handler for a given file extension
#' @param ext File extension (without dot)
#' @keywords internal
get_file_handler <- function(ext) {
  switch(
    tolower(ext),
    "mlxtran" = MonolixHandler$new(),
    "smlx" = SimulxHandler$new(),
    "pkx" = PkanalixHandler$new(),
    {
      # Default handler for unknown types
      message(
        "Using generic handler for .",
        ext,
        " files. Limited functionality available."
      )
      GenericHandler$new()
    }
  )
}

#' Generic file handler for unknown file types
#' @keywords internal
GenericHandler <- R6::R6Class(
  "GenericHandler",
  inherit = FileHandler,
  public = list(
    #' @description Parse project file and extract metadata
    #' @param path Path to project file
    parse_file = function(path) {
      list()
    },
    #' @description Input files of a project: none for unknown types
    #' @param path Path to project file
    get_input_files = function(path) {
      list()
    },
    #' @description Get expected output directory
    #' @param path Path to project file
    #' @param output_dir User-specified output directory (may be NULL)
    get_output_dir = function(path, output_dir = NULL) {
      if (!is.null(output_dir)) {
        return(file.path(dirname(path), output_dir))
      }
      file.path(dirname(path), fs::path_ext_remove(basename(path)))
    },
    #' @description Check if job monitoring is supported
    can_monitor = function() {
      FALSE
    }
  )
)

#' Resolve the output directory given for a run of a project file
#'
#' A relative `output_dir` is under the project's folder, whether or not it
#' exists yet, as Monolix 2024R1 resolves `--output-dir`; an absolute one is
#' used as it is.
#'
#' @param path Character scalar. Path to project file.
#' @param output_dir Character scalar. Output directory given for the run.
#'
#' @return Character scalar. Resolved output directory path.
#'
#' @keywords internal
resolve_output_dir <- function(path, output_dir) {
  if (fs::is_absolute_path(output_dir)) {
    return(output_dir)
  }
  file.path(dirname(path), output_dir)
}
