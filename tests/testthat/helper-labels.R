# `x` without the "label" attributes mlxtrx sets for View(): on a vector, or
# on each column of a data frame. For tests that compare values only.
unlabel <- function(x) {
  if (is.data.frame(x)) {
    x[] <- lapply(x, unlabel)
    return(x)
  }
  attr(x, "label") <- NULL
  x
}
