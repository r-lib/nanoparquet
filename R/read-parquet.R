#' Read a Parquet file into a data frame
#'
#' Converts the contents of the named Parquet file to a R data frame.
#'
#' @param file Path to a Parquet file. It may also be an R connection,
#'   in which case it first reads all data from the connection, writes
#'   it into a temporary file, then reads the temporary file, and
#'   deletes it. The connection might be open, it which case it must be
#'   a binary connection. If it is not open, then `read_parquet()` will
#'   open it and also close it in the end.
#' @param col_select Columns to read. It can be a numeric vector of column
#'   indices, or a character vector of column names. It is an error to
#'   select the same column multiple times. The order of the columns in
#'   the result is the same as the order in `col_select`.
#' @param options Nanoparquet options, see [parquet_options()].
#' @return A `data.frame` with the file's contents.
#' @export
#' @seealso See [write_parquet()] to write Parquet files,
#'   [nanoparquet-types] for the R <-> Parquet type mapping.
#'   See [read_parquet_info()], for general information,
#'   [read_parquet_schema()] for information about the
#'   columns, and [read_parquet_metadata()] for the complete metadata.
#' @examples
#' file_name <- system.file("extdata/userdata1.parquet", package = "nanoparquet")
#' parquet_df <- nanoparquet::read_parquet(file_name)
#' print(str(parquet_df))

read_parquet <- function(file, col_select = NULL, options = parquet_options()) {
  if (inherits(file, "connection")) {
    tmp <- tempfile(fileext = ".parquet")
    on.exit(unlink(tmp), add = TRUE)
    dump_connection(file, tmp)
    file <- tmp
  }
  file <- path.expand(file)

  if (!is.null(col_select)) {
    stopifnot(is.numeric(col_select) || is.character(col_select))
    col_select <- col_select[!is.na(col_select)]
    col_select_mtpl <- col_select

    col_select <- unique(col_select)
    if (length(col_select) != length(col_select_mtpl)) {
      dpl <- sort(unique(col_select_mtpl[duplicated(col_select_mtpl)]))
      stop(
        "Column",
        if (length(dpl) > 1) "s",
        " ",
        paste(dpl, collapse = ", "),
        " selected multiple times in `read_parquet()`."
      )
    }

    if (is.numeric(col_select)) {
      col_select <- as.integer(col_select)
    } else {
      pq_col_names <- .Call(nanoparquet_read_col_names, file)
      col_match <- match(col_select, pq_col_names)
      if (anyNA(col_match)) {
        bad <- unique(col_select[is.na(col_match)])
        stop(
          "Column",
          if (length(bad) > 1) "s",
          " ",
          paste(bad, collapse = ", "),
          if (length(bad) == 1) " does " else " do ",
          "not exist in Parquet file"
        )
      }
      col_select <- col_match
    }
    stopifnot(all(col_select >= 1L))
  }

  if (
    options[["read_int64_type"]] != "double" &&
      !requireNamespace("bit64", quietly = TRUE)
  ) {
    stop(
      "The bit64 package is required when `read_int64_type` is not \"double\".\n"
    )
  }

  res <- .Call(nanoparquet_read2, file, options, col_select, sys.call())
  post_process_read_result(res, file, options, col_select)
}

post_process_read_result <- function(res, file, options, col_select) {
  dicts <- res[[2]]
  types <- res[[3]]
  arrow_schema <- res[[4]]
  repeats <- res[[5]]
  presents <- res[[6]]
  parents <- res[[7]]
  rep_types <- res[[8]]
  schema_cols <- res[[10]]
  res <- res[[1]]
  if (options[["use_arrow_metadata"]] && !is.na(arrow_schema)) {
    res <- apply_arrow_schema(res, file, arrow_schema, dicts, types, col_select)
  }

  # fix up repeated columns, if any
  has_reps <- lengths(repeats) > 0
  for (idx in which(has_reps)) {
    # schema index of the column, this is not `idx` if `col_select` was used
    leaf_idx <- schema_cols[idx] + 1L
    rep_type <- rep_types[leaf_idx]
    # times are converted before creating the list column, so the list
    # elements have the right values and attributes
    x <- convert_ms_times(res[[idx]])
    if (rep_type == 2) {
      # single REPEATED column
      bpos <- .Call(
        nanoparquet_repeated_positions,
        x,
        repeats[[idx]],
        presents[[idx]],
        nrow(res)
      )
      res[[idx]] <- split_at(x, bpos)
    } else {
      # LIST column, 3 layers
      lst_rep <- rep_types[parents[parents[leaf_idx] + 1] + 1]
      elt_rep <- rep_types[leaf_idx]
      if (lst_rep == 0 && elt_rep == 0) {
        res[[idx]] <- enlist_req_req(
          x,
          repeats[[idx]],
          presents[[idx]],
          nrow(res)
        )
      } else if (lst_rep == 0 && elt_rep == 1) {
        res[[idx]] <- enlist_req_opt(
          x,
          repeats[[idx]],
          presents[[idx]],
          nrow(res)
        )
      } else if (lst_rep == 1 && elt_rep == 0) {
        res[[idx]] <- enlist_opt_req(
          x,
          repeats[[idx]],
          presents[[idx]],
          nrow(res)
        )
      } else if (lst_rep == 1 && elt_rep == 1) {
        res[[idx]] <- enlist_opt_opt(
          x,
          repeats[[idx]],
          presents[[idx]],
          nrow(res)
        )
      }
    }
  }

  # add ptype attribute to blob columns for vctrs compatibility
  blobs <- which(vapply(res, "inherits", "blob", FUN.VALUE = logical(1)))
  for (idx in blobs) {
    attr(res[[idx]], "ptype") <- raw()
  }

  # convert hms and POSIXct from milliseconds to seconds,
  # list columns were converted above
  times <- vapply(res, inherits, c("hms", "POSIXct"), FUN.VALUE = logical(1))
  for (idx in which(times & !has_reps)) {
    res[[idx]] <- convert_ms_times(res[[idx]])
  }

  if (length(options[["class"]]) > 0) {
    class(res) <- unique(c(options[["class"]], class(res)))
  }

  res
}

# convert hms from milliseconds to seconds, also integer -> double,
# and POSIXct from milliseconds to seconds
convert_ms_times <- function(x) {
  if (inherits(x, "hms")) {
    structure(unclass(x) / 1000, class = class(x))
  } else if (inherits(x, "POSIXct")) {
    x[] <- structure(unclass(x) / 1000, class = class(x))
    x
  } else {
    x
  }
}

enlist_req_req <- function(x, rep, def, nrows) {
  # def = 0 => empty list
  sizes <- .Call(nanoparquet_enlist_sizes_req_req, rep, def, as.double(nrows))
  split_at(x, sizes)
}

enlist_req_opt <- function(x, rep, def, nrows) {
  # def = 0 => empty list, 1 => NA
  .Call(nanoparquet_enlist_req_opt, x, rep, def, as.double(nrows))
}

enlist_opt_req <- function(x, rep, def, nrows) {
  # def = 0 => NULL, 1 => list()
  .Call(nanoparquet_enlist_opt_req, x, rep, def, as.double(nrows))
}

enlist_opt_opt <- function(x, rep, def, nrows) {
  # def = 0 => NULL ,1 => list(), 2 => NA
  .Call(nanoparquet_enlist_opt_opt, x, rep, def, as.double(nrows))
}

# dump the contents of a connection to path
dump_connection <- function(con, path) {
  if (!isOpen(con)) {
    on.exit(close(con), add = TRUE)
    open(con, "rb")
  }
  ocon <- file(path, open = "wb")
  # 10 MB buffer by default
  bs <- getOption("nanoparquet.con_buffer_size", 1024L * 1024L * 10)
  while (TRUE) {
    buf <- readBin(con, what = "raw", n = bs)
    if (length(buf) == 0) {
      break
    }
    writeBin(buf, ocon)
  }
  close(ocon)
}

read_parquet_row_group <- function(
  file,
  row_group,
  options = parquet_options()
) {
  if (inherits(file, "connection")) {
    tmp <- tempfile(fileext = ".parquet")
    on.exit(unlink(tmp), add = TRUE)
    dump_connection(file, tmp)
    file <- tmp
  }
  file <- path.expand(file)
  res <- .Call(nanoparquet_read_row_group, file, row_group, options, sys.call())
  post_process_read_result(res, file, options, col_select = NULL)
}

# TODO: this does not work currently
read_parquet_column_chunk <- function(
  file,
  row_group = 0L,
  column = 0L,
  options = parquet_options()
) {
  if (inherits(file, "connection")) {
    tmp <- tempfile(fileext = ".parquet")
    on.exit(unlink(tmp), add = TRUE)
    dump_connection(file, tmp)
    file <- tmp
  }
  file <- path.expand(file)
  res <- .Call(
    nanoparquet_read_column_chunk,
    file,
    row_group,
    column,
    options,
    sys.call()
  )
  post_process_read_result(res, file, options)
}
