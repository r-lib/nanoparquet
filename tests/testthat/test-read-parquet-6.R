test_that("REPEATED columns, no LIST", {
  pf <- test_path("data/repeated_primitive_no_list_no_nest.parquet")
  expect_snapshot({
    as.data.frame(read_parquet(pf))
  })
})

test_that("Only 3-layer LIST is supported for now", {
  pf <- test_path("data/old_list_structure.parquet")
  expect_snapshot(error = TRUE, {
    as.data.frame(read_parquet(pf))
  })
})

test_that("LIST", {
  expect_snapshot({
    as.data.frame(read_parquet(test_path("data/list-req-req.parquet")))
    as.data.frame(read_parquet(test_path("data/list-req-opt.parquet")))
    as.data.frame(read_parquet(test_path("data/list-opt-req.parquet")))
    as.data.frame(read_parquet(test_path("data/list-opt-opt.parquet")))
  })

  expect_snapshot({
    as.data.frame(read_parquet(test_path("data/list-v2-req-req.parquet")))
    as.data.frame(read_parquet(test_path("data/list-v2-req-opt.parquet")))
    as.data.frame(read_parquet(test_path("data/list-v2-opt-req.parquet")))
    as.data.frame(read_parquet(test_path("data/list-v2-opt-opt.parquet")))
  })

  elts <- c(
    "has_repetition_levels",
    "has_definition_levels",
    "num_values",
    "num_rows"
  )

  pf <- test_path("data/repeated_primitive_no_list_no_nest.parquet")
  pgoff <- read_parquet_pages(pf)$page_header_offset[4]
  expect_snapshot({
    read_parquet_page(pf, pgoff)[elts]
  })

  pf2 <- test_path("data/list-req-req.parquet")
  pgoff2 <- read_parquet_pages(pf2)$page_header_offset[2]
  expect_snapshot({
    read_parquet_page(pf2, pgoff2)[elts]
  })

  pf3 <- test_path("data/list-req-opt.parquet")
  pgoff3 <- read_parquet_pages(pf3)$page_header_offset[2]
  expect_snapshot({
    read_parquet_page(pf3, pgoff3)[elts]
  })

  pf4 <- test_path("data/list-opt-req.parquet")
  pgoff4 <- read_parquet_pages(pf4)$page_header_offset[2]
  expect_snapshot({
    read_parquet_page(pf4, pgoff4)[elts]
  })

  pf5 <- test_path("data/list-opt-opt.parquet")
  pgoff5 <- read_parquet_pages(pf5)$page_header_offset[2]
  expect_snapshot({
    read_parquet_page(pf5, pgoff5)[elts]
  })
})

test_that("write and read list(integer())", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  df <- data.frame(id = 1:4)
  df$x <- list(1L, c(2L, 3L), NULL, c(4L, NA_integer_, 6L))
  write_parquet(df, tmp)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("write and read list(double())", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  df <- data.frame(id = 1:4)
  df$x <- list(1.5, c(2.5, 3.5), NULL, c(4.5, NA_real_, 6.5))
  write_parquet(df, tmp)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("write and read list(character())", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  df <- data.frame(id = 1:4)
  df$x <- list("a", c("b", "c"), NULL, c("d", NA_character_, "f"))
  write_parquet(df, tmp)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("list(integer()) multiple data pages", {
  withr::local_envvar(NANOPARQUET_PAGE_SIZE = "1024")
  tmp <- withr::local_tempfile(fileext = ".parquet")

  N <- 1000
  pattern <- list(1L, c(2L, 3L), NULL, c(4L, NA_integer_, 6L))
  df <- data.frame(id = seq_len(N))
  df$x <- rep_len(pattern, N)

  write_parquet(df, tmp)
  pgs <- read_parquet_pages(tmp)
  expect_gt(sum(pgs$page_type == "DATA_PAGE"), 1)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)

  # data page v2
  write_parquet(df, tmp, options = parquet_options(write_data_page_version = 2))
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("list(double()) multiple data pages", {
  withr::local_envvar(NANOPARQUET_PAGE_SIZE = "1024")
  tmp <- withr::local_tempfile(fileext = ".parquet")

  N <- 1000
  pattern <- list(1.5, c(2.5, 3.5), NULL, c(4.5, NA_real_, 6.5))
  df <- data.frame(id = seq_len(N))
  df$x <- rep_len(pattern, N)

  write_parquet(df, tmp)
  pgs <- read_parquet_pages(tmp)
  expect_gt(sum(pgs$page_type == "DATA_PAGE"), 1)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)

  # data page v2
  write_parquet(df, tmp, options = parquet_options(write_data_page_version = 2))
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("list(character()) multiple data pages", {
  withr::local_envvar(NANOPARQUET_PAGE_SIZE = "1024")
  tmp <- withr::local_tempfile(fileext = ".parquet")

  N <- 1000
  pattern <- list("a", c("b", "c"), NULL, c("d", NA_character_, "f"))
  df <- data.frame(id = seq_len(N))
  df$x <- rep_len(pattern, N)

  write_parquet(df, tmp)
  pgs <- read_parquet_pages(tmp)
  expect_gt(sum(pgs$page_type == "DATA_PAGE"), 1)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)

  # data page v2
  write_parquet(df, tmp, options = parquet_options(write_data_page_version = 2))
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("list(integer()) multiple row groups", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  df <- data.frame(id = 1:8)
  df$x <- list(
    1L,
    c(2L, 3L),
    NULL,
    c(4L, NA_integer_, 6L),
    integer(0),
    c(7L, 8L),
    NULL,
    9L
  )
  write_parquet(df, tmp, row_groups = c(1L, 4L))
  expect_equal(nrow(read_parquet_metadata(tmp)[["row_groups"]]), 2L)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("list(double()) multiple row groups", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  df <- data.frame(id = 1:8)
  df$x <- list(
    1.5,
    c(2.5, 3.5),
    NULL,
    c(4.5, NA_real_, 6.5),
    double(0),
    c(7.5, 8.5),
    NULL,
    9.5
  )
  write_parquet(df, tmp, row_groups = c(1L, 4L))
  expect_equal(nrow(read_parquet_metadata(tmp)[["row_groups"]]), 2L)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("list(character()) multiple row groups", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  df <- data.frame(id = 1:8)
  df$x <- list(
    "a",
    c("b", "c"),
    NULL,
    c("d", NA_character_, "f"),
    character(0),
    c("g", "h"),
    NULL,
    "i"
  )
  write_parquet(df, tmp, row_groups = c(1L, 4L))
  expect_equal(nrow(read_parquet_metadata(tmp)[["row_groups"]]), 2L)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("list(integer()) many row groups", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  pattern <- list(
    1L,
    c(2L, 3L),
    NULL,
    c(4L, NA_integer_, 6L),
    integer(0),
    c(7L, 8L),
    NULL,
    9L
  )
  df <- data.frame(id = 1:40)
  df$x <- rep_len(pattern, 40)
  write_parquet(df, tmp, row_groups = seq(1L, 40L, by = 4L))
  expect_equal(nrow(read_parquet_metadata(tmp)[["row_groups"]]), 10L)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("list(double()) many row groups", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  pattern <- list(
    1.5,
    c(2.5, 3.5),
    NULL,
    c(4.5, NA_real_, 6.5),
    double(0),
    c(7.5, 8.5),
    NULL,
    9.5
  )
  df <- data.frame(id = 1:40)
  df$x <- rep_len(pattern, 40)
  write_parquet(df, tmp, row_groups = seq(1L, 40L, by = 4L))
  expect_equal(nrow(read_parquet_metadata(tmp)[["row_groups"]]), 10L)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("list(character()) many row groups", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  pattern <- list(
    "a",
    c("b", "c"),
    NULL,
    c("d", NA_character_, "f"),
    character(0),
    c("g", "h"),
    NULL,
    "i"
  )
  df <- data.frame(id = 1:40)
  df$x <- rep_len(pattern, 40)
  write_parquet(df, tmp, row_groups = seq(1L, 40L, by = 4L))
  expect_equal(nrow(read_parquet_metadata(tmp)[["row_groups"]]), 10L)
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
})

test_that("list(integer()) dictionary encoding", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  df <- data.frame(id = 1:4)
  df$x <- list(1L, c(2L, 3L), NULL, c(4L, NA_integer_, 6L))
  df$y <- c("a", "b", "a", "b")

  write_parquet(df, tmp, encoding = c(x = "RLE_DICTIONARY"))
  pgs <- read_parquet_pages(tmp)
  expect_true(any(pgs$page_type == "DICTIONARY_PAGE"))
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
  expect_equal(df2$y, df$y)
})

test_that("list(double()) dictionary encoding", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  df <- data.frame(id = 1:4)
  df$x <- list(1.5, c(2.5, 3.5), NULL, c(4.5, NA_real_, 6.5))
  df$y <- c("a", "b", "a", "b")

  write_parquet(df, tmp, encoding = c(x = "RLE_DICTIONARY"))
  pgs <- read_parquet_pages(tmp)
  expect_true(any(pgs$page_type == "DICTIONARY_PAGE"))
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
  expect_equal(df2$y, df$y)
})

test_that("list(character()) dictionary encoding", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  df <- data.frame(id = 1:4)
  df$x <- list("a", c("b", "c"), NULL, c("d", NA_character_, "f"))
  df$y <- c("a", "b", "a", "b")

  write_parquet(df, tmp, encoding = c(x = "RLE_DICTIONARY"))
  pgs <- read_parquet_pages(tmp)
  expect_true(any(pgs$page_type == "DICTIONARY_PAGE"))
  df2 <- as.data.frame(read_parquet(tmp))
  expect_equal(df2$id, df$id)
  expect_equal(df2$x, df$x)
  expect_equal(df2$y, df$y)
})

test_that("dictionary encoded lists, many row groups (#190)", {
  patterns <- list(
    list(1L, c(2L, 3L), NULL, c(4L, NA_integer_, 6L), integer(0), c(7L, 8L), NULL, 9L),
    list(1.5, c(2.5, 3.5), NULL, c(4.5, NA_real_, 6.5), double(0), c(7.5, 8.5), NULL, 9.5),
    list("a", c("b", "c"), NULL, c("d", NA_character_, "f"), character(0), c("g", "h"), NULL, "i"),
    # no NULL or empty lists, every list has three elements
    list(c(1L, 2L, 3L), c(4L, 5L, 6L), c(1L, 1L, 2L))
  )
  for (pattern in patterns) {
    tmp <- withr::local_tempfile(fileext = ".parquet")
    df <- data.frame(id = 1:40)
    df$x <- rep_len(pattern, 40)
    write_parquet(
      df,
      tmp,
      encoding = c(x = "RLE_DICTIONARY"),
      row_groups = seq(1L, 40L, by = 4L)
    )
    expect_equal(nrow(read_parquet_metadata(tmp)[["row_groups"]]), 10L)
    pgs <- read_parquet_pages(tmp)
    expect_true(any(pgs$page_type == "DICTIONARY_PAGE"))
    df2 <- as.data.frame(read_parquet(tmp))
    expect_equal(df2$id, df$id)
    expect_equal(df2$x, df$x)
  }
})

test_that("PLAIN encoded INT64 list, more elements than rows (#191)", {
  # Written by DuckDB 2.0.0:
  # COPY (SELECT [100 + i, 200 + i]::BIGINT[] AS x FROM range(3) t(i))
  #   TO 'int64_list.parquet' (FORMAT parquet, COMPRESSION uncompressed);
  hex <- paste0(
    "50415231150015b60115b6012c150c150015061506000021000000412a000000000000000000",
    "00000000000000000000000000000000000000000000020000000c026400000000000000c800",
    "0000000000006500000000000000c9000000000000006600000000000000ca00000000000000",
    "1502194c3500180d6475636b64625f736368656d611502003500180178150215060035041804",
    "6c697374150200150425021807656c656d656e742524001606191c191c26001c150419150019",
    "380178046c69737407656c656d656e741500160c16dc0116dc0126083c1808ca000000000000",
    "001808640000000000000016002808ca0000000000000018086400000000000000111100191c",
    "15001500150200000016dc011606260816dc010028284475636b44422076657273696f6e2076",
    "322e302e3020286275696c64206435346362626533646629191c1c000000dc00000050415231"
  )
  tmp <- withr::local_tempfile(fileext = ".parquet")
  starts <- seq(1, nchar(hex), 2)
  writeBin(as.raw(strtoi(substring(hex, starts, starts + 1L), 16L)), tmp)
  expect_equal(
    read_parquet(tmp)$x,
    list(c(100, 200), c(101, 201), c(102, 202))
  )

  skip_if_not_installed("bit64")
  withr::local_options(nanoparquet.read_int64_type = "integer64")
  expect_equal(
    read_parquet(tmp)$x,
    list(
      bit64::as.integer64(c(100, 200)),
      bit64::as.integer64(c(101, 201)),
      bit64::as.integer64(c(102, 202))
    )
  )
})

test_that("list columns of types that need a conversion (#191)", {
  skip_without("duckdb")
  n <- 3000
  # NULL lists, empty lists, NULL elements
  plain <- "[100 + i, NULL, 200 + i]"
  dict <- "[i % 3, NULL, 7]"
  sql <- paste0(
    "SELECT CASE WHEN i %% 4 = 3 THEN NULL ",
    "WHEN i %% 5 = 2 THEN []::%s[] ",
    "ELSE (%s)::%s[] END AS x FROM range(%d) t(i)"
  )
  expected <- function(vals) {
    lapply(seq_len(n) - 1, function(i) {
      if (i %% 4 == 3) NULL else if (i %% 5 == 2) double() else vals(i)
    })
  }
  exp_plain <- expected(function(i) c(100 + i, NA, 200 + i))
  exp_dict <- expected(function(i) c(i %% 3, NA, 7))
  as_num <- function(x) {
    lapply(x, function(e) if (is.null(e)) NULL else as.numeric(e))
  }

  con <- DBI::dbConnect(duckdb_driver())
  on.exit(DBI::dbDisconnect(con), add = TRUE)

  types <- c("BIGINT", "FLOAT", "DECIMAL(9,2)", "DECIMAL(18,2)")
  opts <- c(
    plain = ", DICTIONARY_COMPRESSION_RATIO_THRESHOLD -1",
    dict = ""
  )
  for (type in types) {
    for (enc in names(opts)) {
      for (rgs in c("", ", ROW_GROUP_SIZE 1024")) {
        tmp <- withr::local_tempfile(fileext = ".parquet")
        vals <- if (enc == "plain") plain else dict
        DBI::dbExecute(con, paste0(
          "COPY (", sprintf(sql, type, vals, type, n), ") ",
          "TO '", tmp, "' (FORMAT parquet", opts[[enc]], rgs, ")"
        ))
        exp <- if (enc == "plain") exp_plain else exp_dict
        info <- paste(type, enc, rgs)
        expect_equal(as_num(read_parquet(tmp)$x), exp, info = info)
        if (type == "BIGINT" && requireNamespace("bit64", quietly = TRUE)) {
          x64 <- withr::with_options(
            list(nanoparquet.read_int64_type = "integer64"),
            read_parquet(tmp)$x
          )
          expect_equal(as_num(x64), exp, info = info)
        }
      }
    }
  }
})

test_that("write and read zero columns, zero rows", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  df <- data.frame()
  write_parquet(df, tmp)
  df2 <- read_parquet(tmp)
  expect_equal(ncol(df2), 0L)
  expect_equal(nrow(df2), 0L)
  expect_equal(
    read_parquet_metadata(tmp)$file_meta_data$num_rows,
    0L
  )
})

test_that("write and read zero rows", {
  tmp <- withr::local_tempfile(fileext = ".parquet")

  df <- data.frame(
    i = integer(),
    d = double(),
    s = character(),
    l = logical()
  )
  write_parquet(df, tmp)
  df2 <- read_parquet(tmp)
  expect_equal(nrow(df2), 0L)
  expect_equal(ncol(df2), 4L)
  expect_equal(names(df2), c("i", "d", "s", "l"))
  expect_equal(
    read_parquet_metadata(tmp)$file_meta_data$num_rows,
    0L
  )
})

test_that("read file with zero-row row group (issue #162)", {
  # File has two row groups: one with 1 row and one with 0 rows.
  # The zero-row row group has no dictionary page, so data_page_offset is 0.
  # nanoparquet must not seek to offset 0 in this case.
  f <- test_path("data/diann_minimal.parquet")
  d <- read_parquet(f)
  expect_equal(nrow(d), 1L)
  expect_equal(ncol(d), 1L)
})
test_that("list elements keep their class (#191)", {
  skip_without("duckdb")
  tmp <- withr::local_tempfile(fileext = ".parquet")
  con <- DBI::dbConnect(duckdb_driver())
  on.exit(DBI::dbDisconnect(con), add = TRUE)
  DBI::dbExecute(con, paste0(
    "COPY (SELECT ",
    "[DATE '2020-01-01' + i::INT, NULL]::DATE[] AS d, ",
    "[to_timestamp(1577872800 + i * 3600), NULL]::TIMESTAMPTZ[] AS t, ",
    "[TIME '10:00:00' + INTERVAL (i) SECOND]::TIME[] AS h ",
    "FROM range(3) t(i)) TO '", tmp, "' (FORMAT parquet)"
  ))
  df <- read_parquet(tmp)
  expect_equal(
    df$d,
    lapply(0:2, function(i) as.Date(c("2020-01-01", NA)) + c(i, NA))
  )
  expect_equal(
    df$t,
    lapply(0:2, function(i) .POSIXct(c(1577872800 + i * 3600, NA), tz = "UTC"))
  )
  expect_equal(
    df$h,
    lapply(0:2, function(i) hms::hms(36000 + i))
  )
})

test_that("INT96 list column (#191)", {
  skip_without("arrow")
  tmp <- withr::local_tempfile(fileext = ".parquet")
  ts <- .POSIXct(1577872800 + 0:5 * 3600, tz = "UTC")
  elts <- list(ts[1:2], NULL, ts[3:5], ts[0], ts[6])
  arr <- arrow::Array$create(
    elts,
    type = arrow::list_of(arrow::timestamp("ms", "UTC"))
  )
  for (dict in c(TRUE, FALSE)) {
    arrow::write_parquet(
      arrow::arrow_table(x = arr),
      tmp,
      use_deprecated_int96_timestamps = TRUE,
      use_dictionary = dict,
      chunk_size = 2
    )
    expect_equal(read_parquet_schema(tmp)$type[4], "INT96")
    expect_equal(read_parquet(tmp)$x, elts)
  }
})
