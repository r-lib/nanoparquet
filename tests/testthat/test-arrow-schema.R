test_that("base64", {
  x <- serialize(mtcars, connection = NULL)
  x64 <- base64_encode(x)
  expect_equal(base64_decode(x64), x)
  expect_equal(base64_decode(charToRaw(x64)), x)

  # spaces are allowed
  x64s <- paste0(
    substr(x64, 1, 1000),
    "\n ",
    substr(x64, 1001, nchar(x64))
  )
  expect_equal(base64_decode(x64s), x)

  # strings are ok as well
  expect_equal(base64_decode(base64_encode("foo")), charToRaw("foo"))

  # errors, the `expect_error()`s are included because covr dor not work
  # correctly for `expect_snapshot()`, it seems.
  expect_error(base64_encode(1:10))
  expect_error(base64_decode(1:10))
  expect_error(base64_decode("foobar;;;"))

  expect_snapshot(error = TRUE, base64_encode(1:10))
  expect_snapshot(error = TRUE, base64_decode(1:10))
  expect_snapshot(error = TRUE, base64_decode("foobar;;;"))
})

test_that("factor_bits", {
  fct <- as.factor(letters)
  mockery::stub(factor_bits, "length", 100)
  expect_equal(factor_bits(fct), 8L)
  mockery::stub(factor_bits, "length", 127)
  expect_equal(factor_bits(fct), 8L)
  mockery::stub(factor_bits, "length", 128)
  expect_equal(factor_bits(fct), 16L)
  mockery::stub(factor_bits, "length", 32767)
  expect_equal(factor_bits(fct), 16L)
  mockery::stub(factor_bits, "length", 32768)
  expect_equal(factor_bits(fct), 32L)
  mockery::stub(factor_bits, "length", 2147483647)
  expect_equal(factor_bits(fct), 32L)
  mockery::stub(factor_bits, "length", 2147483648)
  expect_equal(factor_bits(fct), 64L)
})

test_that("temporal types", {
  tmp <- withr::local_tempfile(fileext = ".parquet")
  withr::local_options(nanoparquet.write_arrow_metadata = TRUE)

  # Date
  df_date <- data.frame(x = Sys.Date())
  write_parquet(df_date, tmp)
  np <- read_arrow_schema(tmp)
  expect_snapshot({
    as.data.frame(np[["columns"]])
    np[["columns"]][["type"]]
  })

  # hms, integer
  # it is unclear if this ever comes up in practice
  df_hmsi <- data.frame(
    x = structure(0L, units = "secs", class = c("hms", "difftime"))
  )
  write_parquet(df_hmsi, tmp)
  np <- read_arrow_schema(tmp)
  expect_snapshot({
    as.data.frame(np[["columns"]])
    np[["columns"]][["type"]]
  })

  # hms, double
  df_hmsd <- data.frame(x = hms::hms(0))
  write_parquet(df_hmsd, tmp)
  np <- read_arrow_schema(tmp)
  expect_snapshot({
    as.data.frame(np[["columns"]])
    np[["columns"]][["type"]]
  })

  # difftime
  df_difftime <- data.frame(x = as.difftime(1, units = "secs"))
  write_parquet(df_difftime, tmp)
  np <- read_arrow_schema(tmp)
  expect_snapshot({
    as.data.frame(np[["columns"]])
    np[["columns"]][["type"]]
  })

  # POSIXct
  df_posixct <- data.frame(x = Sys.time())
  write_parquet(df_posixct, tmp)
  np <- read_arrow_schema(tmp)
  expect_snapshot({
    as.data.frame(np[["columns"]])
    np[["columns"]][["type"]]
  })

  # factor
  df_factor <- data.frame(x = as.factor(c("a", "a")))
  write_parquet(df_factor, tmp)
  np <- read_arrow_schema(tmp)
  expect_snapshot({
    as.data.frame(np[["columns"]])
    np[["columns"]][["type"]]
  })
})

test_that("Arrow metadata preserves POSIXct time zones (#140)", {
  tmp <- withr::local_tempfile(fileext = ".parquet")
  seconds <- c(0, 1593604800, NA_real_)
  df <- data.frame(
    utc = .POSIXct(seconds, tz = "UTC"),
    ny = .POSIXct(seconds, tz = "America/New_York"),
    local = .POSIXct(seconds, tz = "")
  )
  write_parquet(df, tmp)
  out <- read_parquet(tmp)
  expect_identical(out[["utc"]], df[["utc"]])
  expect_identical(out[["ny"]], df[["ny"]])
  expect_identical(out[["local"]], df[["utc"]])

  opts <- parquet_options(use_arrow_metadata = FALSE)
  expect_identical(read_parquet(tmp, options = opts)[["ny"]], df[["utc"]])
})

test_that("POSIXct time zones are compatible with arrow (#140)", {
  skip_if_not_installed("arrow")
  tmp <- withr::local_tempfile(fileext = ".parquet")
  df <- data.frame(id = 1L, ny = .POSIXct(0, tz = "America/New_York"))

  write_parquet(df, tmp)
  expect_identical(arrow::read_parquet(tmp, mmap = FALSE)[["ny"]], df[["ny"]])

  arrow::write_parquet(df, tmp)
  expect_identical(read_parquet(tmp, col_select = "ny")[[1]], df[["ny"]])
})

test_that("arrow-rs can read ARROW:schema (issue #152)", {
  skip_on_cran()
  skip_without_cargo()

  crate <- normalizePath(
    testthat::test_path("fixtures/arrow-rs-reader"),
    mustWork = TRUE
  )
  processx::run(
    "cargo",
    c("build", "--manifest-path", file.path(crate, "Cargo.toml")),
    error_on_status = TRUE
  )
  bin <- file.path(crate, "target", "debug", "arrow-rs-reader")

  tmp <- withr::local_tempfile(fileext = ".parquet")
  withr::local_options(nanoparquet.write_arrow_metadata = TRUE)

  write_parquet(data.frame(a = c(1, 2), b = c(3, 4)), tmp)
  result <- processx::run(bin, tmp, error_on_status = TRUE)
  expect_equal(trimws(result$stdout), "OK")
})
