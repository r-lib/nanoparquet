# Changelog

## nanoparquet (development version)

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now reads dictionary encoded list columns correctly when the file has
  more than one row group
  ([\#190](https://github.com/r-lib/nanoparquet/issues/190)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now reads list columns correctly if their elements need a conversion:
  `INT64`, `INT96`, `FLOAT`, decimals, `FLOAT16`, UUIDs and binary
  values. Previously it returned wrong values for these, without an
  error ([\#191](https://github.com/r-lib/nanoparquet/issues/191)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now keeps the class of list elements, e.g. lists of dates, times and
  timestamps are now read as lists of `Date`, `hms` and `POSIXct`
  vectors, and the elements of `TIME` and `TIMESTAMP` lists are
  converted to seconds. Missing values in `integer64` lists are now
  `integer64` `NA` values
  ([\#191](https://github.com/r-lib/nanoparquet/issues/191)).

- [`read_parquet_metadata()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_metadata.md),
  [`read_parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_schema.md),
  [`read_parquet_info()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_info.md),
  [`read_parquet_pages()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_pages.md)
  and
  [`read_parquet_page()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_page.md)
  no longer allocate memory in proportion to the number of rows in the
  file ([\#188](https://github.com/r-lib/nanoparquet/issues/188)).

- [`parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/parquet_schema.md)
  now uses the `is_adjusted_to_utc` parameter for `TIME` and `TIMESTAMP`
  types, instead of `is_adjusted_utc`. (There is a fallback to old name,
  so existing code does not fail.) Also,
  [`read_parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_schema.md)
  now prints the parameters of `TIME` and `TIMESTAMP` types correctly
  ([@m-muecke](https://github.com/m-muecke),
  [\#184](https://github.com/r-lib/nanoparquet/issues/184)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  no longer crashes on dictionary encoded `DECIMAL` columns stored as
  `INT32` or `INT64`, if all values are missing in a row group
  ([@m-muecke](https://github.com/m-muecke),
  [\#192](https://github.com/r-lib/nanoparquet/issues/192)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now reads ordered factors as ordered factors
  ([@m-muecke](https://github.com/m-muecke),
  [\#175](https://github.com/r-lib/nanoparquet/issues/175)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now reads large `INT64` values in `DELTA_BINARY_PACKED` encoded
  columns correctly. Previously their bits above position 32 were lost
  ([@m-muecke](https://github.com/m-muecke),
  [\#173](https://github.com/r-lib/nanoparquet/issues/173)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now reads `DELTA_BINARY_PACKED` encoded `INT64` columns correctly if
  their miniblocks have more than 32 values, e.g. in files from pyarrow
  and version 2 files from DuckDB. Previously it returned wrong values
  from the 34th value on, without an error
  ([@colin-ww](https://github.com/colin-ww),
  [\#195](https://github.com/r-lib/nanoparquet/issues/195)).

- [`read_parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_schema.md)
  and
  [`parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/parquet_schema.md)
  now print `DECIMAL` types as `DECIMAL(precision, scale)`, the same as
  Arrow and SQL. Previously the scale came first
  ([@m-muecke](https://github.com/m-muecke),
  [\#176](https://github.com/r-lib/nanoparquet/issues/176)).

- [`read_parquet_metadata()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_metadata.md)
  now identifies the `LZ4_RAW` compression codec
  ([@m-muecke](https://github.com/m-muecke),
  [\#189](https://github.com/r-lib/nanoparquet/issues/189)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  no longer fails on
  [`bit64::integer64`](https://bit64.r-lib.org/reference/bit64-package.html)
  columns with missing values ([@m-muecke](https://github.com/m-muecke),
  [\#179](https://github.com/r-lib/nanoparquet/issues/179)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  no longer overflows a buffer when it uses ZSTD compression with
  version 2 data pages (`write_data_page_version = 2`)
  ([@m-muecke](https://github.com/m-muecke),
  [\#172](https://github.com/r-lib/nanoparquet/issues/172)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now writes correct min/max statistics for numeric columns that span
  multiple pages ([@m-muecke](https://github.com/m-muecke),
  [\#174](https://github.com/r-lib/nanoparquet/issues/174)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now writes column orders to the file metadata, so Arrow and other
  readers that require them use the min/max statistics
  ([@m-muecke](https://github.com/m-muecke),
  [\#182](https://github.com/r-lib/nanoparquet/issues/182)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now writes min/max statistics for logical columns
  ([@m-muecke](https://github.com/m-muecke),
  [\#181](https://github.com/r-lib/nanoparquet/issues/181)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now uses ZSTD compression level 3 by default, as documented
  ([@m-muecke](https://github.com/m-muecke),
  [\#177](https://github.com/r-lib/nanoparquet/issues/177)).

## nanoparquet 0.5.2

CRAN release: 2026-09-16

- The default row group size (`num_rows_per_row_group` option) is now
  122,880 rows, the same as DuckDB’s default
  ([\#168](https://github.com/r-lib/nanoparquet/issues/168)).

- nanoparquet now compiles with clang 23.

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now reads missing values correctly when `col_select` selects a subset
  of the columns, or reorders them
  ([\#170](https://github.com/r-lib/nanoparquet/issues/170)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now works correctly when selecting list columns in `col_select`, by
  name or position.

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now writes correct min/max statistics for dictionary encoded `POSIXct`
  and `difftime` columns
  ([\#169](https://github.com/r-lib/nanoparquet/issues/169)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  no longer crashes when writing optional columns whose data size causes
  more Parquet pages to be allocated than there are rows
  ([\#147](https://github.com/r-lib/nanoparquet/issues/147)).

- `write_parquet(file = ":stdout:")` now produces correct output on
  Windows. Previously the standard output stream was in text mode, so
  newline bytes were translated to CRLF, corrupting the binary Parquet
  output.

## nanoparquet 0.5.1

CRAN release: 2026-04-20

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now supports writing to the standard output stream, via
  `file = ":stdout:"`. Example usage from the command line, with `R` or
  `Rscript`:

      R -s -e 'nanoparquet::write_parquet(mtcars, ":stdout:")' > mtcars.parquet
      Rscript --quiet -e 'nanoparquet::write_parquet(mtcars, ":stdout:")' > mtcars.parquet

- nanoparquet now supports
  [`bit64::integer64`](https://bit64.r-lib.org/reference/bit64-package.html)
  columns ([\#153](https://github.com/r-lib/nanoparquet/issues/153)):

  - [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
    now writes
    [`bit64::integer64`](https://bit64.r-lib.org/reference/bit64-package.html)
    columns to INT64 Parquet columns. Similarly,
    [`infer_parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/infer_parquet_schema.md)
    also supports
    [`bit64::integer64`](https://bit64.r-lib.org/reference/bit64-package.html)
    columns.

  - [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
    and
    [`read_parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_schema.md)
    now have a `read_int64_type` option in
    [`parquet_options()`](https://nanoparquet.r-lib.org/dev/reference/parquet_options.md)
    to control how INT64 columns are read. Set it to `"integer64"` or
    `"bit64::integer64"` to read them as
    [`bit64::integer64`](https://bit64.r-lib.org/reference/bit64-package.html)
    vectors instead of the default `"double"`.

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now returns `BYTE_ARRAY` and `FIXED_LEN_BYTE_ARRAY` columns (without a
  string/UUID/decimal annotation) as
  [`blob::blob`](https://blob.tidyverse.org/reference/blob.html) objects
  instead of plain lists of raw vectors.
  [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now also accepts
  [`blob::blob`](https://blob.tidyverse.org/reference/blob.html) columns
  ([\#115](https://github.com/r-lib/nanoparquet/issues/115)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  can now read empty data frames (zero rows) written by the arrow
  package ([\#160](https://github.com/r-lib/nanoparquet/issues/160)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  can now read Parquet files that have zero-row row groups without
  dictionary pages
  ([\#162](https://github.com/r-lib/nanoparquet/issues/162)).

## nanoparquet 0.5.0

CRAN release: 2026-04-11

- [`append_parquet()`](https://nanoparquet.r-lib.org/dev/reference/append_parquet.md)
  now gives a clear error when appending data with missing values (`NA`)
  to a column that was written as `REQUIRED` (i.e. non-nullable)
  ([\#146](https://github.com/r-lib/nanoparquet/issues/146)).

- [`append_parquet()`](https://nanoparquet.r-lib.org/dev/reference/append_parquet.md)
  now creates a new file if `file` does not exist
  ([\#155](https://github.com/r-lib/nanoparquet/issues/155)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now correctly reads `DECIMAL` values stored as `FIXED_LEN_BYTE_ARRAY`
  with a byte length greater than 8 (e.g. 128-bit decimals)
  ([\#148](https://github.com/r-lib/nanoparquet/issues/148)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now sets the `definition_level_encoding` and
  `repetition_level_encoding` fields in data page headers to `RLE` for
  all columns, fixing an interoperability issue with the Apache Parquet
  Java library ([\#98](https://github.com/r-lib/nanoparquet/issues/98)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now writes the `ARROW:schema` metadata with correct flatbuffer
  alignment, fixing an interoperability issue with the Rust arrow-rs
  parquet reader
  ([\#152](https://github.com/r-lib/nanoparquet/issues/152)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now reads logical (BOOLEAN) columns correctly when the column spans
  multiple data pages
  ([\#142](https://github.com/r-lib/nanoparquet/issues/142)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now writes files larger than 4 GB correctly. File offsets and column
  sizes were stored as 32-bit integers and overflowed, producing corrupt
  Parquet files that could not be read back
  ([\#143](https://github.com/r-lib/nanoparquet/issues/143)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now handles data frames with zero rows correctly, including
  zero-column data frames
  ([\#138](https://github.com/r-lib/nanoparquet/issues/138)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  no longer crashes when reading a Parquet file with zero columns
  ([\#138](https://github.com/r-lib/nanoparquet/issues/138)).

- nanoparquet now supports Parquet `LIST` columns:

  - [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
    can write R list columns whose elements are integer, double, or
    character vectors. `NULL` entries encode a missing list, `NA` values
    inside an element vector encode a missing element, and zero-length
    vectors encode an empty list.

  - [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
    can read `LIST` columns with any supported scalar element type. All
    four combinations of optional/required outer list and
    optional/required element are supported, for both data page version
    1 and version 2.

  - [`parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/parquet_schema.md)
    accepts `list("LIST", element = <type>)` to specify a `LIST` column
    type explicitly.

  - [`infer_parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/infer_parquet_schema.md)
    and
    [`read_parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_schema.md)
    report list columns with `r_type` `list(...)`, e.g. `list(double)`
    or `list(list(character))`, etc.

  - Dictionary encoding (`RLE_DICTIONARY`) is supported for `LIST`
    columns.

## nanoparquet 0.4.3

CRAN release: 2025-12-17

- No user visible changes.

## nanoparquet 0.4.2

CRAN release: 2025-02-22

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now does not fail when writing files with a zero-length first page
  ([\#122](https://github.com/r-lib/nanoparquet/issues/122)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  can now read Parquet files that do not contain the dictionary page
  offset in their metadata. Polars creates such files
  ([\#132](https://github.com/r-lib/nanoparquet/issues/132)).

## nanoparquet 0.4.1

CRAN release: 2025-02-10

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now correctly converts double `Date` columns to integer columns
  ([@eitsupi](https://github.com/eitsupi),
  [\#116](https://github.com/r-lib/nanoparquet/issues/116)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now correctly reads `FLOAT` columns from files with multiple row
  groups.

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now correctly reads Parquet files that have column chunks with both
  dictionary encoded and not dictionary encoded pages
  ([\#110](https://github.com/r-lib/nanoparquet/issues/110)).

## nanoparquet 0.4.0

CRAN release: 2025-01-29

- API changes:

  - [`parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/parquet_schema.md)
    is now called
    [`read_parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_schema.md).
    The new
    [`parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/parquet_schema.md)
    function falls back to
    [`read_parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_schema.md)
    if it is called with a single string argument, with a warning.

  - [`parquet_info()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_info.md)
    is now called
    [`read_parquet_info()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_info.md).
    `parquet_info(` still works for now, with a warning.

  - [`parquet_metadata()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_metadata.md)
    is now called
    [`read_parquet_metadata()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_metadata.md).
    [`parquet_metadata()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_metadata.md)
    still works, with a warning.

  - [`parquet_column_types()`](https://nanoparquet.r-lib.org/dev/reference/parquet_column_types.md)
    is now deprecated, and issues a warning. Use
    [`read_parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_schema.md)
    or the new
    [`infer_parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/infer_parquet_schema.md)
    function instead.

- Other improvements:

  - The new
    [`parquet_schema()`](https://nanoparquet.r-lib.org/dev/reference/parquet_schema.md)
    function creates a Parquet schema from scratch. You can use this
    schema as the new `schema` argument of
    [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md),
    to specify how the columns of a data frame should be mapped to
    Parquet types.

  - New
    [`append_parquet()`](https://nanoparquet.r-lib.org/dev/reference/append_parquet.md)
    function to append a data frame to an existing Parquet file.

  - New `col_select` argument for
    [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
    to read a subset of columns from a Parquet file.

  - [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
    can now write multiple row groups. By default it puts at most 10
    million rows into a single row group. You can choose the row groups
    manually with the `row_groups` argument.

  - [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
    now writes minimum and maximum values per row group for most types.
    See `?parquet_options()` for turning this off. It also writes out
    the number of non-missing values.

  - Newly supported type conversions in
    [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
    via the schema argument:

    - `integer` to `INT64`,
    - `integer` to `INT96`,
    - `double` to `INT96`,
    - `double` to `FLOAT`,
    - `character` to `BYTE_ARRAY`,
    - `character` to `FIXED_LEN_BYTE_ARRAY`,
    - `character` to `ENUM`,
    - `factor` to `ENUM`.
    - `integer` to `DECIMAL`, `INT32`,
    - `integer` to `DECIMAL`, `INT64`,
    - `double` to `DECIMAL`, `INT32`,
    - `double` to `DECIMAL`, `INT64`,
    - `integer` to `INT(8, *)`, `INT(16, *)`, `INT(32, signed)`,
    - `double` to `INT(*, *)`,
    - `character` to `UUID`,
    - `double` to `FLOAT16`,
    - `list` of `raw` vectors to `BYTE_ARRAY`,
    - `list` of `raw` vectors to `FIXED_LEN_BYTE_ARRAY`.

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  can now write version 2 data pages. The default is still version 1,
  but it might change in the future.

- `write_parquet(file = ":raw:")` now works correctly for larger data
  frames ([\#77](https://github.com/r-lib/nanoparquet/issues/77)).

- New `compression_level` option to select the compression level
  manually. See
  [`?parquet_options`](https://nanoparquet.r-lib.org/dev/reference/parquet_options.md)
  for details. ([\#91](https://github.com/r-lib/nanoparquet/issues/91)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  can now read from an R connection
  ([\#71](https://github.com/r-lib/nanoparquet/issues/71)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now reads `DECIMAL` values correctly from `INT32` and `INT64` columns
  if their `scale` is not zero.

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now reads `JSON` columns as character vectors, as documented.

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now reads the `FLOAT16` logical type as a real (double) vector.

- The `class` argument of
  [`parquet_options()`](https://nanoparquet.r-lib.org/dev/reference/parquet_options.md)
  and the `nanoparquet.class` option now work again
  ([\#104](https://github.com/r-lib/nanoparquet/issues/104)).

## nanoparquet 0.3.1

CRAN release: 2024-07-01

- This version fixes a
  [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  crash ([\#73](https://github.com/r-lib/nanoparquet/issues/73)).

## nanoparquet 0.3.0

CRAN release: 2024-06-17

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  type mapping changes:

  - The `STRING` logical type and the `UTF8` converted type are still
    read as a character vector, but `BYTE_ARRAY` types without a
    converted or logical types are not any more, and are read as a list
    of raw vectors. Missing values are indicated as `NULL` values.
  - The `DECIMAL` converted type is read as a `REALSXP` now, even if its
    type is `FIXED_LEN_BYTE_ARRAY`. (Not just if it is `BYTE_ARRAY`).
  - The `UUID` logical type is now read as a character vector, formatted
    as `00112233-4455-6677-8899-aabbccddeeff`.
  - `BYTE_ARRAY` and `FIXED_LEN_BYTE_ARRAY` types without logical or
    converted types; or with unsupported ones: `FLOAT16`, `INTERVAL`;
    are now read into a list of raw vectors. Missing values are denoted
    by `NULL`.

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now automatically uses dictionary encoding for columns that have many
  repeated values. Only the first 10k rows are used to decide if
  dictionary will be used or not. Similarly, logical columns are written
  in RLE encoding if they contain runs of repeated values. `NA` values
  are ignored when selecting the encoding
  ([\#18](https://github.com/r-lib/nanoparquet/issues/18)).

- [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  can now write a data frame to a memory buffer, returned as a raw
  vector, if the special `":raw:"` filename is used
  ([\#31](https://github.com/r-lib/nanoparquet/issues/31)).

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  can now read Parquet files with V2 data pages
  ([\#37](https://github.com/r-lib/nanoparquet/issues/37)).

- Both
  [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  and
  [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  now support GZIP and ZSTD compressed Parquet files.

- [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  now supports the `RLE` encoding for `BOOLEAN` columns and also
  supports the `DELTA_BINARY_PACKED`, `DELTA_LENGTH_BYTE_ARRAY`,
  `DELTA_BYTE_ARRAY` and `BYTE_STREAM_SPLIT` encodings.

- The `parquet_columns()` function is now called
  [`parquet_column_types()`](https://nanoparquet.r-lib.org/dev/reference/parquet_column_types.md)
  and it can now map the column types of a data frame to Parquet types.

- [`parquet_info()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_info.md),
  [`parquet_metadata()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet_metadata.md)
  and
  [`parquet_column_types()`](https://nanoparquet.r-lib.org/dev/reference/parquet_column_types.md)
  now work if the `created_by` metadata field is unset.

- New
  [`parquet_options()`](https://nanoparquet.r-lib.org/dev/reference/parquet_options.md)
  function that you can use to set nanoparquet options for a single
  [`read_parquet()`](https://nanoparquet.r-lib.org/dev/reference/read_parquet.md)
  or
  [`write_parquet()`](https://nanoparquet.r-lib.org/dev/reference/write_parquet.md)
  call.

## nanoparquet 0.2.0

CRAN release: 2024-05-30

- First release on CRAN. It contains the Parquet reader from
  <https://github.com/hannes/miniparquet>, a Parquet writer, functions
  to read Parquet metadata, and many improvements.
