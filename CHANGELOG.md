# Change Log
All notable changes to this project will be documented in this file.
This project adheres to [Semantic Versioning](http://semver.org/).

## [Unreleased]
### Changed
- Filter values, including values from `params`, are bound as query parameters. The no-argument functions `CURRENT_DATE()`, `CURRENT_DATETIME()`, `CURRENT_TIME()`, `CURRENT_TIMESTAMP()` and `GENERATE_UUID()` can be used as filter values, with or without parentheses around them.
- Each term of `order` names a table field, or the alias of an aggregate the request selects (such as `COUNT_ALL`), optionally in backticks, followed by an optional `ASC`/`DESC` and an optional `NULLS FIRST`/`NULLS LAST`. An unknown field returns 400.
- The client filter and the role's record filter are applied as separate groups, for requests by filter and by id. A filter with unbalanced parentheses returns 400.
- Updates and deletes by filter return 400 when the `filter` adds no condition, for example when it is blank or not a string.
- Filter parsing matches the SQL database connectors, including function calls in conditions and `(a = 1 AND b = 2)`.
- With `DF_SCRIPTING_DISABLE=all`, client options other than plain values (functions, HTTP handlers, request options, key file paths) and credentials with a `file`, `executable` or `certificate` credential source are refused (503).

## [0.2.2] - 2026-11-18
- Table filters with unparenthesized AND/OR (for example `a='x' OR b='y'`) parse correctly.

## 1.0.0

df-bigquery created