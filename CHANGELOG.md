# Change Log
All notable changes to this project will be documented in this file.
This project adheres to [Semantic Versioning](http://semver.org/).

## [Unreleased]
### Changed
- With `DF_SCRIPTING_DISABLE=all`, client options other than plain values (functions, HTTP handlers, request options, key file paths) and credentials with a `file`, `executable` or `certificate` credential source are refused (503).

## [0.2.2] - 2026-11-18
- Table filters with unparenthesized AND/OR (for example `a='x' OR b='y'`) parse correctly.

## 1.0.0

df-bigquery created