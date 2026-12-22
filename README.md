# df-bigquery
DreamFactory Google Cloud BigQuery Service

This code is governed by a commercial license. To use it, you must follow refer to the LICENSE file.

## Turning off all scripting

With `DF_SCRIPTING_DISABLE=all` (or `true`, `1`, `yes`, `on`), a BigQuery service:

- accepts only these client options: `apiEndpoint`, `authCacheOptions`, `location`, `projectId`, `quotaProject`,
  `requestTimeout`, `retries`, `returnInt64AsObject`, `scopes`, `suppressKeyFileNotice`, `universeDomain`. Other
  options, such as functions, HTTP handlers, request options and key file paths, are refused;
- does not accept credentials whose `credential_source` reads a local file or runs a program (`file`, `executable`,
  `certificate`). Service account keys and URL credential sources work as before.

Both are checked when the configuration is saved and when the service connects, and answer 503. With the setting
unset, or naming only some engines, BigQuery services work as before.
