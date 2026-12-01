-- Completeness: control totals vs landed vs rejected, per live producer run and per history file.
SELECT scope, unit, status, expected_rows, landed_rows, delivery_errors, expected_rejected, rejected_rows
FROM etf_surveillance.etf.etf_completeness ORDER BY scope, unit;
