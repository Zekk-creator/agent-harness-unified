-- Final output is rendered at the authorized API boundary from harness_runs.
UPDATE harness_run_events
SET data_json = data_json - 'output'
WHERE event = 'run.completed' AND data_json ? 'output';

-- Older tool errors could retain arguments already redacted in the output.
UPDATE harness_run_events
SET data_json = data_json - 'error'
WHERE event = 'tool.completed' AND jsonb_typeof(data_json -> 'error') = 'string';
