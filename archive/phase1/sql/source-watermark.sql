ALTER TABLE `telemetry.validated`
MODIFY WATERMARK FOR ts_device AS ts_device - INTERVAL '30' SECOND;
