ALTER TABLE `metrics.aggregated.scalar`
MODIFY WATERMARK FOR window_end AS window_end - INTERVAL '30' SECOND;
