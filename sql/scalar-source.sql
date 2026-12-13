ALTER TABLE `metrics.aggregated.scalar` SET (
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'value.fields-include' = 'except-key',
  'scan.startup.mode' = 'latest-offset'
);
