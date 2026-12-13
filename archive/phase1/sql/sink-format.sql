ALTER TABLE `metrics.aggregated`
SET (
  'changelog.mode' = 'append',
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'key.fields-prefix' = 'key_',
  'value.fields-include' = 'except-key',
  'key.avro-registry.id-encoding' = 'payload',
  'value.avro-registry.id-encoding' = 'payload'
);
