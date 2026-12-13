ALTER TABLE `alerts.events` SET (
  'key.format' = 'avro-registry',
  'value.format' = 'avro-registry',
  'value.fields-include' = 'except-key'
);
