-- The importer owns its staging table. The receipt is created separately by the builder.
CREATE ROLE IF NOT EXISTS demo_importer WITH LOGIN = true AND PASSWORD = 'local-importer';
GRANT CREATE ON KEYSPACE release_demo TO demo_importer;
