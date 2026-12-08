-- Fictional logins for the loopback-only, disposable Compose fixture.
CREATE KEYSPACE IF NOT EXISTS release_demo
  WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1};
CREATE ROLE IF NOT EXISTS demo_builder WITH LOGIN = true AND PASSWORD = 'local-builder';
CREATE ROLE IF NOT EXISTS demo_worker WITH LOGIN = true AND PASSWORD = 'local-worker';
GRANT CREATE ON KEYSPACE release_demo TO demo_builder;
GRANT SELECT ON KEYSPACE release_demo TO demo_worker;
GRANT MODIFY ON KEYSPACE release_demo TO demo_worker;
