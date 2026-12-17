import {
  installCommunitiesOptimisedDatabaseClientFactory,
  resolveCommunitiesDatabaseTransactionMode,
} from "./breathelondon_database.ts";

if (resolveCommunitiesDatabaseTransactionMode() === "optimised") {
  const { createNodePostgresCommunitiesDatabaseClient } = await import(
    "./cloud_run_node_postgres_adapter.ts"
  );
  installCommunitiesOptimisedDatabaseClientFactory(
    createNodePostgresCommunitiesDatabaseClient,
  );
}

await import("./index.ts");
