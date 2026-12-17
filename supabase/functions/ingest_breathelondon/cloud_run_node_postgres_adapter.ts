import { Client } from "npm:pg@8.23.1";
import type {
  CommunitiesOptimisedDatabaseClient,
  CommunitiesOptimisedDatabaseQueryResult,
} from "./breathelondon_database.ts";
import type { CommunitiesOptimisedDatabaseConnection } from "../_shared/blondon_communities_db_config.ts";

type PgClient = InstanceType<typeof Client>;

function timeoutError(): Error & { code: string } {
  return Object.assign(
    new Error("Communities PostgreSQL client operation exceeded its deadline."),
    { code: "UK_AQ_CLIENT_TIMEOUT" },
  );
}

class NodePostgresCommunitiesDatabaseClient
  implements CommunitiesOptimisedDatabaseClient {
  private client: PgClient | null = null;
  private connected = false;
  private endPromise: Promise<void> | null = null;
  private errorHandler: ((error: unknown) => void) | null = null;

  constructor(
    private readonly connection: CommunitiesOptimisedDatabaseConnection,
  ) {}

  onError(handler: (error: unknown) => void): void {
    this.errorHandler = handler;
    if (this.client) this.attachErrorHandler(this.client);
  }

  async connect(timeoutMs: number): Promise<void> {
    if (this.connected) return;
    const client = new Client({
      host: this.connection.host,
      port: this.connection.port,
      database: this.connection.database,
      user: this.connection.user,
      password: this.connection.password,
      ssl: {
        ca: this.connection.caCertificatePem,
        rejectUnauthorized: true,
      },
      connectionTimeoutMillis: 0,
      application_name: "uk_aq_blondon_communities_ingest",
      keepAlive: true,
    });
    this.client = client;
    this.attachErrorHandler(client);
    await this.withTimeout(client.connect(), timeoutMs);
    this.connected = true;
  }

  async query<Row extends Record<string, unknown>>(
    text: string,
    values: unknown[],
    timeoutMs: number,
  ): Promise<CommunitiesOptimisedDatabaseQueryResult<Row>> {
    const client = this.client;
    if (!client || !this.connected) {
      throw new Error("Communities PostgreSQL client is not connected.");
    }
    const pending = client.query<Row>({
      text,
      values,
      queryMode: "extended",
    }) as Promise<{ rows: Row[] }>;
    const result = await this.withTimeout<{ rows: Row[] }>(pending, timeoutMs);
    return { rows: result.rows };
  }

  async end(): Promise<void> {
    if (this.endPromise) return await this.endPromise;
    const client = this.client;
    this.client = null;
    this.connected = false;
    if (!client) return;
    this.endPromise = client.end().then(() => undefined).catch(() => undefined);
    await this.endPromise;
  }

  private async withTimeout<T>(
    pending: Promise<T>,
    timeoutMs: number,
  ): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<never>((_resolve, reject) => {
      timer = setTimeout(() => {
        reject(timeoutError());
        void this.end();
      }, Math.max(0, Math.floor(timeoutMs)));
    });
    try {
      return await Promise.race([pending, timeout]);
    } finally {
      if (timer !== undefined) clearTimeout(timer);
    }
  }

  private attachErrorHandler(client: PgClient): void {
    client.on("error", (error: unknown) => {
      try {
        this.errorHandler?.(error);
      } catch {
        // A connection event must never escape as an unhandled emitter error.
      }
    });
  }
}

export function createNodePostgresCommunitiesDatabaseClient(
  connection: CommunitiesOptimisedDatabaseConnection,
): CommunitiesOptimisedDatabaseClient {
  return new NodePostgresCommunitiesDatabaseClient(connection);
}
