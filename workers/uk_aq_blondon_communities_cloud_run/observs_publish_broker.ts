/** Trusted, per-run publisher. Candidate code receives only a bounded local publish capability. */
export function startObservsPublishBroker(connectorId: number): {
  url: string;
  secret: string;
  close: () => Promise<void>;
} {
  const project = Deno.env.get("GCP_PROJECT_ID") ||
    Deno.env.get("GOOGLE_CLOUD_PROJECT") || "";
  const configuredTopic = Deno.env.get("GCP_OBSERVS_PUBSUB_TOPIC") || "";
  const topic = configuredTopic.startsWith("projects/")
    ? configuredTopic.slice(`projects/${project}/topics/`.length)
    : configuredTopic;
  if (
    !/^[a-z][a-z0-9-]{4,62}$/.test(project) ||
    (configuredTopic.startsWith("projects/") &&
      configuredTopic !== `projects/${project}/topics/${topic}`) ||
    !/^[A-Za-z][A-Za-z0-9._~+%-]{2,254}$/.test(topic) ||
    !Number.isSafeInteger(connectorId) || connectorId < 1
  ) {
    throw new Error("The existing Pub/Sub publisher is not fully configured.");
  }
  const topicPath = `projects/${project}/topics/${topic}`;
  const secret = crypto.randomUUID() + crypto.randomUUID();
  const encoder = new TextEncoder();
  let admitted = 0;
  const server = Deno.serve(
    { hostname: "127.0.0.1", port: 0, onListen() {} },
    async (request) => {
      if (
        request.method !== "POST" ||
        new URL(request.url).pathname !== "/publish" ||
        request.headers.get("x-uk-aq-broker-secret") !== secret ||
        request.headers.get("content-type") !== "application/json"
      ) {
        return new Response(null, { status: 403 });
      }
      const body = request.body?.getReader();
      if (!body) return new Response(null, { status: 400 });
      const chunks: Uint8Array[] = [];
      let size = 0;
      while (true) {
        const next = await body.read();
        if (next.done) break;
        size += next.value.length;
        if (size > 524288) {
          await body.cancel();
          return new Response(null, { status: 413 });
        }
        chunks.push(next.value);
      }
      const bytes = new Uint8Array(size);
      let offset = 0;
      for (const chunk of chunks) {
        bytes.set(chunk, offset);
        offset += chunk.length;
      }
      let input: unknown;
      try {
        input = JSON.parse(new TextDecoder().decode(bytes));
      } catch {
        return new Response(null, { status: 400 });
      }
      const rows = (input as { rows?: unknown })?.rows;
      if (
        !Array.isArray(rows) || rows.length < 1 || rows.length > 500 ||
        admitted + rows.length > 100000 ||
        !rows.every((row) =>
          row && typeof row === "object" &&
          Object.keys(row).every((key) =>
            [
              "connector_id",
              "timeseries_id",
              "observed_at",
              "value",
              "value_float8_hex",
              "status",
            ].includes(key)
          ) &&
          row.connector_id === connectorId &&
          Number.isSafeInteger(row.timeseries_id) && row.timeseries_id > 0 &&
          typeof row.observed_at === "string" &&
          !Number.isNaN(Date.parse(row.observed_at)) &&
          (row.value === null ||
            typeof row.value === "number" && Number.isFinite(row.value)) &&
          (row.value_float8_hex == null ||
            typeof row.value_float8_hex === "string" &&
              /^[0-9a-f]{16}$/.test(row.value_float8_hex)) &&
          (row.status === null ||
            typeof row.status === "string" && row.status.length <= 80)
        )
      ) {
        return new Response(null, { status: 400 });
      }
      // Reserve before any await so concurrent requests cannot exceed the run cap.
      admitted += rows.length;
      const tokenResponse = await fetch(
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
        { headers: { "Metadata-Flavor": "Google" }, redirect: "error" },
      );
      if (!tokenResponse.ok) return new Response(null, { status: 502 });
      const token = (await tokenResponse.json()).access_token;
      if (typeof token !== "string" || !token) {
        return new Response(null, {
          status: 502,
        });
      }
      const messages = rows.map((row) => ({
        data: btoa(String.fromCharCode(...encoder.encode(JSON.stringify(row)))),
        attributes: {
          connector_id: String(connectorId),
          timeseries_id: String(row.timeseries_id),
          observed_at: row.observed_at,
        },
      }));
      const response = await fetch(
        `https://pubsub.googleapis.com/v1/${topicPath}:publish`,
        {
          method: "POST",
          redirect: "error",
          headers: {
            Authorization: `Bearer ${token}`,
            "Content-Type": "application/json",
          },
          body: JSON.stringify({ messages }),
        },
      );
      if (!response.ok) return new Response(null, { status: 502 });
      const result = await response.json();
      if (
        !Array.isArray(result?.messageIds) ||
        result.messageIds.length !== rows.length
      ) {
        return new Response(null, { status: 502 });
      }
      return Response.json({ published: rows.length });
    },
  );
  const port = (server.addr as Deno.NetAddr).port;
  return {
    url: `http://127.0.0.1:${port}/publish`,
    secret,
    close: () => server.shutdown(),
  };
}
