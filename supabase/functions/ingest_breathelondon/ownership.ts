// Legacy admission uses the same durable owner as the scheduler and Worker.
export async function legacyCommunitiesOwner(
  ownerControlUrl: string | undefined,
  upstreamSecret: string | undefined,
): Promise<boolean> {
  // Existing revisions retain current ownership until the operator installs the gate.
  if (ownerControlUrl === undefined || ownerControlUrl === "") return true;
  if (!upstreamSecret) return false;
  try {
    const url = new URL(ownerControlUrl);
    if (url.protocol !== "https:" || url.username || url.password ||
        url.search || url.hash || url.pathname !== "/communities/owner") return false;
    const response = await fetch(url, {
      headers: { "x-uk-aq-upstream-auth": upstreamSecret },
      cache: "no-store",
      redirect: "error",
      signal: AbortSignal.timeout(5000),
    });
    return response.ok && (await response.json()).owner === "cloud_run";
  } catch {
    return false;
  }
}
