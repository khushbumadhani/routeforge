import { NextResponse } from "next/server";

export async function POST(request: Request): Promise<Response> {
  const gatewayUrl =
    process.env.GATEWAY_INTERNAL_URL ?? "http://localhost:9000";
  const requestBody = await request.text();
  const headers = new Headers({
    "Content-Type": request.headers.get("Content-Type") ?? "application/json",
    Accept: request.headers.get("Accept") ?? "*/*",
    "Cache-Control": "no-store",
  });
  const authorization = request.headers.get("Authorization");
  if (authorization) {
    headers.set("Authorization", authorization);
  }

  let gatewayResponse: Response;
  try {
    gatewayResponse = await fetch(`${gatewayUrl}/v1/chat/completions`, {
      method: "POST",
      headers,
      body: requestBody,
      cache: "no-store",
    });
  } catch (error) {
    if (!(error instanceof TypeError)) {
      throw error;
    }

    return NextResponse.json(
      {
        error: {
          message: "Gateway is unavailable",
          type: "upstream_error",
          code: "gateway_unavailable",
        },
      },
      {
        status: 502,
        headers: { "Cache-Control": "no-store" },
      },
    );
  }

  const responseHeaders = new Headers({
    "Cache-Control": "no-store",
  });
  const contentType = gatewayResponse.headers.get("Content-Type");
  if (contentType) {
    responseHeaders.set("Content-Type", contentType);
  }
  const selectedBackend = gatewayResponse.headers.get("X-RouteForge-Backend");
  if (selectedBackend) {
    responseHeaders.set("X-RouteForge-Backend", selectedBackend);
  }
  const retryAfter = gatewayResponse.headers.get("Retry-After");
  if (retryAfter) {
    responseHeaders.set("Retry-After", retryAfter);
  }

  return new Response(gatewayResponse.body, {
    status: gatewayResponse.status,
    headers: responseHeaders,
  });
}
