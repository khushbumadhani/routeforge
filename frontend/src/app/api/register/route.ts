import { NextResponse } from "next/server";

export async function POST(request: Request) {
  const gatewayUrl =
    process.env.GATEWAY_INTERNAL_URL ?? "http://localhost:9000";
  const requestBody = await request.text();

  let gatewayResponse: Response;
  try {
    gatewayResponse = await fetch(`${gatewayUrl}/v1/tenants/register`, {
      method: "POST",
      headers: {
        "Content-Type": request.headers.get("Content-Type") ?? "application/json",
      },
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
          message: "Registration service is unavailable",
          type: "upstream_error",
          code: "registration_service_unavailable",
        },
      },
      {
        status: 502,
        headers: { "Cache-Control": "no-store" },
      },
    );
  }

  const responseBody: unknown = await gatewayResponse.json();
  return NextResponse.json(responseBody, {
    status: gatewayResponse.status,
    headers: { "Cache-Control": "no-store" },
  });
}
