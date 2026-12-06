"use client";

import Link from "next/link";
import { type FormEvent, useState } from "react";

type ChatRequest = {
  model: string;
  stream: boolean;
  messages: Array<{ role: "user"; content: string }>;
};

async function readStream(
  response: Response,
  onUpdate: (value: string) => void,
): Promise<string> {
  if (!response.body) {
    return "The response did not contain a body.";
  }

  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  let output = "";
  let buffer = "";

  function appendEvent(event: string) {
    const data = event
      .split(/\r?\n/)
      .filter((line) => line.startsWith("data:"))
      .map((line) => line.slice(5).trimStart())
      .join("\n");

    if (!data || data === "[DONE]") {
      return;
    }

    const chunk: {
      choices?: Array<{ delta?: { content?: unknown } }>;
    } = JSON.parse(data);
    const content = chunk.choices?.[0]?.delta?.content;
    if (typeof content === "string") {
      output += content;
      onUpdate(output);
    }
  }

  while (true) {
    const { done, value } = await reader.read();
    buffer += decoder.decode(value, { stream: !done });
    const events = buffer.split(/\r?\n\r?\n/);
    buffer = events.pop() ?? "";
    events.forEach(appendEvent);

    if (done) {
      if (buffer.trim()) {
        appendEvent(buffer);
      }
      return output || "The response did not contain any text.";
    }
  }
}

export default function PlaygroundPage() {
  const [apiKey, setApiKey] = useState("");
  const [prompt, setPrompt] = useState("");
  const [stream, setStream] = useState(true);
  const [isSending, setIsSending] = useState(false);
  const [requestPreview, setRequestPreview] = useState("");
  const [responseText, setResponseText] = useState("");
  const [responseStatus, setResponseStatus] = useState<number | null>(null);
  const [selectedBackend, setSelectedBackend] = useState<string | null>(null);
  const [errorMessage, setErrorMessage] = useState("");

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setIsSending(true);
    setErrorMessage("");
    setResponseText("");
    setResponseStatus(null);
    setSelectedBackend(null);

    const requestBody: ChatRequest = {
      model: "llama3.1:latest",
      stream,
      messages: [{ role: "user", content: prompt.trim() }],
    };
    setRequestPreview(
      JSON.stringify(
        {
          method: "POST",
          path: "/v1/chat/completions",
          headers: {
            Authorization: "Bearer [hidden]",
            "Content-Type": "application/json",
          },
          body: requestBody,
        },
        null,
        2,
      ),
    );

    try {
      const response = await fetch("/api/chat", {
        method: "POST",
        headers: {
          Authorization: `Bearer ${apiKey.trim()}`,
          "Content-Type": "application/json",
        },
        body: JSON.stringify(requestBody),
      });
      setResponseStatus(response.status);
      setSelectedBackend(response.headers.get("X-RouteForge-Backend"));

      const contentType = response.headers.get("Content-Type") ?? "";
      if (contentType.includes("text/event-stream")) {
        await readStream(response, setResponseText);
      } else {
        const body = await response.text();
        try {
          const parsed: unknown = JSON.parse(body);
          if (parsed && typeof parsed === "object" && "choices" in parsed) {
            const choices = (
              parsed as {
                choices?: Array<{ message?: { content?: unknown } }>;
              }
            ).choices;
            const content = choices?.[0]?.message?.content;
            if (typeof content === "string") {
              setResponseText(content);
              return;
            }
          }
          setResponseText(JSON.stringify(parsed, null, 2));
        } catch {
          setResponseText(body || "The gateway returned an empty response.");
        }
      }
    } catch {
      setErrorMessage(
        "Could not reach the gateway. Check that the services are running.",
      );
    } finally {
      setIsSending(false);
    }
  }

  return (
    <main className="portal-shell">
      <header className="topbar">
        <Link className="brand" href="/" aria-label="RouteForge home">
          <span className="brand-mark">R</span>
          <span>routeforge</span>
        </Link>
        <Link className="topbar-link" href="/">
          Back to registration
        </Link>
      </header>

      <section className="playground-intro">
        <span className="card-kicker">REQUEST PLAYGROUND</span>
        <h1>
          Try the <span>gateway.</span>
        </h1>
        <p>
          Send an OpenAI-compatible chat request and inspect the response.
          Your API key is sent securely through the RouteForge web app.
        </p>
      </section>

      <div className="playground-grid">
        <section className="playground-card" aria-labelledby="request-title">
          <div className="playground-card-heading">
            <div>
              <span className="card-kicker">CONFIGURE</span>
              <h2 id="request-title">Chat request</h2>
            </div>
            <span className="method-badge">POST</span>
          </div>

          <form className="playground-form" onSubmit={handleSubmit}>
            <label htmlFor="api-key">Tenant API key</label>
            <input
              autoComplete="off"
              id="api-key"
              onChange={(event) => setApiKey(event.target.value)}
              placeholder="Paste the key you received at registration"
              required
              type="password"
              value={apiKey}
            />
            <span className="field-hint">
              The key is used for this request only and is not saved by the page.
            </span>

            <label htmlFor="chat-prompt">Message</label>
            <textarea
              id="chat-prompt"
              onChange={(event) => setPrompt(event.target.value)}
              placeholder="Ask Llama 3.1 something..."
              required
              rows={5}
              value={prompt}
            />

            <label className="stream-option" htmlFor="stream-response">
              <input
                checked={stream}
                id="stream-response"
                onChange={(event) => setStream(event.target.checked)}
                type="checkbox"
              />
              <span>Stream response chunks</span>
            </label>

            {errorMessage && (
              <p className="form-error" role="alert">
                {errorMessage}
              </p>
            )}

            <button
              className="primary-button"
              disabled={isSending || !apiKey.trim() || !prompt.trim()}
              type="submit"
            >
              {isSending ? "Sending request..." : "Send request"}
              {!isSending && <span aria-hidden="true">&gt;</span>}
            </button>
          </form>
        </section>

        <div className="playground-output">
          <section className="playground-card output-card">
            <div className="playground-card-heading">
              <div>
                <span className="card-kicker">OUTGOING</span>
                <h2>Request</h2>
              </div>
              <span className="output-label">JSON</span>
            </div>
            <pre className="code-panel">
              {requestPreview || "Your request preview will appear here."}
            </pre>
          </section>

          <section className="playground-card output-card">
            <div className="playground-card-heading">
              <div>
                <span className="card-kicker">INCOMING</span>
                <h2>Response</h2>
              </div>
              <div className="response-metadata">
                {selectedBackend && (
                  <span
                    className="output-label response-server"
                    title={selectedBackend}
                  >
                    SERVER: {selectedBackend}
                  </span>
                )}
                <span
                  className={`status-badge ${
                    responseStatus === null
                      ? ""
                      : responseStatus < 400
                        ? "status-success"
                        : "status-error"
                  }`}
                >
                  {responseStatus === null ? "WAITING" : responseStatus}
                </span>
              </div>
            </div>
            <pre aria-live="polite" className="code-panel response-panel">
              {responseText || "The gateway response will appear here."}
            </pre>
          </section>
        </div>
      </div>

      <p className="playground-disclaimer">
        Responses are generated by your local Ollama instance. Do not paste
        production API keys into this local demo.
      </p>
    </main>
  );
}
