"use client";

import { FormEvent, useState } from "react";
import Link from "next/link";

type RegistrationSuccess = {
  tenant_id: string;
  name: string;
  api_key: string;
  rpm_limit: number;
};

function isRegistrationSuccess(value: unknown): value is RegistrationSuccess {
  if (typeof value !== "object" || value === null) {
    return false;
  }

  return (
    "tenant_id" in value &&
    typeof value.tenant_id === "string" &&
    "name" in value &&
    typeof value.name === "string" &&
    "api_key" in value &&
    typeof value.api_key === "string" &&
    "rpm_limit" in value &&
    typeof value.rpm_limit === "number"
  );
}

function getErrorMessage(value: unknown): string {
  if (
    typeof value === "object" &&
    value !== null &&
    "error" in value &&
    typeof value.error === "object" &&
    value.error !== null &&
    "message" in value.error &&
    typeof value.error.message === "string"
  ) {
    return value.error.message;
  }

  return "Registration failed. Please try again.";
}

export default function Home() {
  const [organizationName, setOrganizationName] = useState("");
  const [registration, setRegistration] = useState<RegistrationSuccess | null>(
    null,
  );
  const [errorMessage, setErrorMessage] = useState("");
  const [isSubmitting, setIsSubmitting] = useState(false);
  const [hasCopied, setHasCopied] = useState(false);

  async function handleSubmit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault();
    setErrorMessage("");
    setHasCopied(false);
    setIsSubmitting(true);

    try {
      const response = await fetch("/api/register", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ name: organizationName.trim() }),
      });
      const body: unknown = await response.json();

      if (!response.ok) {
        setErrorMessage(getErrorMessage(body));
        return;
      }

      if (!isRegistrationSuccess(body)) {
        setErrorMessage("The registration service returned an unexpected response.");
        return;
      }

      setRegistration(body);
    } catch {
      setErrorMessage("Could not reach RouteForge. Check that the services are running.");
    } finally {
      setIsSubmitting(false);
    }
  }

  async function copyApiKey() {
    if (!registration) {
      return;
    }

    try {
      await navigator.clipboard.writeText(registration.api_key);
      setHasCopied(true);
    } catch {
      setErrorMessage("Clipboard access failed. Select and copy the key manually.");
    }
  }

  return (
    <main className="portal-shell">
      <header className="topbar">
        <Link className="brand" href="/" aria-label="RouteForge home">
          <span className="brand-mark">R</span>
          <span>routeforge</span>
        </Link>
        <div className="topbar-actions">
          <Link className="topbar-link" href="/playground">
            API playground
          </Link>
          <span className="topbar-label">Developer platform</span>
        </div>
      </header>

      <div className="portal-layout">
        <section className="intro-panel" aria-labelledby="intro-title">
          <div className="eyebrow">
            <span className="status-dot" />
            OpenAI-compatible inference gateway
          </div>
          <h1 id="intro-title">
            One key.
            <br />
            <span>Every model path.</span>
          </h1>
          <p className="intro-copy">
            Create an organization workspace and get an API key to start routing
            chat requests through RouteForge.
          </p>

          <div className="steps-list">
            <div className="step-item">
              <span className="step-number">01</span>
              <div>
                <h2>Create your workspace</h2>
                <p>Register your organization in a few seconds.</p>
              </div>
            </div>
            <div className="step-item">
              <span className="step-number">02</span>
              <div>
                <h2>Keep your key safe</h2>
                <p>Your secret is shown once; only its hash is stored.</p>
              </div>
            </div>
            <div className="step-item">
              <span className="step-number">03</span>
              <div>
                <h2>Connect to the gateway</h2>
                <p>Use the key in the Authorization header.</p>
              </div>
            </div>
          </div>

          <div className="environment-note">
            <span className="note-icon" aria-hidden="true">i</span>
            <p>
              This is a demo registration flow. Don&apos;t use it for production
              accounts or real credentials.
            </p>
          </div>
        </section>

        <section className="registration-card" aria-labelledby="form-title">
          {!registration ? (
            <>
              <div className="card-heading">
                <span className="card-kicker">GET STARTED</span>
                <h2 id="form-title">Create your workspace</h2>
                <p>Tell us the name of your organization.</p>
              </div>

              <form className="registration-form" onSubmit={handleSubmit}>
                <label htmlFor="organization-name">Organization name</label>
                <input
                  autoComplete="organization"
                  id="organization-name"
                  maxLength={100}
                  minLength={2}
                  onChange={(event) => setOrganizationName(event.target.value)}
                  placeholder="Acme AI"
                  required
                  value={organizationName}
                />
                <span className="field-hint">
                  Use 2-100 characters. You can rename your workspace later.
                </span>

                {errorMessage && (
                  <p className="form-error" role="alert">
                    {errorMessage}
                  </p>
                )}

                <button
                  className="primary-button"
                  disabled={isSubmitting || organizationName.trim().length < 2}
                  type="submit"
                >
                  {isSubmitting ? "Creating workspace..." : "Create workspace"}
                  {!isSubmitting && <span aria-hidden="true">&gt;</span>}
                </button>
              </form>

              <p className="card-footnote">
                By continuing, you agree to use this demo gateway responsibly.
              </p>
            </>
          ) : (
            <div className="success-panel" aria-live="polite">
              <div className="success-icon" aria-hidden="true">OK</div>
              <span className="card-kicker">WORKSPACE CREATED</span>
              <h2 id="form-title">You&apos;re ready, {registration.name}.</h2>
              <p className="success-copy">
                Copy this API key now. For security, it won&apos;t be shown again.
              </p>

              <div className="key-box">
                <code>{registration.api_key}</code>
                <button
                  aria-label={hasCopied ? "API key copied" : "Copy API key"}
                  className="copy-button"
                  onClick={copyApiKey}
                  type="button"
                >
                  {hasCopied ? "Copied" : "Copy"}
                </button>
              </div>

              <div className="workspace-meta">
                <span>Workspace ID</span>
                <code>{registration.tenant_id}</code>
              </div>
              <div className="workspace-meta">
                <span>Planned request limit</span>
                <strong>{registration.rpm_limit} requests / minute</strong>
              </div>

              {errorMessage && (
                <p className="form-error" role="alert">
                  {errorMessage}
                </p>
              )}

              <div className="success-actions">
                <Link
                className="primary-button link-button"
                href="/playground"
                >
                Open request playground <span aria-hidden="true">&gt;</span>
                </Link>
                <button
                  className="secondary-button"
                  onClick={() => {
                    setRegistration(null);
                    setOrganizationName("");
                    setErrorMessage("");
                  }}
                  type="button"
                >
                  Register another
                </button>
              </div>
            </div>
          )}
        </section>
      </div>

      <footer className="page-footer">
        <span>ROUTEFORGE</span>
        <span>Multi-tenant inference gateway - simulated backends</span>
      </footer>
    </main>
  );
}
