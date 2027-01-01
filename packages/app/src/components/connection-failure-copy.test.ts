import { describe, expect, it } from "vitest";
import { DaemonConnectionTestError } from "@/utils/test-daemon-connection";
import { buildConnectionFailureCopy } from "./connection-failure-copy";

const labels = {
  hostRequired: "host required",
  invalidPort: "invalid port",
  invalidConnection: "invalid connection",
  failedToConnect: (endpoint: string) => `Failed: ${endpoint}`,
  noAdditionalDetails: (detail: string) => `No details: ${detail}`,
  timedOut: "timeout",
  refused: "refused",
  hostNotFound: "DNS failure",
  hostUnreachable: "unreachable",
  tlsError: "TLS failure",
  tlsShortnameError: "TLS shortname hint",
  unableToConnect: "connection failure",
};

function failure(message: string, endpoint = "tcp://example.test:443?ssl=true") {
  return buildConnectionFailureCopy({
    endpoint,
    error: new DaemonConnectionTestError(message, {
      reason: "transport error",
      lastError: message,
    }),
    labels,
  });
}

describe("direct connection failure copy", () => {
  it.each([
    "paseo-qa-nonexistent.invalid",
    "ssl-paseo-qa.invalid",
    "tls-paseo-qa.invalid",
    "certificate-paseo-qa.invalid",
  ])(
    "identifies Android DNS failures for %s without treating the hostname as TLS evidence",
    (host) => {
      const message = `Unable to resolve host "${host}": No address associated with hostname`;
      expect(failure(message)).toEqual({
        title: "Failed: tcp://example.test:443?ssl=true",
        detail: labels.hostNotFound,
        raw: `transport error — ${message}`,
      });
    },
  );

  it("identifies Android certificate validation errors without calling them DNS failures", () => {
    const message =
      "java.security.cert.CertPathValidatorException: Trust anchor for certification path not found.";
    expect(failure(message)).toEqual({
      title: "Failed: tcp://example.test:443?ssl=true",
      detail: labels.tlsError,
      raw: `transport error — ${message}`,
    });
  });

  it.each([
    ["certificate not found", labels.tlsError],
    ["SSL handshake failed", labels.tlsError],
    ["TLS handshake failed", labels.tlsError],
    ["getaddrinfo ENOTFOUND example.test", labels.hostNotFound],
    ["getaddrinfo ENOTFOUND ssl.example.test", labels.hostNotFound],
    ["Host not found", labels.hostNotFound],
    ["connect ECONNREFUSED", labels.refused],
    ["connection timed out", labels.timedOut],
    ["EHOSTUNREACH", labels.hostUnreachable],
    ["unexpected transport failure", labels.unableToConnect],
  ])("classifies %s", (message, expected) => {
    expect(failure(message).detail).toBe(expected);
  });

  it("hints a full domain name on TLS failure for single-label hostnames", () => {
    expect(failure("TLSV1_ALERT_INTERNAL_ERROR", "tcp://vps-hub:7263?ssl=true").detail).toBe(
      labels.tlsShortnameError,
    );
  });

  it.each([
    "tcp://vps-hub.tailnet.ts.net:7263?ssl=true",
    "tcp://localhost:7263?ssl=true",
    "tcp://100.64.0.1:7263?ssl=true",
    "tcp://[::1]:7263?ssl=true",
  ])("keeps generic TLS copy for %s", (endpoint) => {
    expect(failure("TLSV1_ALERT_INTERNAL_ERROR", endpoint).detail).toBe(labels.tlsError);
  });

  it("keeps non-TLS failure copy for single-label hostnames", () => {
    expect(failure("connect ECONNREFUSED", "tcp://vps-hub:7263?ssl=true").detail).toBe(
      labels.refused,
    );
  });
});
