import {
  isInitializedNotification,
  JSONRPCMessageSchema,
} from "@modelcontextprotocol/sdk/types.js";
import type {
  Transport,
  TransportSendOptions,
} from "@modelcontextprotocol/sdk/shared/transport.js";
import type { JSONRPCMessage } from "@modelcontextprotocol/sdk/types.js";

// React Native compatible EventSource parser
class RNEventSourceParser {
  private buffer = "";

  parse(chunk: string): Array<{ event?: string; data: string; id?: string }> {
    this.buffer += chunk;
    const events = [];
    const lines = this.buffer.split("\n");

    // Keep the last incomplete line in buffer
    this.buffer = lines.pop() || "";

    let currentEvent: { event?: string; data: string; id?: string } = {
      data: "",
    };

    for (const line of lines) {
      if (line === "") {
        // Empty line indicates end of event
        if (currentEvent.data) {
          events.push(currentEvent);
          currentEvent = { data: "" };
        }
        continue;
      }

      const colonIndex = line.indexOf(":");
      if (colonIndex === -1) continue;

      const field = line.slice(0, colonIndex);
      const value = line.slice(colonIndex + 1).replace(/^ /, ""); // Remove leading space

      switch (field) {
        case "event":
          currentEvent.event = value;
          break;
        case "data":
          currentEvent.data += (currentEvent.data ? "\n" : "") + value;
          break;
        case "id":
          currentEvent.id = value;
          break;
      }
    }

    return events;
  }
}

export interface RNStreamableHTTPClientTransportOptions {
  fetch?: typeof fetch;
  requestInit?: RequestInit;
  sessionId?: string;
}

export class RNStreamableHTTPClientTransport implements Transport {
  private _url: string;
  private _fetch: typeof fetch;
  private _requestInit?: RequestInit;
  private _sessionId?: string;
  private _abortController?: AbortController;
  private _protocolVersion?: string;

  public onclose?: () => void;
  public onerror?: (error: Error) => void;
  public onmessage?: (message: JSONRPCMessage) => void;

  constructor(url: string, options?: RNStreamableHTTPClientTransportOptions) {
    this._url = url;
    this._fetch = options?.fetch || fetch; // Use Expo's streaming-capable fetch by default
    this._requestInit = options?.requestInit;
    this._sessionId = options?.sessionId;
  }

  private async _commonHeaders(): Promise<Record<string, string>> {
    const headers: Record<string, string> = {};

    if (this._sessionId) {
      headers["mcp-session-id"] = this._sessionId;
    }

    if (this._protocolVersion) {
      headers["mcp-protocol-version"] = this._protocolVersion;
    }

    // Add any extra headers from requestInit
    if (this._requestInit?.headers) {
      const extraHeaders = this._requestInit.headers;
      if (extraHeaders instanceof Headers) {
        extraHeaders.forEach((value, key) => {
          headers[key] = value;
        });
      } else if (Array.isArray(extraHeaders)) {
        extraHeaders.forEach(([key, value]) => {
          headers[key] = value;
        });
      } else {
        Object.assign(headers, extraHeaders);
      }
    }

    return headers;
  }

  private async _handleSseResponse(response: Response): Promise<void> {
    if (!response.body) {
      return;
    }

    const parser = new RNEventSourceParser();
    const reader = response.body.getReader();
    const decoder = new TextDecoder();

    try {
      while (true) {
        const { value, done } = await reader.read();
        if (done) break;

        const chunk = decoder.decode(value, { stream: true });
        const events = parser.parse(chunk);

        for (const event of events) {
          if (!event.event || event.event === "message") {
            try {
              const message = JSONRPCMessageSchema.parse(
                JSON.parse(event.data),
              );
              this.onmessage?.(message);
            } catch (error) {
              this.onerror?.(error as Error);
            }
          }
        }
      }
    } catch (error) {
      this.onerror?.(error as Error);
    } finally {
      reader.releaseLock();
    }
  }

  async start(): Promise<void> {
    if (this._abortController) {
      throw new Error("StreamableHTTPClientTransport already started!");
    }
    this._abortController = new AbortController();
  }

  private async _sendWithXHR(
    message: JSONRPCMessage,
    headers: Record<string, string>,
  ): Promise<void> {
    return new Promise((resolve, reject) => {
      const xhr = new XMLHttpRequest();

      xhr.open("POST", this._url, true);

      // Set headers
      Object.entries(headers).forEach(([key, value]) => {
        xhr.setRequestHeader(key, value);
      });

      let responseText = "";
      let hasReceivedData = false;

      xhr.onreadystatechange = () => {
        if (
          xhr.readyState === XMLHttpRequest.LOADING ||
          xhr.readyState === XMLHttpRequest.DONE
        ) {
          // Get incremental response text
          const newText = xhr.responseText.substring(responseText.length);
          responseText = xhr.responseText;

          if (newText) {
            // Try to parse SSE data from complete response so far
            const lines = responseText.split("\n");
            const dataLine = lines.find((line) => line.startsWith("data:"));

            if (dataLine && !hasReceivedData) {
              try {
                const jsonData = dataLine.substring(5).trim();
                // Only try to parse if it looks like complete JSON
                if (jsonData.startsWith("{") && jsonData.endsWith("}")) {
                  const parsedMessage = JSONRPCMessageSchema.parse(
                    JSON.parse(jsonData),
                  );
                  this.onmessage?.(parsedMessage);
                  hasReceivedData = true;
                } else {
                  console.log(
                    "XHR - JSON not complete yet:",
                    jsonData.length,
                    "chars",
                  );
                }
              } catch (error) {
                // Don't log error yet, might be incomplete JSON - wait for more data
                console.log(
                  "XHR - JSON parse failed, waiting for more data:",
                  error,
                );
              }
            }
          }
        }

        if (xhr.readyState === XMLHttpRequest.HEADERS_RECEIVED) {
          // Extract session ID as soon as headers are received
          const sessionId = xhr.getResponseHeader("mcp-session-id");
          if (sessionId) {
            this._sessionId = sessionId;
          }
        }

        if (xhr.readyState === XMLHttpRequest.DONE) {
          if (xhr.status >= 200 && xhr.status < 300) {
            resolve();
          } else {
            reject(new Error(`HTTP ${xhr.status}: ${xhr.responseText}`));
          }
        }
      };

      xhr.onerror = () => reject(new Error("Network error"));
      xhr.ontimeout = () => reject(new Error("Request timeout"));

      xhr.send(JSON.stringify(message));
    });
  }

  async send(
    message: JSONRPCMessage,
    options?: TransportSendOptions,
  ): Promise<void> {
    try {
      const headers = await this._commonHeaders();
      headers["content-type"] = "application/json";
      headers["accept"] = "application/json, text/event-stream";

      // Try XMLHttpRequest for potentially faster SSE handling
      try {
        await this._sendWithXHR(message, headers);
        return;
      } catch (xhrError) {
        console.log("D - XHR failed, falling back to fetch:", xhrError);
      }

      // Fallback to original fetch approach
      const init: RequestInit = {
        ...this._requestInit,
        method: "POST",
        headers,
        body: JSON.stringify(message),
        signal: this._abortController?.signal,
      };

      const response = await this._fetch(this._url, init);

      // Handle session ID received during initialization
      const sessionId = response.headers.get("mcp-session-id");
      if (sessionId) {
        this._sessionId = sessionId;
      }

      if (!response.ok) {
        const text = await response.text().catch(() => null);
        throw new Error(
          `Error POSTing to endpoint (HTTP ${response.status}): ${text}`,
        );
      }

      // If the response is 202 Accepted, there's no body to process
      if (response.status === 202) {
        // If the accepted notification is initialized, we start the SSE stream
        // if it's supported by the server
        if (isInitializedNotification(message)) {
          // Start SSE stream for receiving server messages
          this._startSseStream().catch((err) => this.onerror?.(err));
        }
        return;
      }

      // Check the response type
      const contentType = response.headers.get("content-type");

      const hasRequests =
        "method" in message && "id" in message && message.id !== undefined;

      if (hasRequests || response.status === 200) {
        // Always get the response text (like our working client)
        // Even though this has a delay for SSE, it's the only reliable way in React Native
        const text = await response.text();

        if (contentType?.includes("application/json")) {
          // Parse as direct JSON
          try {
            const data = JSON.parse(text);
            const responseMessage = JSONRPCMessageSchema.parse(data);
            this.onmessage?.(responseMessage);
          } catch (error) {
            console.error("Failed to parse JSON response:", error);
          }
        } else {
          // Parse as SSE data (works for both SSE and plain text responses)
          if (text.trim()) {
            const lines = text.split("\n");
            const dataLine = lines.find((line) => line.startsWith("data:"));
            if (dataLine) {
              try {
                const jsonData = dataLine.substring(5).trim(); // Remove 'data:' prefix
                const parsedMessage = JSONRPCMessageSchema.parse(
                  JSON.parse(jsonData),
                );
                this.onmessage?.(parsedMessage);
              } catch (error) {
                console.error("Failed to parse SSE data:", error);
              }
            }
          }
        }
      }
    } catch (error) {
      this.onerror?.(error as Error);
      throw error;
    }
  }

  private async _startSseStream(): Promise<void> {
    try {
      const headers = await this._commonHeaders();
      headers["Accept"] = "text/event-stream";

      const response = await this._fetch(this._url, {
        method: "GET",
        headers,
        signal: this._abortController?.signal,
      });

      if (!response.ok) {
        // 405 indicates that the server does not offer an SSE stream at GET endpoint
        // This is an expected case that should not trigger an error
        if (response.status === 405) {
          return;
        }
        throw new Error(`Failed to open SSE stream: ${response.statusText}`);
      }

      await this._handleSseResponse(response);
    } catch (error) {
      this.onerror?.(error as Error);
    }
  }

  async close(): Promise<void> {
    this._abortController?.abort();
    this.onclose?.();
  }

  get sessionId(): string | undefined {
    return this._sessionId;
  }

  setProtocolVersion(version: string): void {
    this._protocolVersion = version;
  }

  get protocolVersion(): string | undefined {
    return this._protocolVersion;
  }
}
