import {
  type ConnectionStatus,
  type NativeBody,
  type NativeStream,
  type NativeTunnel,
  startTunnel,
} from "../native/index.js";

export type { ConnectionStatus };

export interface TunnelOptions {
  /** The token of the tunnel, from the Cloudflare dashboard. */
  token: string;
  /** Number of connections to keep open. The default is 4. */
  connections?: number;
  /** Edge addresses as `ip:port`. Skips the discovery through DNS. */
  edge?: string[];
  /** Reported to the edge as the client version. */
  version?: string;
}

export interface ShutdownOptions {
  /** Time in milliseconds to wait for the requests in flight. The default is 3000. */
  grace?: number;
}

export type StreamKind = "http" | "websocket" | "tcp";

/** What the edge asks the client to reach. */
export interface TunnelRequest {
  /** Request URL for http and websocket, `host:port` for tcp. */
  url: string;
  /** `null` for a tcp stream. */
  method: string | null;
  /** Path and query of `url`. */
  path: string;
  headers: Headers;
  /** Every metadata entry the edge sent, headers included. */
  metadata: [string, string][];
}

const DEFAULT_GRACE_MS = 3000;

/** A set of connections to the Cloudflare edge. */
export class Tunnel implements AsyncIterable<IncomingStream> {
  #native: NativeTunnel;

  private constructor(native: NativeTunnel) {
    this.#native = native;
  }

  /**
   * Starts the connections and resolves when one is registered. A network
   * failure keeps retrying in the background, so add a timeout if you cannot
   * wait. A refusal from the edge, such as a bad token, rejects.
   */
  static async start(options: TunnelOptions): Promise<Tunnel> {
    return new Tunnel(await startTunnel(options));
  }

  /** @internal Wraps a tunnel that the native module started. */
  static fromNative(native: NativeTunnel): Tunnel {
    return new Tunnel(native);
  }

  /**
   * Waits for the next request stream from any connection. Resolves to
   * `null` once the tunnel stops or `shutdown` starts.
   */
  async accept(): Promise<IncomingStream | null> {
    const native = await this.#native.accept();

    return native ? new IncomingStream(native) : null;
  }

  /** Yields each request stream until the tunnel stops. */
  async *[Symbol.asyncIterator](): AsyncIterator<IncomingStream> {
    for (;;) {
      const stream = await this.accept();
      if (!stream) return;

      yield stream;
    }
  }

  /** The state of each connection, in connection index order. */
  status(): ConnectionStatus[] {
    return this.#native.status();
  }

  /**
   * Unregisters every connection, then waits up to `grace` milliseconds for
   * the requests in flight. A pending `accept` resolves to `null`.
   */
  shutdown(options: ShutdownOptions = {}): Promise<void> {
    return this.#native.shutdown(options.grace ?? DEFAULT_GRACE_MS);
  }
}

/** One request stream opened by the edge. Answer it once, with `respond`, `accept` or `reject`. */
export class IncomingStream {
  readonly kind: StreamKind;
  readonly request: TunnelRequest;
  /** The request body. For a websocket or tcp stream, the bytes from the client. */
  readonly body: ReadableStream<Uint8Array>;

  #native: NativeStream;

  /** @internal */
  constructor(native: NativeStream) {
    this.#native = native;
    this.kind = native.kind as StreamKind;
    this.request = {
      url: native.dest,
      method: native.method,
      path: native.path,
      headers: new Headers(native.headers),
      metadata: native.metadata,
    };
    this.body = readable(native);
  }

  /**
   * Sends an http response head. Write the response body to the returned
   * stream, then close it. Abort it to signal a failure to the edge.
   */
  async respond(status: number, headers: HeadersInit = []): Promise<WritableStream<Uint8Array>> {
    const pairs = [...new Headers(headers)];

    return writable(await this.#native.respond(status, pairs));
  }

  /** Sends a success response with raw metadata entries, for example for a tcp stream. */
  async accept(metadata: [string, string][] = []): Promise<WritableStream<Uint8Array>> {
    return writable(await this.#native.accept(metadata));
  }

  /** Sends an error response and closes the stream. The edge answers 502. */
  reject(error: string): Promise<void> {
    return this.#native.reject(error);
  }
}

function readable(native: NativeStream): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        const chunk = await native.read();

        if (chunk) controller.enqueue(chunk);
        else controller.close();
      },
      cancel() {
        return native.stopReading();
      },
    },
    // Read from the edge only when the caller asks.
    { highWaterMark: 0 },
  );
}

function writable(native: NativeBody): WritableStream<Uint8Array> {
  return new WritableStream<Uint8Array>({
    write(chunk) {
      return native.write(toBuffer(chunk));
    },
    close() {
      return native.finish();
    },
    abort() {
      return native.reset();
    },
  });
}

/** The native module takes a `Buffer`. This view shares the memory of `chunk`. */
function toBuffer(chunk: Uint8Array): Buffer {
  return Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
}
