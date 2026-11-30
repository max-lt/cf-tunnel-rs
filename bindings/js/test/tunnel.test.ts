import { describe, expect, test } from "bun:test";

import { type NativeFakeEdge, startFakeEdge } from "../native/index.js";
import { Tunnel } from "../lib/tunnel.ts";

const GET: [string, string][] = [["HttpMethod", "GET"]];

async function connected(): Promise<{ edge: NativeFakeEdge; tunnel: Tunnel }> {
  const edge = await startFakeEdge();
  const tunnel = Tunnel.fromNative(await edge.startTunnel());

  return { edge, tunnel };
}

function find(metadata: [string, string][], key: string): string | undefined {
  return metadata.find(([k]) => k === key)?.[1];
}

async function text(body: ReadableStream<Uint8Array>): Promise<string> {
  return new Response(body).text();
}

describe("Tunnel", () => {
  test("serves a request from the edge", async () => {
    const { edge, tunnel } = await connected();

    const serve = async () => {
      const stream = await tunnel.accept();
      if (!stream) throw new Error("tunnel stopped");

      const out = await stream.respond(200, { "content-type": "text/plain" });
      const writer = out.getWriter();
      await writer.write(new TextEncoder().encode("hello"));
      await writer.close();

      return stream;
    };

    const [response, stream] = await Promise.all([
      edge.request(
        "https://h/hello?x=1",
        [...GET, ["HttpHeader:Accept", "*/*"]],
      ),
      serve(),
    ]);

    expect(stream.kind).toBe("http");
    expect(stream.request.url).toBe("https://h/hello?x=1");
    expect(stream.request.method).toBe("GET");
    expect(stream.request.path).toBe("/hello?x=1");
    expect(stream.request.headers.get("accept")).toBe("*/*");

    expect(find(response.metadata, "HttpStatus")).toBe("200");
    expect(find(response.metadata, "HttpHeader:content-type")).toBe("text/plain");
    expect(response.body.toString()).toBe("hello");

    expect(tunnel.status()).toEqual([
      expect.objectContaining({ state: "connected", location: "mrs04" }),
    ]);
  });

  test("streams the request body back", async () => {
    const { edge, tunnel } = await connected();
    // Larger than one read, so the body crosses the binding in several chunks.
    const sent = Buffer.alloc(300 * 1024, "abc");

    const echo = async () => {
      const stream = await tunnel.accept();
      if (!stream) throw new Error("tunnel stopped");

      await stream.body.pipeTo(await stream.respond(200));
    };

    const [response] = await Promise.all([
      edge.request("https://h/echo", [["HttpMethod", "POST"]], sent),
      echo(),
    ]);

    expect(response.body.equals(sent)).toBe(true);
  });

  test("reads the request body as text", async () => {
    const { edge, tunnel } = await connected();

    const read = async () => {
      const stream = await tunnel.accept();
      if (!stream) throw new Error("tunnel stopped");

      const body = await text(stream.body);
      await (await stream.respond(204)).close();

      return body;
    };

    const [, body] = await Promise.all([
      edge.request("https://h/", [["HttpMethod", "POST"]], Buffer.from("ping")),
      read(),
    ]);

    expect(body).toBe("ping");
  });

  test("refuses a second response head", async () => {
    const { edge, tunnel } = await connected();

    const answer = async () => {
      const stream = await tunnel.accept();
      if (!stream) throw new Error("tunnel stopped");

      await stream.reject("no origin");

      return stream.respond(200);
    };

    const [, second] = await Promise.allSettled([edge.request("https://h/", GET), answer()]);

    expect(second.status).toBe("rejected");
    expect(String((second as PromiseRejectedResult).reason)).toContain("already sent");
  });

  test("a refusal from the edge rejects start", async () => {
    const edge = await startFakeEdge();

    await expect(edge.startRefusedTunnel()).rejects.toThrow("bad token");
  });

  test("shutdown ends the iteration and stops every connection", async () => {
    const { edge, tunnel } = await connected();
    const seen: string[] = [];

    const loop = (async () => {
      for await (const stream of tunnel) seen.push(stream.request.url);
    })();

    await Promise.all([tunnel.shutdown({ grace: 3000 }), edge.serveUnregister()]);
    await loop;

    expect(seen).toEqual([]);
    expect(tunnel.status()).toEqual([expect.objectContaining({ state: "stopped" })]);
    expect(await tunnel.accept()).toBeNull();
  });
});
