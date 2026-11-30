# cf-tunnel (JS)

A Node-API binding of `cf-tunnel-rs`. It runs on Bun 1.4 and on Node.js 26.

The package is not on npm. Build it from this folder.

## Usage

```ts
import { Tunnel } from "cf-tunnel";

const tunnel = await Tunnel.start({ token: process.env.TUNNEL_TOKEN! });

process.on("SIGINT", () => tunnel.shutdown({ grace: 3000 }));

for await (const stream of tunnel) {
  if (stream.kind !== "http") {
    await stream.reject("not supported");
    continue;
  }

  const { method, url } = stream.request;
  const out = await stream.respond(200, { "content-type": "text/plain" });
  const writer = out.getWriter();
  await writer.write(new TextEncoder().encode(`${method} ${url}\n`));
  await writer.close();
}
```

- `stream.body` is a `ReadableStream` with the request body.
- `stream.respond` sends the status and the headers. It returns a `WritableStream` for the response body.
- Close the response stream to end the response. Abort it to signal a failure to the edge.
- `tunnel.status()` gives the state of each connection.

## Build and test

You need Rust 1.85 or later and Bun.

```
bun install
bun run build       # release build, writes native/
bun run test        # debug build with the fake edge, then bun test
bun run typecheck
```

The tests use the fake edge of `cf-tunnel-rs`. The `testing` Cargo feature adds it to the debug build. The release build does not contain it.
