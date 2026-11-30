# cloudflare-tunnel

A Node-API binding of `cf-tunnel-rs`. It runs on Bun 1.4 and on Node.js 26.

This project is not affiliated with Cloudflare. Cloudflare can change the edge
protocol without notice.

```
bun add cloudflare-tunnel
```

npm installs one prebuilt binary for the platform: macOS (arm64, x64), Linux
(arm64, x64, glibc 2.17 or later, musl) and Windows (x64).

## Usage

```ts
import { Tunnel } from "cloudflare-tunnel";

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

## Release

1. Set the same version in `Cargo.toml` and in `bindings/js/package.json`.
2. Push the tag `v<version>`, for example `v0.1.1`.

The `npm` workflow builds the 7 binaries, runs the tests, and publishes 8
packages: `cloudflare-tunnel` and one package per platform. It skips a package
that npm already has at this version. A pull request or a manual run builds and
tests, and publishes nothing.
