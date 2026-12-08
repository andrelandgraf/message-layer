import { createServer } from "node:net";
import type { AddressInfo, Server, Socket } from "node:net";
import { PGlite } from "@electric-sql/pglite";

const SSL_REQUEST_CODE = 80877103;

const AUTH_OK_AND_READY = Buffer.from([
  // AuthenticationOk: 'R', len=8, status=0
  0x52, 0x00, 0x00, 0x00, 0x08, 0x00, 0x00, 0x00, 0x00,
  // ReadyForQuery: 'Z', len=5, status='I'
  0x5a, 0x00, 0x00, 0x00, 0x05, 0x49,
]);

export type LocalPostgresServer = {
  readonly connectionString: string;
  readonly pglite: PGlite;
  readonly close: () => Promise<void>;
};

/**
 * Real TCP PostgreSQL v3 wire-protocol listener backed by an in-memory PGlite instance.
 * Lets tests exercise the production `pg` Pool/Client adapter end-to-end without external servers.
 */
export const startLocalPostgresServer = async (): Promise<LocalPostgresServer> => {
  const pglite = new PGlite("memory://");
  await pglite.waitReady;

  const sockets = new Set<Socket>();
  let execChain: Promise<void> = Promise.resolve();

  const enqueue = (fn: () => Promise<void>): void => {
    execChain = execChain.then(fn, fn);
  };

  const server: Server = createServer((socket) => {
    sockets.add(socket);
    let started = false;
    let buffer: Buffer = Buffer.alloc(0);

    const drain = (): void => {
      while (buffer.length > 0) {
        if (!started) {
          if (buffer.length < 4) {
            return;
          }

          const len = buffer.readInt32BE(0);
          if (buffer.length < len) {
            return;
          }

          const packet = buffer.subarray(0, len);
          buffer = buffer.subarray(len);

          if (len === 8 && packet.readInt32BE(4) === SSL_REQUEST_CODE) {
            socket.write(Buffer.from("N"));
            continue;
          }

          started = true;
          socket.write(AUTH_OK_AND_READY);
          continue;
        }

        if (buffer.length < 5) {
          return;
        }

        const msgType = buffer[0];
        const msgLen = buffer.readInt32BE(1);
        const totalLen = 1 + msgLen;

        if (buffer.length < totalLen) {
          return;
        }

        const packet = Buffer.from(buffer.subarray(0, totalLen));
        buffer = buffer.subarray(totalLen);

        if (msgType === 0x58) {
          // 'X' Terminate
          socket.end();
          return;
        }

        enqueue(async () => {
          const response = await pglite.execProtocolRaw(packet);
          if (!socket.destroyed && response.byteLength > 0) {
            socket.write(response);
          }
        });
      }
    };

    socket.on("data", (chunk: Buffer) => {
      buffer = Buffer.concat([buffer, chunk]);
      drain();
    });

    socket.on("close", () => {
      sockets.delete(socket);
    });
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      server.off("error", reject);
      resolve();
    });
  });

  const addr = server.address() as AddressInfo;

  return {
    connectionString: `postgres://postgres@127.0.0.1:${addr.port}/postgres?sslmode=disable`,
    pglite,
    close: async () => {
      for (const s of sockets) {
        s.destroy();
      }
      await new Promise<void>((resolve) => {
        server.close(() => resolve());
      });
      await pglite.close();
    },
  };
};
