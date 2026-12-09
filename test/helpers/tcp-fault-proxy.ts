import { createServer, createConnection, type Socket } from 'node:net';

export async function createTcpFaultProxy(targetHost: string, targetPort: number) {
  let available = true;
  let stalled = false;
  const sockets = new Set<Socket>();

  function track(socket: Socket): void {
    sockets.add(socket);

    socket.on('error', () => socket.destroy());
    socket.once('close', () => sockets.delete(socket));
  }

  const server = createServer((client) => {
    track(client);

    if (!available) {
      client.destroy();
      return;
    }

    const upstream = createConnection({
      host: targetHost,
      port: targetPort,
    });

    track(upstream);

    client.once('close', () => upstream.destroy());
    upstream.once('close', () => client.destroy());

    client.pipe(upstream);
    upstream.pipe(client);

    if (stalled) {
      client.pause();
      upstream.pause();
    }
  });

  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);

    server.listen(0, '127.0.0.1', () => {
      server.off('error', reject);
      resolve();
    });
  });

  const address = server.address();

  if (!address || typeof address === 'string') {
    throw new Error('TCP proxy address unavailable');
  }

  return {
    port: address.port,

    block(): void {
      available = false;

      for (const socket of sockets) {
        socket.destroy();
      }
    },

    stall(): void {
      stalled = true;

      for (const socket of sockets) {
        socket.pause();
      }
    },

    restore(): void {
      available = true;
      stalled = false;

      for (const socket of sockets) {
        socket.resume();
      }
    },

    async close(): Promise<void> {
      available = false;

      for (const socket of sockets) {
        socket.destroy();
      }

      await new Promise<void>((resolve, reject) => {
        server.close((error) => {
          if (error) reject(error);
          else resolve();
        });
      });
    },
  };
}
