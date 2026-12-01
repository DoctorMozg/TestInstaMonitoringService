import { Server } from 'node:net';

const descriptor = Object.getOwnPropertyDescriptor(Server.prototype, 'listen');
const original: unknown = descriptor?.value;
if (descriptor === undefined || typeof original !== 'function')
  throw new Error('Missing Server.listen');
// The child reports its own successful bind; an unrelated server cannot satisfy readiness.
Object.defineProperty(Server.prototype, 'listen', {
  ...descriptor,
  value: new Proxy(original, {
    apply(target, receiver: unknown, args: unknown[]): unknown {
      if (receiver instanceof Server) {
        receiver.once('listening', () => {
          const address = receiver.address();
          if (address !== null && typeof address !== 'string' && process.connected) {
            process.send?.({ type: 'test-listening', port: address.port });
          }
        });
      }
      return Reflect.apply(target, receiver, args);
    },
  }),
});
