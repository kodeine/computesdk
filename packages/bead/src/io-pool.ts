/// <reference lib="es2021.weakref" />
import type { Worker } from 'node:worker_threads';
import type { CommandResult } from '@computesdk/provider';
import { sandboxFor, type E2BSandbox } from './sandbox';
import { timing, timingHost, type Command, type Connection, type Create, type Receipt, type Reply, type Request } from './io-messages';

class Slot {
  readonly pending = new Map<number, (reply: Reply) => void>();
  alive = true;

  constructor(readonly worker: Worker) {
    const fail = (error: Error) => {
      this.alive = false;
      for (const [id, finish] of this.pending) finish({ id, error });
      this.pending.clear();
    };
    worker.once('error', fail);
    worker.once('exit', () => fail(new Error('bead worker exited')));
    worker.on('message', (reply: Reply) => {
      const task = this.pending.get(reply.id);
      if (!task) return;
      this.pending.delete(reply.id);
      if (!this.pending.size) worker.unref();
      task(reply);
    });
    worker.unref();
  }

  send(id: number, operation: Create): Promise<Receipt>;
  send(id: number, operation: Command): Promise<CommandResult>;
  send(id: number, operation: Create | Command): Promise<Receipt | CommandResult> {
    return new Promise((resolve, reject) => {
      this.worker.postMessage({ id, operation, trace: typeof timingHost[timing] === 'function' } satisfies Request);
      const finish = (reply: Reply) => {
        for (const observation of reply.observations ?? []) {
          try { timingHost[timing]?.(observation); } catch {}
        }
        if (reply.error) {
          reply.error.name = reply.errorName ?? reply.error.name;
          reject(reply.error);
        } else resolve(reply.value!);
      };
      this.pending.set(id, timingHost[timing]
        ? process.getBuiltinModule('node:async_hooks')!.AsyncResource.bind(finish)
        : finish);
      this.worker.ref();
    });
  }
}

const sharedPool = Symbol.for('computesdk.bead.io-workers');
const workerFile = () => new URL('./bead-worker.js', import.meta.url);
type Pool = { slots: Slot[]; next: number; sequence: number };
const host = globalThis as typeof globalThis & { [sharedPool]?: Map<string, Pool> };
const pools = host[sharedPool] ??= new Map();
const pool: Pool = pools.get(workerFile().href) ?? { slots: [], next: 0, sequence: 0 };
pools.set(workerFile().href, pool);
const owners = new WeakMap<E2BSandbox, { slot: Slot; handle: number }>();
const release = new FinalizationRegistry<{ slot: Slot; handle: number }>(({ slot, handle }) => {
  if (slot.alive) slot.worker.postMessage({ kind: 'release', handle } satisfies Request);
});

export function warmWorkers(connection: Connection): boolean {
  const threads = process.getBuiltinModule?.('node:worker_threads');
  const file = workerFile();
  if (!threads?.isMainThread || !process.getBuiltinModule('node:fs')!.existsSync(file)) return false;
  pool.slots = pool.slots.filter(slot => slot.alive);
  while (pool.slots.length < 2) {
    pool.slots.push(new Slot(new threads.Worker(file, { name: 'bead-io' })));
  }
  for (const slot of pool.slots) slot.worker.postMessage({ kind: 'warm', connection } satisfies Request);
  return true;
}

export function createOnWorker(options: Create['options'], template?: string): Promise<E2BSandbox> | undefined {
  if (!pool.slots.length || options.signal || options.mcp || options.network || options.iam || options.volumeMounts) return;
  const slot = pool.slots[pool.next++ % pool.slots.length];
  if (!slot.alive) return;
  const handle = ++pool.sequence;
  return slot.send(handle, { kind: 'create', options, template }).then(receipt => {
    const Sandbox = sandboxFor(options.domain);
    const sandbox = new Sandbox({ ...options, ...receipt });
    const owner = { slot, handle };
    owners.set(sandbox, owner);
    release.register(sandbox, owner);
    return sandbox;
  });
}

export function commandOnWorker(sandbox: E2BSandbox, command: string, options?: Command['options'], user?: string) {
  const owner = owners.get(sandbox);
  if (!owner?.slot.alive || options?.onStdout || options?.onStderr) return;
  return owner.slot.send(++pool.sequence, { kind: 'command', handle: owner.handle, command, options, user });
}
