import { AsyncLocalStorage } from 'node:async_hooks';
import { parentPort, threadId } from 'node:worker_threads';
import { BeadSandbox, sandboxFor } from './sandbox';
import { runE2BCommand } from './process';
import { timing, timingHost, type Receipt, type Reply, type Request } from './io-messages';

class WorkerSandbox extends BeadSandbox {
  readonly receipt: Receipt;

  constructor(options: ConstructorParameters<typeof BeadSandbox>[0]) {
    super(options);
    const { sandboxId, sandboxDomain, envdVersion, envdAccessToken, trafficAccessToken } = options;
    this.receipt = { sandboxId, sandboxDomain, envdVersion, envdAccessToken, trafficAccessToken };
  }
}

const handles = new Map<number, WorkerSandbox>();
const samples = new AsyncLocalStorage<unknown[]>();

async function execute({ id, operation }: Extract<Request, { id: number }>) {
  if (operation.kind === 'create') {
    const Sandbox = WorkerSandbox.forBeadDomain(operation.options.domain!) as typeof WorkerSandbox;
    const sandbox = operation.template
      ? await Sandbox.create(operation.template, operation.options)
      : await Sandbox.create(operation.options);
    handles.set(id, sandbox);
    return sandbox.receipt;
  }
  const sandbox = handles.get(operation.handle);
  if (!sandbox) throw new Error('bead command handle is unavailable');
  return runE2BCommand(sandbox, operation.command, operation.options, operation.user);
}

parentPort!.on('message', async (request: Request) => {
  if ('kind' in request) {
    if (request.kind === 'release') handles.delete(request.handle);
    else sandboxFor(request.connection.domain).preconnect(request.connection);
    return;
  }
  const reply: Reply = { id: request.id };
  try {
    if (request.trace) {
      timingHost[timing] = observation => samples.getStore()?.push({
        ...observation as object, workerThreadId: threadId, workerTimeMs: performance.now(),
      });
      reply.observations = [];
      reply.value = await samples.run(reply.observations, execute, request);
    } else {
      reply.value = await execute(request);
    }
  } catch (error) {
    reply.error = error instanceof Error ? error : new Error(String(error));
    reply.errorName = reply.error.name;
  }
  parentPort!.postMessage(reply);
});
