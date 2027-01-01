import type { Sandbox, SandboxOpts } from '@beadrun/sdk/sandbox';
import type { CommandResult, RunCommandOptions } from '@computesdk/provider';

export type Receipt = Pick<ConstructorParameters<typeof Sandbox>[0],
  'sandboxId' | 'sandboxDomain' | 'envdVersion' | 'envdAccessToken' | 'trafficAccessToken'>;
export type Connection = { apiKey: string; domain: string; apiUrl: string; debug: boolean };
export type Create = { kind: 'create'; options: SandboxOpts; template?: string };
export type Command = { kind: 'command'; handle: number; command: string; options?: RunCommandOptions; user?: string };
export type Request = { id: number; trace: boolean; operation: Create | Command }
  | { kind: 'warm'; connection: Connection } | { kind: 'release'; handle: number };
export type Reply = { id: number; value?: Receipt | CommandResult; error?: Error; errorName?: string; observations?: unknown[] };
export const timing = Symbol.for('bead.sdk.timing');
export const timingHost = globalThis as typeof globalThis & { [timing]?: (sample: unknown) => void };
