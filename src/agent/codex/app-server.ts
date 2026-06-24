import { randomUUID } from 'node:crypto';
import { createInterface } from 'node:readline';
import { join } from 'node:path';
import type { Readable, Writable } from 'node:stream';
import type { SandboxMode } from '../../config/profile-schema';
import { log } from '../../core/logger';
import {
  mergeProcessEnv,
  spawnProcess,
  type SpawnedProcessByStdio,
} from '../../platform/spawn';
import type { LarkChannelEnvContext } from '../lark-channel-env';
import { buildLarkChannelEnv } from '../lark-channel-env';
import type { AgentBotIdentity, AgentEvent, AgentRun, AgentRunOptions } from '../types';
import { buildBridgeSystemPrompt } from '../bridge-system-prompt';

type AppServerChild = SpawnedProcessByStdio<Writable, Readable, Readable>;

export interface CodexAppServerRunOptions {
  binary: string;
  profileStateDir: string;
  codexHome?: string;
  inheritCodexHome?: boolean;
  sandbox: SandboxMode;
  larkChannel?: LarkChannelEnvContext;
  botIdentity?: AgentBotIdentity;
  stopGraceMs?: number;
}

interface PendingRequest {
  resolve(value: unknown): void;
  reject(err: Error): void;
}

interface QueueDone {
  done: true;
}

type QueueItem = AgentEvent | QueueDone;

const INITIALIZE_ID = 1;
const DEFAULT_STOP_GRACE_MS = 5000;

export function runCodexAppServer(
  opts: CodexAppServerRunOptions,
  runOpts: AgentRunOptions,
): AgentRun {
  const run = new CodexAppServerRun(opts, runOpts);
  return run.agentRun();
}

class CodexAppServerRun {
  private readonly child: AppServerChild;
  private readonly pending = new Map<number, PendingRequest>();
  private readonly queue: QueueItem[] = [];
  private readonly waiters: Array<(item: QueueItem) => void> = [];
  private readonly stderrChunks: Buffer[] = [];
  private nextId = INITIALIZE_ID;
  private stopped = false;
  private terminal = false;
  private threadId: string | undefined;
  private turnId: string | undefined;
  private startPromise: Promise<void>;

  constructor(
    private readonly opts: CodexAppServerRunOptions,
    private readonly runOpts: AgentRunOptions,
  ) {
    this.child = spawnCodexAppServer(opts);
    this.wireProcess();
    this.startPromise = this.start();
  }

  agentRun(): AgentRun {
    return {
      runId: this.runOpts.runId,
      events: this.events(),
      stop: async () => {
        this.stopped = true;
        if (this.threadId && this.turnId) {
          await this.request('turn/interrupt', {
            threadId: this.threadId,
            turnId: this.turnId,
          }).catch((err) =>
            log.warn('agent', 'app-server-interrupt-failed', { err: errorMessage(err) }),
          );
        }
        await this.stopChild();
      },
      waitForExit: async (timeoutMs: number) => {
        if (this.child.exitCode !== null || this.child.signalCode !== null) return true;
        return new Promise<boolean>((resolve) => {
          const timer = setTimeout(() => resolve(false), timeoutMs);
          this.child.once('exit', () => {
            clearTimeout(timer);
            resolve(true);
          });
        });
      },
    };
  }

  private async *events(): AsyncIterable<AgentEvent> {
    void this.startPromise.catch((err) => {
      this.emit({
        type: 'error',
        message: `codex app-server error: ${errorMessage(err)}`,
        terminationReason: this.stopped ? 'interrupted' : 'failed',
      });
      this.finish();
    });

    for (;;) {
      const item = await this.nextQueueItem();
      if ('done' in item) return;
      yield item;
    }
  }

  private async start(): Promise<void> {
    await this.request('initialize', {
      clientInfo: {
        name: 'lark-channel-bridge',
        title: 'Lark Channel Bridge',
        version: '0.3.1',
      },
      capabilities: null,
    }, INITIALIZE_ID);
    this.notify('initialized');

    const cwd = this.runOpts.cwd;
    if (!cwd) throw new Error('cwd is required for Codex app-server run');

    const common = {
      cwd,
      approvalPolicy: 'never',
      sandbox: this.runOpts.sandbox ?? this.opts.sandbox,
      developerInstructions: buildBridgeSystemPrompt(this.opts.botIdentity),
    };

    const threadResponse = this.runOpts.threadId
      ? await this.request('thread/resume', {
          threadId: this.runOpts.threadId,
          ...common,
        })
      : await this.request('thread/start', {
          ...common,
          sessionStartSource: 'startup',
          threadSource: 'user',
        });

    const threadId = stringValue(recordValue(threadResponse)?.thread, 'id');
    if (!threadId) throw new Error('codex app-server did not return a thread id');
    this.threadId = threadId;
    this.emit({ type: 'system', threadId, cwd });

    const turnResponse = await this.request('turn/start', {
      threadId,
      clientUserMessageId: this.runOpts.runId,
      input: buildUserInput(this.runOpts.prompt, this.runOpts.images),
      cwd,
      approvalPolicy: 'never',
      model: this.runOpts.model ?? null,
    });
    const turnId = stringValue(recordValue(turnResponse)?.turn, 'id');
    if (turnId) this.turnId = turnId;
  }

  private wireProcess(): void {
    const rl = createInterface({ input: this.child.stdout, crlfDelay: Infinity });
    rl.on('line', (line) => this.handleLine(line));
    this.child.stderr.on('data', (chunk: Buffer) => {
      this.stderrChunks.push(chunk);
      const text = chunk.toString('utf8').trim();
      if (text) log.warn('agent', 'app-server-stderr', { line: text.slice(0, 500) });
    });
    this.child.once('error', (err) => {
      this.rejectAll(err);
      this.emit({
        type: 'error',
        message: `codex app-server failed: ${err.message}`,
        terminationReason: 'failed',
      });
      this.finish();
    });
    this.child.once('exit', (code, signal) => {
      log.info('agent', 'app-server-exit', { pid: this.child.pid ?? null, code, signal });
      const stderr = Buffer.concat(this.stderrChunks).toString('utf8').trim();
      this.rejectAll(
        new Error(
          `codex app-server exited${code === null ? '' : ` with code ${code}`}${stderr ? `: ${stderr}` : ''}`,
        ),
      );
      if (!this.terminal) {
        this.emit({
          type: 'error',
          message: this.stopped ? 'codex app-server run interrupted' : 'codex app-server exited before turn completion',
          terminationReason: this.stopped ? 'interrupted' : 'failed',
        });
        this.finish();
      }
    });
  }

  private handleLine(line: string): void {
    const trimmed = line.trim();
    if (!trimmed) return;
    let msg: unknown;
    try {
      msg = JSON.parse(trimmed);
    } catch {
      return;
    }
    const raw = recordValue(msg);
    if (!raw) return;
    if (typeof raw.id === 'number') {
      this.handleResponse(raw.id, raw);
      return;
    }
    const method = typeof raw.method === 'string' ? raw.method : undefined;
    if (!method) return;
    this.handleNotification(method, recordValue(raw.params));
  }

  private handleResponse(id: number, raw: Record<string, unknown>): void {
    const pending = this.pending.get(id);
    if (!pending) return;
    this.pending.delete(id);
    if (raw.error) {
      pending.reject(new Error(responseErrorMessage(raw.error)));
      return;
    }
    pending.resolve(raw.result);
  }

  private handleNotification(method: string, params: Record<string, unknown> | undefined): void {
    if (!params) return;
    switch (method) {
      case 'thread/started': {
        const threadId = stringValue(recordValue(params.thread), 'id');
        if (threadId && !this.threadId) {
          this.threadId = threadId;
          this.emit({ type: 'system', threadId, cwd: this.runOpts.cwd });
        }
        break;
      }
      case 'turn/started': {
        const turnId = stringValue(recordValue(params.turn), 'id');
        if (turnId) this.turnId = turnId;
        break;
      }
      case 'item/agentMessage/delta':
        if (typeof params.delta === 'string') this.emit({ type: 'text', delta: params.delta });
        break;
      case 'item/plan/delta':
      case 'item/reasoning/textDelta':
      case 'item/reasoning/summaryTextDelta':
        if (typeof params.delta === 'string') this.emit({ type: 'thinking', delta: params.delta });
        break;
      case 'item/started':
        this.emitItemStarted(recordValue(params.item));
        break;
      case 'item/completed':
        this.emitItemCompleted(recordValue(params.item));
        break;
      case 'turn/completed':
        this.handleTurnCompleted(recordValue(params.turn));
        break;
      case 'error':
        this.emit({
          type: 'error',
          message: turnErrorMessage(params.error),
          terminationReason: 'failed',
        });
        this.finish();
        break;
    }
  }

  private emitItemStarted(item: Record<string, unknown> | undefined): void {
    if (!item) return;
    if (item.type === 'commandExecution') {
      this.emit({
        type: 'tool_use',
        id: typeof item.id === 'string' ? item.id : randomUUID(),
        name: 'command_execution',
        input: { command: typeof item.command === 'string' ? item.command : '' },
      });
      return;
    }
    if (item.type === 'mcpToolCall') {
      this.emit({
        type: 'tool_use',
        id: typeof item.id === 'string' ? item.id : randomUUID(),
        name: typeof item.tool === 'string' ? item.tool : 'mcp_tool_call',
        input: item.arguments ?? {},
      });
    }
  }

  private emitItemCompleted(item: Record<string, unknown> | undefined): void {
    if (!item) return;
    if (item.type === 'commandExecution') {
      this.emit({
        type: 'tool_result',
        id: typeof item.id === 'string' ? item.id : randomUUID(),
        output: typeof item.aggregatedOutput === 'string' ? item.aggregatedOutput : '',
        isError: typeof item.exitCode === 'number' && item.exitCode !== 0,
      });
      return;
    }
    if (item.type === 'mcpToolCall') {
      this.emit({
        type: 'tool_result',
        id: typeof item.id === 'string' ? item.id : randomUUID(),
        output: JSON.stringify(item.result ?? item.error ?? null),
        isError: Boolean(item.error),
      });
    }
  }

  private handleTurnCompleted(turn: Record<string, unknown> | undefined): void {
    if (!turn) return;
    const status = typeof turn.status === 'string' ? turn.status : 'completed';
    if (status === 'failed') {
      this.emit({
        type: 'error',
        message: turnErrorMessage(turn.error),
        terminationReason: 'failed',
      });
    } else {
      this.emit({
        type: 'done',
        threadId: this.threadId,
        terminationReason: status === 'interrupted' ? 'interrupted' : 'normal',
      });
    }
    this.finish();
    void this.stopChild();
  }

  private request(method: string, params: unknown, forcedId?: number): Promise<unknown> {
    const id = forcedId ?? ++this.nextId;
    const payload = { method, id, params };
    return new Promise<unknown>((resolve, reject) => {
      this.pending.set(id, { resolve, reject });
      this.child.stdin.write(`${JSON.stringify(payload)}\n`, 'utf8', (err?: Error | null) => {
        if (!err) return;
        this.pending.delete(id);
        reject(err);
      });
    });
  }

  private notify(method: string, params?: unknown): void {
    const payload = params === undefined ? { method } : { method, params };
    this.child.stdin.write(`${JSON.stringify(payload)}\n`);
  }

  private emit(event: AgentEvent): void {
    if (this.terminal) return;
    this.push(event);
  }

  private finish(): void {
    if (this.terminal) return;
    this.terminal = true;
    this.push({ done: true });
  }

  private push(item: QueueItem): void {
    const waiter = this.waiters.shift();
    if (waiter) {
      waiter(item);
      return;
    }
    this.queue.push(item);
  }

  private nextQueueItem(): Promise<QueueItem> {
    const item = this.queue.shift();
    if (item) return Promise.resolve(item);
    return new Promise((resolve) => this.waiters.push(resolve));
  }

  private rejectAll(err: Error): void {
    for (const pending of this.pending.values()) pending.reject(err);
    this.pending.clear();
  }

  private async stopChild(): Promise<void> {
    if (this.child.exitCode !== null || this.child.signalCode !== null) return;
    this.child.kill('SIGTERM');
    const graceMs = this.runOpts.stopGraceMs ?? this.opts.stopGraceMs ?? DEFAULT_STOP_GRACE_MS;
    await new Promise<void>((resolve) => {
      const timer = setTimeout(() => {
        if (this.child.exitCode === null && this.child.signalCode === null) this.child.kill('SIGKILL');
        resolve();
      }, graceMs);
      this.child.once('exit', () => {
        clearTimeout(timer);
        resolve();
      });
    });
  }
}

function spawnCodexAppServer(opts: CodexAppServerRunOptions): AppServerChild {
  const envOverrides: NodeJS.ProcessEnv = buildLarkChannelEnv(opts.larkChannel);
  if (opts.codexHome) {
    envOverrides.CODEX_HOME = opts.codexHome;
  } else if (opts.inheritCodexHome === false) {
    envOverrides.CODEX_HOME = join(opts.profileStateDir, 'codex-home');
  }
  return spawnProcess(opts.binary, ['app-server', '--listen', 'stdio://'], {
    env: mergeProcessEnv(process.env, envOverrides),
    stdio: ['pipe', 'pipe', 'pipe'],
  }) as AppServerChild;
}

function buildUserInput(prompt: string, images: readonly string[] | undefined): object[] {
  return [
    { type: 'text', text: prompt, text_elements: [] },
    ...(images ?? []).map((path) => ({ type: 'localImage', path })),
  ];
}

function recordValue(input: unknown): Record<string, unknown> | undefined {
  return input && typeof input === 'object' && !Array.isArray(input)
    ? (input as Record<string, unknown>)
    : undefined;
}

function stringValue(input: unknown, key: string): string | undefined {
  const raw = recordValue(input);
  const value = raw?.[key];
  return typeof value === 'string' ? value : undefined;
}

function responseErrorMessage(error: unknown): string {
  const raw = recordValue(error);
  return typeof raw?.message === 'string' ? raw.message : JSON.stringify(error);
}

function turnErrorMessage(error: unknown): string {
  const raw = recordValue(error);
  if (!raw) return 'codex turn failed';
  return typeof raw.message === 'string' ? raw.message : JSON.stringify(raw);
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}
